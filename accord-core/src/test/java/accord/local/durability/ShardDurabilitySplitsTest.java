/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package accord.local.durability;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import accord.api.AsyncExecutor;
import accord.api.MessageSink;
import accord.coordinate.ExecuteFlag.ExecuteFlags;
import accord.coordinate.Timeout;
import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.local.ShardDistributor;
import accord.local.TimeService;
import accord.local.durability.DurabilityService.SyncLocal;
import accord.local.durability.DurabilityService.SyncReadable;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.messages.Accept;
import accord.messages.Callback;
import accord.messages.PreAccept;
import accord.messages.ReadData;
import accord.messages.Request;
import accord.messages.WaitUntilApplied;
import accord.primitives.PartialDeps;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.utils.ThreadPoolScheduler;
import accord.utils.async.AsyncChainUtils;
import accord.utils.async.AsyncResult;

import static accord.NetworkFilter.isId;
import static accord.Utils.createNode;
import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topology;

/**
 * The ranges a node agrees sync points for
 */
public class ShardDurabilitySplitsTest
{
    private static final Range RANGE = IntKey.range(0, 6400);

    private enum Outcome { SUCCESS, TIMEOUT, PREEMPTED, REJECTED }

    @Test
    public void rangesGrowAgainAfterTimeouts() throws Exception
    {
        // one in the background, and then the first of a request, which goes before the next one in the background and tries all at once
        List<Integer> requested = new ArrayList<>();
        List<Integer> sizes = sync(4, (i, size) -> {
            if (size > 800)
                requested.add(i);
            return i == 0 || size > 800 && requested.size() == 1 ? Outcome.TIMEOUT : Outcome.SUCCESS;
        });
        Assertions.assertEquals(Arrays.asList(800, 6400, 400), sizes.subList(0, 3), sizes::toString);
        Assertions.assertEquals(400, sizes.get(requested.get(0) + 1), sizes::toString);
        Assertions.assertTrue(sizes.lastIndexOf(800) > 0, sizes::toString);
        Assertions.assertTrue(sizes.lastIndexOf(6400) > requested.get(0), sizes::toString);
    }

    @Test
    public void fewTimeoutsIfOnlySmallRangesSucceed() throws Exception
    {
        AtomicInteger timeouts = new AtomicInteger();
        int requests = 6;
        // only the maximum of 63 splits is enough
        List<Integer> sizes = sync(requests, (i, size) -> {
            if (size <= 102)
                return Outcome.SUCCESS;
            timeouts.incrementAndGet();
            return Outcome.TIMEOUT;
        });
        // four until the size is found, one of them for the whole range, and then one for each time that larger ranges are tried
        Assertions.assertTrue(timeouts.get() > 4 && timeouts.get() <= 4 + requests, () -> timeouts + " timeouts: " + sizes);
    }

    @Test
    public void rangesStayTheSameAfterCollisions() throws Exception
    {
        for (Outcome collision : new Outcome[] { Outcome.PREEMPTED, Outcome.REJECTED })
        {
            List<Integer> requested = new ArrayList<>();
            List<Integer> sizes = sync(1, (i, size) -> {
                if (size > 800)
                    requested.add(size);
                return i == 0 || size > 800 && requested.size() == 1 ? collision : Outcome.SUCCESS;
            });
            Assertions.assertEquals(Arrays.asList(800, 6400), sizes.subList(0, 2), collision::toString);
            Assertions.assertTrue(sizes.stream().allMatch(size -> size >= 800), sizes::toString);
            // the second attempt can leave out what the background has covered since
            Assertions.assertTrue(requested.size() > 1 && requested.get(1) >= requested.get(0) - 800, requested::toString);
        }
    }

    @Test
    public void requestSkipsWhatAnotherNodeHasCovered() throws Exception
    {
        Topology topology = topology(1, shard(RANGE, idList(1, 2, 3)));
        Range low = IntKey.range(0, 1600);
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(topology).agent(ImpatientAgent::new).build())
        {
            CountDownLatch asked = new CountDownLatch(1), covered = new CountDownLatch(1);
            List<Ranges> afterCovered = Collections.synchronizedList(new ArrayList<>());
            cluster.networkFilter.addFilter(isId(idList(1)), isId(idList(2, 3)), message -> {
                if (!(message instanceof PreAccept))
                    return false;
                asked.countDown();
                if (covered.getCount() > 0)
                    return true;
                afterCovered.add(((PreAccept) message).scope.toRanges());
                return false;
            });

            AsyncResult<?> request = sync(cluster.get(1), RANGE, SyncLocal.Self, SyncRemote.NoRemote);
            Assertions.assertTrue(asked.await(10, TimeUnit.SECONDS));
            // done once node 1 has counted the sync point of node 2
            AsyncResult<?> lowRequest = sync(cluster.get(1), low, SyncLocal.Self, SyncRemote.NoRemote);
            sync(cluster.get(2), low, SyncLocal.NoLocal, SyncRemote.Quorum);
            AsyncChainUtils.getUninterruptibly(lowRequest, 30, TimeUnit.SECONDS);
            Assertions.assertFalse(request.isDone());
            covered.countDown();

            AsyncChainUtils.getUninterruptibly(request, 30, TimeUnit.SECONDS);
            Assertions.assertFalse(afterCovered.get(0).intersects(Ranges.of(low)), afterCovered::toString);
        }
    }

    private static AsyncResult<?> sync(Node node, Range range, SyncLocal local, SyncRemote remote)
    {
        return node.durability().sync("test", Txn.Kind.ExclusiveSyncPoint, Ranges.of(range), local, remote, SyncReadable.UnknownReadable, 30, TimeUnit.SECONDS);
    }

    private static class ImpatientAgent extends TestAgent
    {
        ImpatientAgent(TimeService time)
        {
            super(time);
        }

        @Override
        public long retrySyncPointDelay(Node node, int attempt, TimeUnit units)
        {
            return units.convert(100, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Makes RANGE durable as often as requested, one after the other
     *
     * @param outcomes the outcome of the nth sync point, whose range has the given size
     * @return the size of the range of each sync point
     */
    private static List<Integer> sync(int requests, BiFunction<Integer, Integer, Outcome> outcomes) throws Exception
    {
        Map<TxnId, Outcome> outcomeOf = new HashMap<>();
        List<Integer> sizes = Collections.synchronizedList(new ArrayList<>());
        MessageSink sink = Mockito.mock(MessageSink.class);
        Mockito.doAnswer(args -> {
            Node.Id to = args.getArgument(0);
            Request request = args.getArgument(1);
            AsyncExecutor executor = args.getArgument(2);
            Callback<Object> callback = args.getArgument(3);
            Object reply;
            if (request instanceof PreAccept)
            {
                PreAccept preAccept = (PreAccept) request;
                Outcome outcome;
                synchronized (outcomeOf)
                {
                    outcome = outcomeOf.computeIfAbsent(preAccept.txnId, ignore -> {
                        Range range = preAccept.scope.toRanges().get(0);
                        int size = ((IntKey) range.end()).key - ((IntKey) range.start()).key;
                        sizes.add(size);
                        return outcomes.apply(sizes.size() - 1, size);
                    });
                }
                if (outcome == Outcome.TIMEOUT)
                {
                    executor.execute(() -> callback.onFailure(to, Timeout.unsafeTimeout(null, null)));
                    return null;
                }
                Timestamp witnessedAt = outcome == Outcome.REJECTED ? preAccept.txnId.asRejected() : preAccept.txnId;
                reply = outcome == Outcome.PREEMPTED ? PreAccept.PreAcceptNack.INSTANCE
                                                     : new PreAccept.PreAcceptOk(preAccept.txnId, witnessedAt, PartialDeps.NONE, ExecuteFlags.none());
            }
            else if (request instanceof Accept.NotAccept)
            {
                reply = new Accept.AcceptReply(((Accept.NotAccept) request).scope, PartialDeps.NONE);
            }
            else if (request instanceof Accept)
            {
                reply = new Accept.AcceptReply(((Accept) request).scope, PartialDeps.NONE);
            }
            else if (request instanceof WaitUntilApplied)
            {
                reply = new ReadData.ReadOk(null, null, 0);
            }
            else
            {
                executor.execute(() -> callback.onFailure(to, Timeout.unsafeTimeout(null, null)));
                return null;
            }
            Object send = reply;
            executor.execute(() -> callback.onSuccess(to, send));
            return null;
        }).when(sink).send(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());

        Topology topology = topology(1, shard(RANGE, idList(1, 2, 3)));
        MockCluster.Clock clock = new MockCluster.Clock(100_000_000);
        TestAgent agent = new TestAgent(clock)
        {
            @Override
            public long retrySyncPointDelay(Node node, int attempt, TimeUnit units)
            {
                return units.convert(1L, TimeUnit.MILLISECONDS);
            }
        };
        Node node = createNode(new Node.Id(1), topology, sink, clock, agent, new ShardDistributor.EvenSplit<>(1, ignore -> new IntKey.Splitter()));
        node.durability().shards().reconfigure(8, 63, 1, TimeUnit.HOURS);
        try
        {
            node.durability().shards().updateTopology(topology);
            node.durability().shards().start();
            for (int i = 0; i < requests; i++)
            {
                TxnId min = node.nextTxnIdWithDefaultFlags(Ranges.of(RANGE), Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range);
                AsyncChainUtils.getUninterruptibly(node.durability().sync("test", Txn.Kind.ExclusiveSyncPoint, min, Ranges.of(RANGE), null, null,
                                                                          SyncLocal.NoLocal, SyncRemote.Quorum, SyncReadable.UnknownReadable, 20, TimeUnit.SECONDS),
                                                   20, TimeUnit.SECONDS);
            }
        }
        finally
        {
            ((ThreadPoolScheduler) node.scheduler()).stop();
            node.shutdown();
        }
        return sizes;
    }
}
