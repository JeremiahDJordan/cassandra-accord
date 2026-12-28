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
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.MessageSink;
import accord.api.ProgressLog.NoOpProgressLog;
import accord.api.Scheduler;
import accord.coordinate.CoordinationAdapter;
import accord.coordinate.Timeout;
import accord.impl.DefaultLocalListeners;
import accord.impl.DefaultRemoteListeners;
import accord.impl.DefaultTimeouts;
import accord.impl.InMemoryCommandStores;
import accord.impl.IntKey;
import accord.impl.SizeOfIntersectionSorter;
import accord.impl.TestAgent;
import accord.impl.basic.InMemoryJournal;
import accord.impl.basic.PendingQueue;
import accord.impl.basic.RandomDelayQueue;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockStore;
import accord.impl.mock.MockTopologyService;
import accord.local.DurableBefore;
import accord.local.Node;
import accord.local.ShardDistributor;
import accord.local.TimeService;
import accord.local.UniqueTimeService.AtomicUniqueTime;
import accord.local.durability.DurabilityService.SyncLocal;
import accord.local.durability.DurabilityService.SyncReadable;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.messages.PreAccept;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.TxnId;
import accord.primitives.Unseekables;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.utils.DefaultRandom;
import accord.utils.QueueScheduler;
import accord.utils.RandomSource;
import accord.utils.TinyEnumSet;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncChainUtils;
import accord.utils.async.AsyncChains;
import accord.utils.async.AsyncResult;

import static accord.NetworkFilter.isId;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.spinUntilSuccess;
import static accord.Utils.topology;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;

public class ShardDurabilityTest
{
    private static final Node.Id ID1 = new Node.Id(1);
    private static final Range ALL = IntKey.range(0, 100);
    private static final Range LOW = IntKey.range(0, 50);
    private static final Range HIGH = IntKey.range(50, 100);

    private final RefusingAgent agent = new RefusingAgent();
    private final PendingQueue queue = new RandomDelayQueue(new DefaultRandom(1));

    @Test
    public void testSchedulerOfReturningShardKeepsRunning()
    {
        Topology whole = new Topology(1, shard(ALL, idList(1, 2, 3)));
        Node node = createNode(whole, new TestAgent(new MockCluster.Clock(100)), Scheduler.NEVER_RUN_SCHEDULED);
        ShardDurability durability = new ShardDurability(node);
        durability.updateTopology(whole);
        durability.updateTopology(new Topology(2, shard(LOW, idList(1, 2, 3)), shard(HIGH, idList(1, 2, 3))));
        durability.updateTopology(new Topology(3, shard(ALL, idList(1, 2, 3))));

        ShardDurability.ImmutableView view = durability.immutableView();
        boolean found = false;
        while (view.advance())
        {
            if (!view.shard().range.equals(ALL))
                continue;
            found = true;
            Assertions.assertFalse(view.stopping(), "scheduler for " + ALL + " is stopping");
        }
        Assertions.assertTrue(found);
    }

    @Test
    public void testAdhocRequestAfterSchedulerStopped()
    {
        Topology topology = new Topology(1, shard(ALL, idList(1, 2, 3)));
        Node node = createNode(topology, new TestAgent(new MockCluster.Clock(100)), Scheduler.NEVER_RUN_SCHEDULED);
        ShardDurability durability = new ShardDurability(node);
        durability.start();

        // a finished request leaves a stopped adhoc scheduler registered: Scheduler.NEVER_RUN_SCHEDULED never runs its removal
        durability.request(timedOut("first"));
        ShardDurability.ImmutableView view = durability.immutableView();
        Assertions.assertTrue(view.advance());
        Assertions.assertTrue(view.stopped(), "adhoc scheduler did not stop after its only request finished");

        durability.request(request("live"));
        view = durability.immutableView();
        boolean found = false;
        while (view.advance())
            found |= !view.stopped() && "live".equals(view.requestedBy());
        Assertions.assertTrue(found, "live request was not scheduled");
    }

    @Test
    public void testRequestForUnknownEpochGoesOnOnceItIsKnown() throws Throwable
    {
        Topology topology1 = new Topology(1, shard(ALL, idList(1, 2, 3)));
        Topology topology2 = new Topology(2, shard(ALL, idList(1, 2, 3)));
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(topology1).setFetchTopology(epoch -> topology2)
                                              .agent(ImpatientAgent::new).build())
        {
            Node node = cluster.get(1);
            Ranges ranges = Ranges.single(ALL);
            // it only starts at once if no other sync point is under way
            List<AsyncResult<?>> requests = new ArrayList<>();
            for (int i = 0; i < 20; i++)
            {
                requests.add(node.durability().sync("Test " + i, ExclusiveSyncPoint, TxnId.minForEpoch(2), ranges, SyncLocal.NoLocal, SyncRemote.Quorum, SyncReadable.UnknownReadable, 1, TimeUnit.MINUTES));
                Thread.sleep(50);
            }
            cluster.nodes(1, 2, 3).forEach(n -> n.topology().reportTopology(topology2));
            for (AsyncResult<?> request : requests)
                AsyncChainUtils.getUninterruptibly(request, 30, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testRequestDoesNotWaitForBackoffOfBackgroundSyncPoint()
    {
        ShardDurability durability = createDurability();
        agent.refuse = 1;
        runUntilAttempt(1);
        Assertions.assertNull(requestedBy(durability));

        durability.request(request("live"));
        Assertions.assertEquals("live", requestedBy(durability));
        Assertions.assertEquals(2, agent.attempts);

        // the next attempt of the background one must not come in between
        run(TimeUnit.MINUTES.toMillis(5));
        Assertions.assertEquals("live", requestedBy(durability));
        Assertions.assertEquals(2, agent.attempts);
    }

    @Test
    public void testWaitingRequestStartsWhenBackgroundSyncPointFails()
    {
        ShardDurability durability = createDurability();
        // the first background sync point goes before the request
        agent.refuse = 1;
        durability.request(request("live"));
        Assertions.assertEquals("live", requestedBy(durability));
        Assertions.assertEquals(2, agent.attempts);
    }

    @Test
    public void testFinishedRequestIsNotRetried()
    {
        ShardDurability durability = createDurability();
        // the background sync point fails first, then that of the request, which times out meanwhile
        DurabilityRequest request = request("first");
        agent.refuse = 2;
        agent.onLastRefusal = request::timeout;
        durability.request(request);
        assertBackgroundIsActive(durability);
        Assertions.assertEquals(3, agent.attempts);
    }

    @Test
    public void testRequestThatFinishesDuringItsBackoffIsNotRetried()
    {
        ShardDurability durability = createDurability();
        DurabilityRequest request = request("first");
        agent.refuse = 2;
        durability.request(request);
        Assertions.assertEquals("first", requestedBy(durability));

        request.timeout();
        runUntilAttempt(3);
        assertBackgroundIsActive(durability);
    }

    @Test
    public void testFinishedRequestDoesNotEndBackoffOfBackgroundSyncPoint()
    {
        ShardDurability durability = createDurability();
        agent.refuse = 1;
        runUntilAttempt(1);

        DurabilityRequest request = request("first");
        request.timeout();
        durability.request(request);
        Assertions.assertEquals(1, agent.attempts);

        runUntilAttempt(2);
        assertBackgroundIsActive(durability);
    }

    @Test
    public void testRequestSkipsWhatAnotherNodeHasCovered() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(new Topology(1, shard(ALL, idList(1, 2, 3))))
                                              .agent(ImpatientAgent::new).build())
        {
            CountDownLatch asked = new CountDownLatch(1), covered = new CountDownLatch(1);
            AtomicReference<Unseekables<?>> firstAfterCovered = new AtomicReference<>();
            cluster.networkFilter.addFilter(isId(idList(1)), isId(idList(2, 3)), message -> {
                if (!(message instanceof PreAccept))
                    return false;
                asked.countDown();
                if (covered.getCount() > 0)
                    return true;
                firstAfterCovered.compareAndSet(null, ((PreAccept) message).scope);
                return false;
            });

            AsyncResult<?> request = sync(cluster.get(1), ALL, SyncLocal.Self, SyncRemote.NoRemote);
            Assertions.assertTrue(asked.await(10, TimeUnit.SECONDS));
            // done once node 1 has counted the sync point of node 2
            AsyncResult<?> low = sync(cluster.get(1), LOW, SyncLocal.Self, SyncRemote.NoRemote);
            sync(cluster.get(2), LOW, SyncLocal.NoLocal, SyncRemote.Quorum);
            AsyncChainUtils.getUninterruptibly(low, 30, TimeUnit.SECONDS);
            Assertions.assertFalse(request.isDone());
            covered.countDown();

            AsyncChainUtils.getUninterruptibly(request, 30, TimeUnit.SECONDS);
            Assertions.assertFalse(firstAfterCovered.get().intersects(Ranges.of(LOW)));
        }
    }

    private static AsyncResult<?> sync(Node node, Range range, SyncLocal local, SyncRemote remote)
    {
        return node.durability().sync("Test", ExclusiveSyncPoint, Ranges.of(range), local, remote, SyncReadable.UnknownReadable, 30, TimeUnit.SECONDS);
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

    private static class RefusingAgent extends TestAgent
    {
        int attempts, refuse;
        Runnable onLastRefusal = () -> {};

        RefusingAgent()
        {
            super(new MockCluster.Clock(100));
        }

        @Override
        public AsyncChain<TxnId> awaitStaleId(Node node, TxnId staleId, boolean isRequested)
        {
            ++attempts;
            if (refuse == 0)
                return super.awaitStaleId(node, staleId, isRequested);

            if (--refuse == 0)
                onLastRefusal.run();
            return AsyncChains.failure(Timeout.unsafeTimeout(staleId, null));
        }
    }

    private void run(long millis)
    {
        long until = queue.nowInMillis() + millis;
        while (queue.nowInMillis() < until)
            ((Runnable) queue.poll()).run();
    }

    private void runUntilAttempt(int attempt)
    {
        while (agent.attempts < attempt)
            ((Runnable) queue.poll()).run();
        Assertions.assertEquals(attempt, agent.attempts);
    }

    private ShardDurability createDurability()
    {
        Topology topology = new Topology(1, shard(ALL, idList(1, 2, 3)));
        ShardDurability durability = new ShardDurability(createNode(topology, agent, new QueueScheduler(ID1.id, queue)));
        durability.updateTopology(topology);
        durability.start();
        return durability;
    }

    /**
     * The part that failed first is tried again
     */
    private static void assertBackgroundIsActive(ShardDurability durability)
    {
        ShardDurability.ImmutableView view = durability.immutableView();
        Assertions.assertTrue(view.advance());
        Assertions.assertNull(view.requestedBy());
        Assertions.assertNotNull(view.active());
        Assertions.assertEquals(0, view.activeIndex());
    }

    private static Object requestedBy(ShardDurability durability)
    {
        ShardDurability.ImmutableView view = durability.immutableView();
        Assertions.assertTrue(view.advance());
        return view.requestedBy();
    }

    private static DurabilityRequest timedOut(String requestedBy)
    {
        DurabilityRequest request = request(requestedBy);
        request.timeout();
        return request;
    }

    @Test
    void durabilityAdvancesAfterRangeRemoval()
    {
        Shard dropped = shard(IntKey.range(0, 100), idList(1)), live = shard(IntKey.range(100, 200), idList(1));
        Shard dropping = Shard.create(dropped.range, dropped.nodes, idSet(1), new TinyEnumSet<>(Shard.Flag.PENDING_REMOVAL));
        try (MockCluster cluster = MockCluster.builder().nodes(1).topology(topology(1, dropped, live)).build())
        {
            Node node = cluster.get(1);
            node.topology().reportTopology(topology(2, dropping, live));
            node.topology().reportTopology(topology(3, live));

            // The last range to retire in epoch 2 is the one being removed.
            node.topology().onEpochRetired(Ranges.of(live.range), 2);
            node.topology().onEpochRetired(Ranges.of(dropped.range), 2);
            Assertions.assertEquals(3, node.topology().minEpoch());

            node.durability().shards().setShardCycleTime(200, TimeUnit.MILLISECONDS);
            spinUntilSuccess(() -> Assertions.assertEquals(3, node.durableBefore().minEntry(Ranges.of(live.range)).universal.epoch()));
        }
    }

    @Test
    void retiresRestOfRangeAfterPartOfIt()
    {
        Shard live = shard(IntKey.range(0, 100), idList(1)), dropped = shard(IntKey.range(100, 200), idList(1));
        Shard dropping = Shard.create(dropped.range, dropped.nodes, idSet(1), new TinyEnumSet<>(Shard.Flag.PENDING_REMOVAL));
        try (MockCluster cluster = MockCluster.builder().nodes(1).topology(topology(1, live, dropped)).build())
        {
            Node node = cluster.get(1);
            node.topology().reportTopology(topology(2, live, dropping));
            node.topology().onEpochRetired(Ranges.of(IntKey.range(100, 150)), 2);

            node.durability().shards().setShardCycleTime(200, TimeUnit.MILLISECONDS);
            spinUntilSuccess(() -> Assertions.assertEquals(Ranges.of(dropped.range), node.topology().active().getKnown(2).retired()));
        }
    }

    private static DurabilityRequest request(String requestedBy)
    {
        DurabilityLevel level = new DurabilityLevel(SyncLocal.KnownToSelf, SyncRemote.NoRemote, SyncReadable.UnknownReadable, null);
        return new DurabilityRequest(requestedBy, null, TxnId.NONE, Ranges.of(IntKey.range(10, 20)), level, 0, Long.MAX_VALUE);
    }

    private static Node createNode(Topology topology, TestAgent agent, Scheduler scheduler)
    {
        MockCluster.Clock clock = new MockCluster.Clock(100);
        RandomSource random = new DefaultRandom();
        MockStore store = new MockStore();
        Node node = new Node(ID1, new MessageSink.NoOpSink(), new MockTopologyService(ignore -> null, topology),
                             clock, new AtomicUniqueTime(clock),
                             () -> store,
                             new ShardDistributor.EvenSplit(1, ignore -> new IntKey.Splitter()),
                             agent, random.fork(), scheduler,
                             SizeOfIntersectionSorter.SUPPLIER, DefaultRemoteListeners::new,
                             time -> new DefaultTimeouts(time, Runnable::run),
                             ignore -> ignore2 -> new NoOpProgressLog(),
                             DefaultLocalListeners.Factory::new,
                             InMemoryCommandStores.Synchronized::new,
                             new CoordinationAdapter.DefaultFactory(),
                             DurableBefore.NOOP_PERSISTER,
                             new InMemoryJournal(ID1, random.fork()));
        AsyncChainUtils.awaitUninterruptibly(node.unsafeStart().chain());
        node.topology().reportTopology(topology);
        return node;
    }
}
