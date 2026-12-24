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

package accord.coordinate;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.Utils;
import accord.api.AsyncExecutor;
import accord.api.MessageSink;
import accord.coordinate.ExecuteFlag.ExecuteFlags;
import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.CommandStore;
import accord.local.Node;
import accord.messages.Accept;
import accord.messages.Apply;
import accord.messages.Callback;
import accord.messages.Commit;
import accord.messages.PreAccept;
import accord.messages.ReadData;
import accord.messages.Request;
import accord.messages.WaitUntilApplied;
import accord.primitives.PartialDeps;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.SyncPoint;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topologies;
import accord.topology.Topology;
import accord.topology.TopologyUtils;
import accord.utils.SortedArrays.SortedArrayList;
import accord.utils.async.AsyncChainUtils;
import accord.utils.async.AsyncResult;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;

import static accord.coordinate.CoordinationAdapter.Adapters.exclusiveSyncPoint;
import static accord.local.durability.DurabilityService.SyncLocal.NoLocal;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static accord.local.durability.DurabilityService.SyncRemote.Quorum;

class CoordinateSyncPointTest
{
    static final Node.Id N1 = new Node.Id(1);
    static final Node.Id N2 = new Node.Id(2);
    static final Node.Id N3 = new Node.Id(3);
    static final Node.Id N4 = new Node.Id(4);
    static final SortedArrayList<Node.Id> ALL = new SortedArrayList(new Node.Id[] { N1, N2 });

    @Test
    void rangeMovedOffNode()
    {
        Topology t1 = TopologyUtils.initialTopology(ALL, Ranges.single(IntKey.range(0, 100)), ALL.size());
        Range removed = IntKey.range(10, 100);
        Topology t2 = new Topology(t1.epoch() + 1,
                                   Utils.shard(IntKey.range(0, 10), ALL),
                                   Utils.shard(removed, new SortedArrayList<>(new Node.Id[] { N2 })));

        Node n1 = Utils.createNode(N1, t1, happyPathMessaging(), new MockCluster.Clock(0), new TestAgent.RethrowAgent());
        n1.topology().reportTopology(t2);
        for (Node.Id node : ALL)
            n1.topology().onReadyToCoordinate(node, t1.epoch());

        awaitApplied(n1, removed);
    }

    @Test
    void rangeRemovedGlobally()
    {
        Topology t1 = TopologyUtils.initialTopology(ALL, Ranges.single(IntKey.range(0, 100)), ALL.size());
        Range removed = IntKey.range(10, 100);
        Topology t2 = new Topology(t1.epoch() + 1,
                                   Utils.shard(IntKey.range(0, 10), ALL));

        Node n1 = Utils.createNode(N1, t1, happyPathMessaging(), new MockCluster.Clock(0), new TestAgent.RethrowAgent());
        n1.topology().reportTopology(t2);
        for (Node.Id node : ALL)
            n1.topology().onReadyToCoordinate(node, t1.epoch());

        awaitApplied(n1, removed);

        n1.topology().onEpochRetired(Ranges.single(removed), t2.epoch());
        awaitApplied(n1, removed);

        n1.topology().onEpochClosed(Ranges.single(removed), t2.epoch());
        awaitApplied(n1, removed);
    }

    @Test
    void replicasLearnQuorumDurabilityWithReplicaDown() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).replication(3).build())
        {
            cluster.networkFilter.isolate(N3);
            Node n1 = cluster.get(N1);
            Ranges ranges = n1.topology().current().ranges();
            SyncPoint syncPoint = AsyncChainUtils.getUninterruptibly(CoordinateSyncPoint.exclusive(n1, ranges));
            AsyncChainUtils.getUninterruptibly(ExecuteSyncPoint.coordinate(n1, syncPoint, 1).onDone());

            for (Node node : cluster.nodes(1, 2))
                Utils.spinUntilSuccess(() -> Assertions.assertTrue(node.durableBefore().minEntry(ranges).quorum.compareTo(syncPoint.syncId) >= 0));

            for (Node node : cluster.nodes(1, 2))
                Assertions.assertTrue(node.durableBefore().minEntry(ranges).universal.compareTo(syncPoint.syncId) < 0);
        }
    }

    @Test
    void noInterimQuorumOnceLaterEpochIsRequested()
    {
        Range range = IntKey.range(0, 100);
        Topology t1 = new Topology(1, Utils.shard(range, new SortedArrayList<>(new Node.Id[] { N1, N2, N3 })));
        Topology t2 = new Topology(2, Utils.shard(range, new SortedArrayList<>(new Node.Id[] { N1, N3, N4 })));

        // a dependency executes in t2: N1 has applied the sync point, N2 must also execute it in t2, N3 responds last
        List<Runnable> pending = new ArrayList<>();
        MessageSink messaging = happyPathMessaging();
        Mockito.doAnswer(args -> {
            Node.Id to = args.getArgument(0);
            WaitUntilApplied request = args.getArgument(1);
            if (to.equals(N2) && request.executeAtEpoch == t1.epoch()) onSuccess(args, new ReadData.ReadOkWithFutureEpoch(null, null, t2.epoch()));
            else pending.add(() -> onSuccess(args, new ReadData.ReadOk(null, null, 0)));
            return null;
        }).when(messaging).send(Mockito.any(), Mockito.any(WaitUntilApplied.class), Mockito.any(), Mockito.any());

        Node n1 = Utils.createNode(N1, t1, messaging, new MockCluster.Clock(0), new TestAgent.RethrowAgent());
        n1.topology().reportTopology(t2);

        TxnId txnId = new TxnId(1, n1.now(), 0, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, N1);
        SyncPoint syncPoint = AsyncChainUtils.getUnchecked(CoordinateSyncPoint.exclusive(n1, txnId, Ranges.single(range)));
        AsyncResult<?> sync = n1.durability().sync("test", Txn.Kind.ExclusiveSyncPoint, txnId, Ranges.single(range), null, null, NoLocal, Quorum, UnknownReadable, 1, TimeUnit.HOURS);
        ExecuteSyncPoint.coordinate(n1, syncPoint, 1);
        Assertions.assertFalse(sync.isDone());

        // ends the execution in t1, and starts the one up to t2
        pending.remove(0).run();
        Assertions.assertFalse(pending.isEmpty());
        Assertions.assertFalse(sync.isDone());

        while (!pending.isEmpty())
            pending.remove(0).run();
        Assertions.assertTrue(sync.isSuccess());
    }

    private static TxnId awaitApplied(Node node, Range removed)
    {
        var await = CoordinateSyncPoint.exclusive(node, new TxnId(1, node.now(), 0, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, node.id()), Ranges.single(removed))
                                       .flatMap(syncPoint ->
                                                        // the test uses an executor that runs everything right away, so this gets called outside the CommandStore
                                               {
                                                   CommandStore store = node.commandStores().forId(0);
                                                   return store.chain(() -> {
                                                       Topologies topologies = exclusiveSyncPoint().forExecution(node, syncPoint.route, syncPoint.syncId, syncPoint.syncId, syncPoint.waitFor);
                                                       ExecuteSyncPoint execute = new ExecuteSyncPoint(node, store, topologies, syncPoint, 1, new ExecuteSyncPoint.DurabilityResults());
                                                       execute.start();
                                                       return execute.onDone();
                                                   });
                                               }
                                               ).flatMap(AsyncResult::chain).beginAsResult();

        return AsyncChainUtils.getUnchecked(await).syncId;
    }

    private static MessageSink happyPathMessaging()
    {
        MessageSink msg = Mockito.mock(MessageSink.class);
        Mockito.doAnswer(args -> {
            Request request = args.getArgument(1);

            if (request instanceof PreAccept)
            {
                PreAccept preAccept = (PreAccept) request;
                onSuccess(args, new PreAccept.PreAcceptOk(preAccept.txnId, preAccept.txnId, PartialDeps.NONE, ExecuteFlags.none()));
            }
            else if (request instanceof Accept)
            {
                onSuccess(args, new Accept.AcceptReply(((Accept) request).scope, PartialDeps.NONE));
            }
            else if (request instanceof Commit)
            {
                onSuccess(args, new ReadData.ReadOk(null, null, 0));
            }
            else if (request instanceof Apply)
            {
                onSuccess(args, Apply.ApplyReply.Applied);
            }
            else if (request instanceof WaitUntilApplied)
            {
                onSuccess(args, new ReadData.ReadOk(null, null, 0));
            }
            else
            {
                throw new AssertionError("Unexpected request: " + request);
            }
            return null;
        }).when(msg).send(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
        return msg;
    }

    private static <T> void onSuccess(InvocationOnMock args, T reply)
    {
        Node.Id to = args.getArgument(0);
        AsyncExecutor executor = args.getArgument(2);
        Callback<T> cb = args.getArgument(3);
        executor.execute(() -> cb.onSuccess(to, reply));
    }
}