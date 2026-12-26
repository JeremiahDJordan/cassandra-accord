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

import com.google.common.base.Predicates;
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
import accord.local.ExecutionContext;
import accord.local.Node;
import accord.local.RedundantBefore;
import accord.messages.Accept;
import accord.messages.Apply;
import accord.messages.Callback;
import accord.messages.Commit;
import accord.messages.PreAccept;
import accord.messages.ReadData;
import accord.messages.Request;
import accord.messages.SetShardDurable;
import accord.messages.WaitUntilApplied;
import accord.primitives.MinimalSyncPoint;
import accord.primitives.PartialDeps;
import accord.primitives.Range;
import accord.primitives.RangeRoute;
import accord.primitives.Ranges;
import accord.primitives.Routable;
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
import static accord.local.RedundantStatus.Property.SHARD_APPLIED;
import static accord.local.RedundantStatus.SomeStatus.LOCALLY_APPLIED_ONLY;
import static accord.local.RedundantStatus.SomeStatus.SHARD_APPLIED_ONLY;
import static accord.primitives.Status.Durability.HasOutcome.Universal;

class CoordinateSyncPointTest
{
    static final Node.Id N1 = new Node.Id(1);
    static final Node.Id N2 = new Node.Id(2);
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
    void earlierOwnerLearnsShardDurability() throws Throwable
    {
        Node.Id n3 = new Node.Id(3), n4 = new Node.Id(4);
        Range range = IntKey.range(100, 200);
        Ranges ranges = Ranges.single(range);
        Topology t1 = new Topology(1, Utils.shard(range, new SortedArrayList<>(new Node.Id[] { N1, N2, n3 })));
        Topology t2 = new Topology(2, Utils.shard(range, new SortedArrayList<>(new Node.Id[] { N1, n3, n4 })));
        try (MockCluster cluster = MockCluster.builder().nodes(4).topology(t1).build())
        {
            cluster.nodes(1, 2, 3, 4).forEach(node -> node.topology().reportTopology(t2));

            Node node1 = cluster.get(1), node2 = cluster.get(2);
            TxnId syncId = new TxnId(2, node1.now(), 0, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, node1.id());
            RangeRoute route = (RangeRoute) node1.computeRoute(syncId, ranges);
            node1.send(N2, new SetShardDurable(new MinimalSyncPoint(syncId, syncId, route), Universal), null);

            Utils.spinUntilSuccess(() -> {
                for (CommandStore store : node2.commandStores().all())
                    Assertions.assertTrue(store.unsafeGetRedundantBefore().min(ranges, bounds -> bounds.maxBound(SHARD_APPLIED)).compareTo(syncId) >= 0);
            });
        }
    }

    @Test
    void retiredRangeIgnoresShardDurability() throws Throwable
    {
        Node.Id n3 = new Node.Id(3), n4 = new Node.Id(4);
        Range kept = IntKey.range(0, 4), lost = IntKey.range(4, 8);
        SortedArrayList<Node.Id> before = new SortedArrayList<>(new Node.Id[] { N1, N2, n3 }), after = new SortedArrayList<>(new Node.Id[] { N1, n3, n4 });
        Topology t1 = new Topology(1, Utils.shard(IntKey.range(0, 100), before));
        Topology t2 = new Topology(2, Utils.shard(kept, before), Utils.shard(lost, after), Utils.shard(IntKey.range(8, 100), before));
        try (MockCluster cluster = MockCluster.builder().nodes(4).topology(t1).build())
        {
            Node node1 = cluster.get(1), node2 = cluster.get(2);
            TxnId retiredBy = new TxnId(2, node1.now(), 0, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, node1.id());
            TxnId later = new TxnId(2, retiredBy.hlc() + 1, 0, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, node1.id());
            // node 2 mustn't hear of other sync points
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), Predicates.alwaysTrue(), message -> message instanceof SetShardDurable && !((SetShardDurable) message).syncPoint.syncId.equals(later));
            cluster.nodes(1, 2, 3, 4).forEach(node -> node.topology().reportTopology(t2));

            // the store that owned the lost range also has a part of the others
            CommandStore store = node2.commandStores().unsafeForKey(IntKey.routing(1));
            Utils.spinUntilSuccess(() -> Assertions.assertTrue(store.unsafeGetRedundantBefore().removeLostOrStale(Ranges.of(lost)).isEmpty()));
            AsyncChainUtils.getUninterruptibly(store.chain((ExecutionContext.Empty) () -> "Test", safeStore -> {
                safeStore.upsertRedundantBefore(RedundantBefore.create(Ranges.of(lost), retiredBy, LOCALLY_APPLIED_ONLY));
                safeStore.upsertRedundantBefore(RedundantBefore.create(Ranges.of(lost), retiredBy, SHARD_APPLIED_ONLY));
                return null;
            }));

            RangeRoute route = (RangeRoute) node1.computeRoute(later, Ranges.of(kept, lost));
            node1.send(N2, new SetShardDurable(new MinimalSyncPoint(later, later, route), Universal), null);
            Utils.spinUntilSuccess(() -> Assertions.assertTrue(store.unsafeGetRedundantBefore().min(Ranges.of(kept), bounds -> bounds.maxBound(SHARD_APPLIED)).compareTo(later) >= 0));
            Assertions.assertEquals(retiredBy, store.unsafeGetRedundantBefore().max(Ranges.of(lost), bounds -> bounds.maxBound(SHARD_APPLIED)));
        }
    }

    @Test
    void earlierOwnerLearnsShardDurabilityOfRetiredEpoch() throws Throwable
    {
        Node.Id n3 = new Node.Id(3), n4 = new Node.Id(4);
        Range lost = IntKey.range(4, 8);
        SortedArrayList<Node.Id> before = new SortedArrayList<>(new Node.Id[] { N1, N2, n3 }), after = new SortedArrayList<>(new Node.Id[] { N1, n3, n4 });
        Topology t1 = new Topology(1, Utils.shard(IntKey.range(0, 100), before));
        Topology t2 = new Topology(2, Utils.shard(IntKey.range(0, 4), before), Utils.shard(lost, after), Utils.shard(IntKey.range(8, 100), before));
        Topology t3 = t2.withEpoch(3);
        try (MockCluster cluster = MockCluster.builder().nodes(4).topology(t1).build())
        {
            Node node1 = cluster.get(1), node2 = cluster.get(2);
            TxnId syncId = new TxnId(2, node1.now(), 0, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, node1.id());
            // node 2 mustn't hear of it from another sync point
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), Predicates.alwaysTrue(), message -> message instanceof SetShardDurable && !((SetShardDurable) message).syncPoint.syncId.equals(syncId));
            cluster.nodes(1, 2, 3, 4).forEach(node -> node.topology().reportTopology(t2));
            cluster.nodes(1, 2, 3, 4).forEach(node -> node.topology().reportTopology(t3));

            // the store that owned the lost range also has a part of the others
            CommandStore store = node2.commandStores().unsafeForKey(IntKey.routing(1));
            node2.topology().onEpochRetired(t1.ranges(), 2);
            Assertions.assertEquals(3, node2.topology().minEpoch());

            RangeRoute route = (RangeRoute) node1.computeRoute(syncId, Ranges.of(lost));
            node1.send(N2, new SetShardDurable(new MinimalSyncPoint(syncId, syncId, route), Universal), null);
            Utils.spinUntilSuccess(() -> Assertions.assertTrue(store.unsafeGetRedundantBefore().min(Ranges.of(lost), bounds -> bounds.maxBound(SHARD_APPLIED)).compareTo(syncId) >= 0));
        }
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