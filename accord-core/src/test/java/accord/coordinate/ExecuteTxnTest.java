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
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.Result;
import accord.api.TopologySorter;
import accord.coordinate.ExecuteFlag.CoordinationFlags;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockStore;
import accord.impl.mock.Network;
import accord.local.Node;
import accord.local.Node.Id;
import accord.local.RefuseRequests;
import accord.messages.InformDurable;
import accord.messages.PreAccept;
import accord.messages.ReadData;
import accord.primitives.Ballot;
import accord.primitives.Deps;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.Ranges;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Shard;
import accord.topology.ShardSelection;
import accord.topology.Topologies;
import accord.topology.Topology;
import accord.utils.SortedArrays.SortedArrayList;
import accord.utils.async.AsyncChainUtils;
import accord.utils.async.AsyncResult;
import accord.utils.async.AsyncResults;

import static accord.NetworkFilter.anyId;
import static accord.NetworkFilter.isMessageType;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.Txn.Kind.Write;
import static accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithDeps;

/**
 * Executes a transaction while replicas of its key are catching up
 */
public class ExecuteTxnTest
{
    private static final Keys KEYS = keys(150);
    private static final Txn BLIND_WRITE = new Txn.InMemory(KEYS, MockStore.read(Keys.EMPTY), MockStore.QUERY, MockStore.update(KEYS));

    @Test
    public void unreadableReplicasExecuteWithoutRead() throws Exception
    {
        execute(BLIND_WRITE, idList());
    }

    @Test
    public void unreadableReplicasExecuteWithRead() throws Exception
    {
        execute(writeTxn(KEYS), idList());
    }

    @Test
    public void staleReplicasAreNotAsked()
    {
        ExecutionException e = Assertions.assertThrows(ExecutionException.class, () -> execute(writeTxn(KEYS), idList(1, 2, 3)));
        Assertions.assertTrue(e.getCause() instanceof Exhausted, () -> e.getCause().toString());
    }

    @Test
    public void unreadablePrivilegedCoordinatorHandsOver() throws Exception
    {
        Topology topology = new Topology(1, shard(range(100, 200), idList(1, 2, 3), idSet(1, 2, 3)));
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(topology).topologySorter(new Unreadable(1)).build())
        {
            Node node = cluster.get(1);
            TxnId next = node.nextTxnIdWithDefaultFlags(KEYS, Write, Key);
            TxnId txnId = new TxnId(next.epoch(), next.hlc(), PrivilegedCoordinatorWithDeps.bits, Write, Key, next.node);
            Txn txn = writeTxn(KEYS);
            FullRoute<?> route = node.computeRoute(txnId, KEYS);
            Topologies topologies = node.topology().active().withUnsyncedEpochs(route, txnId, txnId);
            for (Id to : topologies.nodes())
                cluster.get(to).receive(new PreAccept(to, topologies, txnId, txn, null, false, route), node.id(), Network.replyCtxFor(-1));
            execute(node, ExecutePath.FAST, Ballot.ZERO, txnId, txn);

            List<Coordination> coordinations = new ArrayList<>();
            node.coordinations().forEach(txnId, coordinations::add);
            Assertions.assertTrue(coordinations.stream().noneMatch(ExecuteTxn.class::isInstance), coordinations::toString);
        }
    }

    @Test
    public void refusingCoordinatorIsNotStable() throws Exception
    {
        Topology topology = new Topology(1, shard(range(100, 200), idList(1, 2, 3), idSet(1, 2, 3)));
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(topology).topologySorter(new Unreadable()).build())
        {
            Node node = cluster.get(1);
            RefuseRequests.refuse(node, Ranges.of(range(100, 200)));
            // only node 2 commits, and nobody can read
            cluster.networkFilter.isolate(new Id(3));
            cluster.networkFilter.addFilter(anyId(), anyId(), isMessageType(ReadData.class));
            List<InformDurable> informed = new CopyOnWriteArrayList<>();
            cluster.networkFilter.addFilter(anyId(), anyId(), message -> {
                if (message instanceof InformDurable)
                    informed.add((InformDurable) message);
                return false;
            });

            TxnId txnId = node.nextTxnIdWithDefaultFlags(KEYS, Write, Key);
            Assertions.assertThrows(ExecutionException.class, () -> execute(node, ExecutePath.RECOVER, Ballot.MAX, txnId, writeTxn(KEYS)));
            Thread.sleep(500);
            Assertions.assertTrue(informed.isEmpty(), informed::toString);
        }
    }

    private static void execute(Txn txn, SortedArrayList<Id> stale) throws Exception
    {
        // node 4 needs a command store to coordinate
        Shard other = shard(range(0, 100), idList(4), idSet(4));
        Shard shard = shard(range(100, 200), idList(1, 2, 3), idSet(1, 2, 3));
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(4)
                                              .topology(new Topology(1, Shard.NO_NODES, Shard.NO_NODES, stale, other, shard))
                                              .topologySorter(new Unreadable(1, 2, 3))
                                              .build())
        {
            Node node = cluster.get(4);
            execute(node, ExecutePath.RECOVER, Ballot.MAX, node.nextTxnIdWithDefaultFlags(KEYS, Write, Key), txn);
        }
    }

    private static void execute(Node node, ExecutePath path, Ballot ballot, TxnId txnId, Txn txn) throws Exception
    {
        FullRoute<?> route = node.computeRoute(txnId, KEYS);
        Topologies topologies = node.topology().active().withUnsyncedEpochs(route, txnId, txnId);
        AsyncResult.Settable<Result> executed = AsyncResults.settable();
        new ExecuteTxn(node, node.someExclusiveExecutor(), topologies, route, ballot, path, CoordinationFlags.none(),
                       txnId, txn, txnId, Deps.NONE, Deps.NONE, executed.settingCallback()).start();
        AsyncChainUtils.getUninterruptibly(executed, 10, TimeUnit.SECONDS);
    }

    private static class Unreadable implements TopologySorter.Supplier, TopologySorter
    {
        private final Set<Id> unreadable;

        private Unreadable(int... unreadable)
        {
            this.unreadable = idSet(unreadable);
        }

        @Override
        public TopologySorter get(Topology topology)
        {
            return this;
        }

        @Override
        public TopologySorter get(Topologies topologies)
        {
            return this;
        }

        @Override
        public int compare(Id node1, Id node2, ShardSelection shards)
        {
            return node1.compareTo(node2);
        }

        @Override
        public NodeStatus status(Id node)
        {
            return unreadable.contains(node) ? NodeStatus.UNREADABLE : NodeStatus.HEALTHY;
        }
    }
}
