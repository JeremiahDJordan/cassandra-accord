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

import accord.impl.mock.MockCluster;
import accord.impl.mock.MockTopologyService;
import accord.local.Command;
import accord.local.Node;
import accord.local.SafeCommand;
import accord.local.StoreParticipants;
import accord.messages.Apply;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.primitives.*;
import accord.topology.Topology;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncChainUtils;
import accord.utils.async.AsyncResult;

import com.google.common.base.Predicates;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongFunction;

import static accord.Utils.*;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.primitives.Txn.Kind.Write;

import static accord.utils.async.AsyncChainUtils.getUninterruptibly;

public class TopologyChangeTest
{
    @Test
    void disjointElectorate() throws Throwable
    {
        Keys keys = keys(150);
        Range range = range(100, 200);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2)));
        Topology topology2 = topology(2, shard(range, idList(3, 4, 5), idSet(4, 5)));
        LongFunction<Topology> fetchTopology = (epoch) -> {
            Assertions.assertEquals(2, epoch);
            return topology2;
        };
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(5)
                                              .topology(topology1)
                                              .setFetchTopology(fetchTopology)
                                              .build())
        {
            Node node1 = cluster.get(1);
            TxnId txnId1 = node1.nextTxnIdWithDefaultFlags(keys, Write, Key);
            Txn txn1 = writeTxn(keys);
            getUninterruptibly(node1.coordinate(txnId1, txn1));

            getUninterruptibly(node1.commandStores().forEach("Test", txnId1, keys.toParticipants(), 1, 1, safeStore -> {
                StoreParticipants participants = StoreParticipants.read(safeStore, keys.toParticipants(), txnId1);
                Command command = safeStore.get(txnId1, participants).current();
                Assertions.assertTrue(command.partialDeps().isEmpty());
            }));

            // A visibility sync point can carry the dependency on the first write.
            Set<TxnId> witnesses = ConcurrentHashMap.newKeySet();
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), Predicates.alwaysTrue(), message -> {
                if (message instanceof Apply)
                {
                    Apply apply = (Apply) message;
                    if (apply.txnId.is(Txn.Kind.VisibilitySyncPoint) && apply.deps().contains(txnId1))
                        witnesses.add(apply.txnId);
                }
                return false;
            });

            for (Node node : cluster.nodes(4, 5))
            {
                getUninterruptibly(node.topology().await(2, null), 2, TimeUnit.MINUTES);
                getUninterruptibly(node.topology().active().epochReady(2).coordinate, 2, TimeUnit.MINUTES);
            }

            Node node4 = cluster.get(4);
            TxnId txnId2 = node4.nextTxnIdWithDefaultFlags(2, cluster.get(5).uniqueNow(), keys, Write, Key, TxnId.Cardinality.Any);
            Txn txn2 = writeTxn(keys);
            getUninterruptibly(node4.coordinate(txnId2, txn2));

            for (Node node : cluster.nodes(4, 5))
            {
                spinUntilSuccess(() -> getUninterruptibly(node.commandStores().forEach("Test", txnId2, keys.toParticipants(), 2, 2, safeStore -> {
                    SafeCommand safeCommand = safeStore.ifInitialised(txnId2);
                    Assertions.assertNotNull(safeCommand);
                    Command command = safeCommand.current();
                    Assertions.assertTrue(command.saveStatus().hasBeen(Status.Stable), () -> command.saveStatus().toString());
                    PartialDeps deps = command.partialDeps();
                    Assertions.assertNotNull(deps);
                    Assertions.assertTrue(deps.contains(txnId1) || deps.txnIds().stream().anyMatch(witnesses::contains), deps::toString);
                })));
            }
        }
    }

    private static boolean isExclSyncPoint(Message message)
    {
        if (!(message instanceof PreAccept))
            return false;

        PreAccept preAccept = (PreAccept) message;
        return preAccept.txnId.is(ExclusiveSyncPoint);
    }

    private static void assertEpochRejection(Node node, Keys keys, long epoch, boolean rejectionExpected)
    {
        RoutingKeys participants = keys.toParticipants();
        try
        {
            if (node.epoch() < epoch)
                throw new AssertionError(String.format("node[%s] epoch %s is less than check epoch %s", node.id(), node.epoch(), epoch));

            node.commandStores().forEach("Test", participants, 1, node.epoch(), safeStore -> {
                boolean rejected = safeStore.commandStore().isRejectedIfNotPreAccepted(TxnId.minForEpoch(epoch), participants);
                if (rejected != rejectionExpected)
                {
                    String msg = String.format("Epoch %s %s rejected on node %s and a rejection %s expected",
                                               epoch,
                                               rejected? "was" : "was not",
                                               node.id(),
                                               rejectionExpected? "was" : "was not");
                    throw new AssertionError(msg);
                }
            });
        }
        catch (Throwable e)
        {
            throw new RuntimeException(e);
        }
    }

    private static <V> V getUncheckedTimeout(AsyncResult<V> result, long timeout, TimeUnit unit)
    {
        return getUncheckedTimeout(result.chain(), timeout, unit);
    }

    private static <V> V getUncheckedTimeout(AsyncChain<V> chain, long timeout, TimeUnit unit)
    {
        try
        {
            return AsyncChainUtils.getUninterruptibly(chain, timeout, unit);
        }
        catch (ExecutionException | TimeoutException e)
        {
            throw new RuntimeException(e);
        }
    }

    /**
     * Confirm that a new node won't start coordinating before it's applied its own bootstrap exclusiveSync point
     */
    @Test
    void lateBarrierTest() throws Throwable
    {
        Keys keys = keys(150);
        Range range = range(100, 200);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2)));
        Topology topology2 = topology(2, shard(range, idList(2, 3, 4), idSet(2, 3)));
        Topology topology3 = topology(3, shard(range, idList(3, 4, 5), idSet(3, 4)));
        try (MockCluster cluster = MockCluster.builder()
                .nodes(5)
                .topology(topology1)
                .build())
        {
            cluster.nodes(1, 2, 3).forEach(node -> assertEpochRejection(node, keys, 1, false));
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), to -> id(4).equals(to), TopologyChangeTest::isExclSyncPoint);

            cluster.nodes(1, 2, 3, 4, 5).forEach(node -> node.topology().reportTopology(topology2));
            cluster.nodes(4).forEach(node -> {
                getUncheckedTimeout(node.topology().await(2, null), 5, TimeUnit.SECONDS);
                MockTopologyService topologyService = (MockTopologyService) node.topology().topologyService();
                getUncheckedTimeout(topologyService.ackFor(2).coordinate, 5, TimeUnit.SECONDS);
                assertEpochRejection(node, keys, 1, false);  // shouldn't have received the sync point preaccept
            });

            cluster.nodes(2, 3).forEach(node -> {
                MockTopologyService topologyService = (MockTopologyService) node.topology().topologyService();
                getUncheckedTimeout(topologyService.ackFor(2).coordinate, 5, TimeUnit.SECONDS);
                assertEpochRejection(node, keys, 1, true);
            });

            Node node4 = cluster.get(4);
            TxnId epoch2txnId = node4.nextTxnIdWithDefaultFlags(keys, Write, Key);
            Assertions.assertEquals(2, epoch2txnId.epoch());

            cluster.nodes(1, 2, 3, 4, 5).forEach(node -> node.topology().reportTopology(topology3));
            cluster.nodes(2, 3).forEach(node -> {
                MockTopologyService topologyService = (MockTopologyService) node.topology().topologyService();
                getUncheckedTimeout(topologyService.ackFor(3).coordinate, 5, TimeUnit.SECONDS);
                assertEpochRejection(node, keys, 2, true);
            });

            // node 4 shouldn't have up to date rejectBefore data
            cluster.nodes(4).forEach(node -> {
                MockTopologyService topologyService = (MockTopologyService) node.topology().topologyService();
                getUncheckedTimeout(topologyService.ackFor(3).coordinate, 5, TimeUnit.SECONDS);
                assertEpochRejection(node, keys, 1, false);  // shouldn't have received the sync point preaccept
                assertEpochRejection(node, keys, 2, false);  // shouldn't have received the sync point preaccept
            });

            // but if it tries to coordinate a txn with a txnid from epoch2 it should be rejected by the other nodes in the cluster
            try
            {
                AsyncChainUtils.getUninterruptibly(node4.coordinate(epoch2txnId, writeTxn(keys)), 5, TimeUnit.SECONDS);
                Assertions.fail("Expected to be invalidated");
            }
            catch (ExecutionException e)
            {
                Throwable cause = e.getCause();
                Assertions.assertTrue(cause instanceof Invalidated || cause instanceof Preempted, "Expected failure to be txn invalidation");
            }
        }
    }

    /**
     * bootstrapping nodes should not be able to coordinate if their bootstrap sync points don't reach a quorum
     */
    @Test
    void lostBarrierTest()
    {
        Keys keys = keys(150);
        Range range = range(100, 200);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2)));
        Topology topology2 = topology(2, shard(range, idList(2, 3, 4), idSet(2, 3)));
        Topology topology3 = topology(3, shard(range, idList(3, 4, 5), idSet(3, 4)));
        try (MockCluster cluster = MockCluster.builder()
                .nodes(5)
                .topology(topology1)
                .build())
        {
            cluster.nodes(1, 2, 3).forEach(node -> assertEpochRejection(node, keys, 1, false));
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), to -> id(3).equals(to), TopologyChangeTest::isExclSyncPoint);
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), to -> id(4).equals(to), TopologyChangeTest::isExclSyncPoint);

            cluster.nodes(1, 2, 3, 4, 5).forEach(node -> node.topology().reportTopology(topology2));
            cluster.nodes(   4).forEach(node -> {
                getUncheckedTimeout(node.topology().await(2, null), 5, TimeUnit.SECONDS);
                MockTopologyService topologyService = (MockTopologyService) node.topology().topologyService();
                try
                {
                    AsyncChainUtils.getUninterruptibly(topologyService.ackFor(2).coordinate, 5, TimeUnit.SECONDS);
                    Assertions.fail("Expected to timeout on node " + node.id());
                }
                catch (ExecutionException e)
                {
                    throw new RuntimeException(e);
                }
                catch (TimeoutException e)
                {
                    // expected
                }
            });
        }
    }
}
