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

package accord.impl;

import com.google.common.base.Predicates;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.coordinate.CoordinateTransaction;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockTopologyService;
import accord.local.CommandStore;
import accord.local.ExecutionContext;
import accord.local.Node;
import accord.local.RedundantBefore;
import accord.local.RedundantStatus.SomeStatus;
import accord.messages.BeginRecovery;
import accord.messages.SetShardDurable;
import accord.primitives.Ballot;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.SaveStatus;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.primitives.TxnId.Cardinality;
import accord.topology.SelectShards;
import accord.topology.Topologies;
import accord.topology.Topology;

import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.spinUntilSuccess;
import static accord.Utils.topology;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.local.RedundantStatus.SomeStatus.GC_BEFORE_AND_LOCALLY_DURABLE;
import static accord.local.RedundantStatus.SomeStatus.LOCALLY_APPLIED_ONLY;
import static accord.local.RedundantStatus.SomeStatus.SHARD_APPLIED_ONLY;
import static accord.primitives.Timestamp.Flag.SHARD_BOUND;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;

public class ExpungedCommandTest
{
    /**
     * Node 2 has expunged the transaction, as it has lost its range, and restarts. Then it loses the other ranges of the store as well
     */
    @Test
    void staysErasedOnceAllRangesAreLost() throws Throwable
    {
        // small enough to be in the same store
        Range lostFirst = range(4, 8), lostLast = range(0, 4), other = range(8, 100);
        Topology topology1 = topology(1, shard(range(0, 100), idList(1, 2, 3), idSet(1, 2, 3)));
        Topology topology2 = topology(2, shard(lostLast, idList(1, 2, 3), idSet(1, 2, 3)), shard(lostFirst, idList(1, 3), idSet(1, 3)), shard(other, idList(1, 2, 3), idSet(1, 2, 3)));
        Topology topology3 = topology(3, shard(range(0, 100), idList(1, 3), idSet(1, 3)));
        try (MockCluster cluster = MockCluster.builder()
                .nodes(3)
                .topology(topology1)
                .build())
        {
            // only the bounds below count
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), Predicates.alwaysTrue(), message -> message instanceof SetShardDurable);
            Node node1 = cluster.get(1), node2 = cluster.get(2);
            Keys keys = keys(6);
            TxnId txnId = node1.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Routable.Domain.Key, Cardinality.SingleKey);
            Txn txn = writeTxn(keys);
            FullRoute<?> route = node1.computeRoute(txnId, keys);
            Topologies topologies = node1.topology().active().forEpoch(route, 1, SelectShards.ALL);
            getUninterruptibly(CoordinateTransaction.coordinate(node1, txnId, txn));
            CommandStore store = node2.commandStores().unsafeForKey(IntKey.routing(6));
            Ranges ranges = store.unsafeGetRangesForEpoch().all();
            spinUntilSuccess(() -> Assertions.assertEquals(SaveStatus.Applied, saveStatus(store, txnId)));

            report(cluster, topology2);
            TxnId bound2 = syncId(node2, 2);
            upsert(store, ranges.without(Ranges.of(lostFirst)), bound2, GC_BEFORE_AND_LOCALLY_DURABLE);
            upsert(store, Ranges.of(lostFirst), bound2, LOCALLY_APPLIED_ONLY);
            upsert(store, Ranges.of(lostFirst), bound2, SHARD_APPLIED_ONLY);
            Assertions.assertEquals(SaveStatus.Erased, saveStatus(store, txnId));
            getUninterruptibly(store.chain((ExecutionContext.Empty) () -> "Test", safeStore -> {
                return ((InMemoryCommandStore) store).commands.remove(txnId);
            }));

            report(cluster, topology3);
            TxnId bound3 = syncId(node2, 3);
            upsert(store, ranges, bound3, LOCALLY_APPLIED_ONLY);
            upsert(store, ranges, bound3, SHARD_APPLIED_ONLY);

            node1.send(node2.id(), new BeginRecovery(node2.id(), topologies, txnId, null, 0, txn, route, node1.uniqueTimestamp(Ballot::fromValues)), null);
            spinUntilSuccess(() -> Assertions.assertTrue(hasCommand(store, txnId)));
            Assertions.assertEquals(SaveStatus.Erased, saveStatus(store, txnId));
        }
    }

    private static void report(MockCluster cluster, Topology topology) throws Exception
    {
        cluster.nodes(1, 2, 3).forEach(node -> node.topology().reportTopology(topology));
        for (Node node : cluster.nodes(1, 2, 3))
            getUninterruptibly(((MockTopologyService) node.topology().topologyService()).ackFor(topology.epoch()).coordinate);
    }

    private static TxnId syncId(Node node, long epoch)
    {
        return new TxnId(epoch, node.now(), 0, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, node.id()).addFlag(SHARD_BOUND);
    }

    private static boolean hasCommand(CommandStore store, TxnId txnId) throws Exception
    {
        return getUninterruptibly(store.<Boolean>chain((ExecutionContext.Empty) () -> "Test", safeStore -> {
            return ((InMemoryCommandStore) store).hasCommand(txnId);
        }));
    }

    private static SaveStatus saveStatus(CommandStore store, TxnId txnId) throws Exception
    {
        return getUninterruptibly(store.chain(ExecutionContext.unsequenced(txnId, "Test"), safeStore -> {
            return safeStore.unsafeGet(txnId).current().saveStatus();
        }));
    }

    private static void upsert(CommandStore store, Ranges ranges, TxnId bound, SomeStatus status) throws Exception
    {
        getUninterruptibly(store.chain((ExecutionContext.Empty) () -> "Test", safeStore -> {
            safeStore.upsertRedundantBefore(RedundantBefore.create(ranges, bound, status));
            return null;
        }));
    }
}
