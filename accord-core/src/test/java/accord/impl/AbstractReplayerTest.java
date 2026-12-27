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

import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.Result;
import accord.coordinate.CoordinateTransaction;
import accord.impl.AbstractReplayer.Mode;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockTopologyService;
import accord.local.CommandStore;
import accord.local.ExecutionContext;
import accord.local.Node;
import accord.local.RedundantBefore;
import accord.local.RedundantStatus.SomeStatus;
import accord.local.durability.ShardDurability;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.SaveStatus;
import accord.primitives.Txn;
import accord.primitives.TxnId;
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

public class AbstractReplayerTest
{
    /**
     * The transaction is durable for the range that the store still owns, and also has a key in one that the store has lost before
     */
    @Test
    public void testReplaySkipsTruncatedWrite() throws Throwable
    {
        // small enough for both to be in the same store
        Range owned = range(0, 4), lost = range(4, 8), other = range(8, 100);
        Topology topology1 = topology(1, shard(range(0, 100), idList(1, 2), idSet(1, 2)));
        Topology topology2 = topology(2, shard(owned, idList(1, 2), idSet(1, 2)), shard(lost, idList(2), idSet(2)), shard(other, idList(1, 2), idSet(1, 2)));
        try (MockCluster cluster = MockCluster.builder()
                .nodes(2)
                .time(new MockCluster.Clock(100))
                .topology(topology1)
                .build())
        {
            // Leave the durability bounds under the control of the test after the topology change.
            for (Node node : cluster)
            {
                ((TestAgent) node.agent()).durabilityRetryDelayMillis = 100;
                node.durability().shards().setShardCycleTime(1, TimeUnit.HOURS);
            }
            cluster.nodes(1, 2).forEach(node -> node.topology().reportTopology(topology2));
            for (Node node : cluster.nodes(1, 2))
                getUninterruptibly(((MockTopologyService) node.topology().topologyService()).ackFor(2).coordinate, 30, TimeUnit.SECONDS);

            // A peer's sync point can make the epoch ready while a local request is still retrying.
            for (Node replica : cluster)
            {
                spinUntilSuccess(() -> {
                    ShardDurability.ImmutableView shards = replica.durability().shards().immutableView();
                    while (shards.advance())
                        Assertions.assertNull(shards.active());
                });
            }

            Node node = cluster.get(1);
            Keys keys = keys(1, 6);
            TxnId txnId = node.nextTxnIdWithDefaultFlags(2, cluster.get(2).uniqueNow(), keys, Txn.Kind.Write, Routable.Domain.Key, TxnId.Cardinality.Any);
            Result result = getUninterruptibly(CoordinateTransaction.coordinate(node, txnId, writeTxn(keys)));
            Assertions.assertNotNull(result);

            CommandStore store = node.commandStores().unsafeForKey(IntKey.routing(1));
            spinUntilSuccess(() -> Assertions.assertEquals(SaveStatus.Applied, saveStatus(store, txnId)));

            TxnId bound = new TxnId(2, node.uniqueNow(), 0, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, node.id()).addFlag(SHARD_BOUND);
            upsert(store, owned, bound, GC_BEFORE_AND_LOCALLY_DURABLE);
            upsert(store, lost, bound, LOCALLY_APPLIED_ONLY);
            upsert(store, lost, bound, SHARD_APPLIED_ONLY);
            Assertions.assertEquals(SaveStatus.TruncatedApplyWithOutcome, saveStatus(store, txnId));

            getUninterruptibly(store.chain((Callable<Object>) () -> getUninterruptibly(store.replayer(Mode.PART_NON_DURABLE).replay(txnId))));
            Assertions.assertEquals(SaveStatus.TruncatedApplyWithOutcome, saveStatus(store, txnId));
        }
    }

    private static SaveStatus saveStatus(CommandStore store, TxnId txnId) throws Exception
    {
        return getUninterruptibly(store.chain(ExecutionContext.unsequenced(txnId, "Test"), safeStore -> {
            return safeStore.unsafeGet(txnId).current().saveStatus();
        }));
    }

    private static void upsert(CommandStore store, Range range, TxnId bound, SomeStatus status) throws Exception
    {
        getUninterruptibly(store.chain((ExecutionContext.Empty) () -> "Test", safeStore -> {
            safeStore.upsertRedundantBefore(RedundantBefore.create(Ranges.of(range), bound, status));
            return null;
        }));
    }
}
