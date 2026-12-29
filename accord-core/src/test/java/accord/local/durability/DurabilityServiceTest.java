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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.messages.ApplyThenWaitUntilApplied;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.utils.async.AsyncResult;

import static accord.NetworkFilter.anyId;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.spinUntilSuccess;
import static accord.Utils.topology;
import static accord.local.durability.DurabilityService.SyncLocal.NoLocal;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static accord.local.durability.DurabilityService.SyncRemote.All;
import static accord.primitives.Routable.Domain.Range;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DurabilityServiceTest
{
    @Test
    void syncPointOfAnotherNodeSatisfiesRequest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).replication(3).build())
        {
            // it doesn't get an answer to its own sync points
            Node node = cluster.get(1);
            cluster.networkFilter.isolate(node.id());
            Ranges ranges = node.topology().current().ranges();
            TxnId required = node.nextTxnIdWithDefaultFlags(ranges, ExclusiveSyncPoint, Range);
            TxnId later = node.nextTxnIdWithDefaultFlags(ranges, ExclusiveSyncPoint, Range);
            AsyncResult<DurabilityResults> request = node.durability().sync("Test", ExclusiveSyncPoint, required, ranges, NoLocal, All, UnknownReadable, 1, TimeUnit.HOURS);

            getUninterruptibly(node.markDurable(ranges, later, TxnId.NONE), 10, TimeUnit.SECONDS);
            assertFalse(request.isDone());

            getUninterruptibly(node.markDurable(ranges, later, later), 10, TimeUnit.SECONDS);
            assertTrue(getUninterruptibly(request, 10, TimeUnit.SECONDS).ranges().containsAll(ranges));
        }
    }

    /**
     * Node 4 gains the range in epoch 2 and loses it in epoch 3 before it has bootstrapped
     */
    @Test
    void requestSucceedsAfterReplicaHasLostRange() throws Throwable
    {
        Range range = IntKey.range(0, 100);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        Topology topology2 = topology(2, shard(range, idList(1, 2, 3, 4), idSet(1, 2, 3, 4)));
        Topology topology3 = topology(3, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        try (MockCluster cluster = MockCluster.builder().nodes(4).topology(topology1).setFetchTopology(epoch -> epoch == 2 ? topology2 : topology3).build())
        {
            for (Node node : cluster)
            {
                ((TestAgent) node.agent()).durabilityRetryDelayMillis = 100;
                node.durability().shards().setShardCycleTime(1, TimeUnit.HOURS);
            }

            // only those of the request succeed, so node 4 can't bootstrap, and no other sync point completes the request
            AtomicInteger sentTo4 = new AtomicInteger();
            cluster.networkFilter.addFilter(anyId(), anyId(), message -> message instanceof ApplyThenWaitUntilApplied && !isRequested(((ApplyThenWaitUntilApplied) message).txnId));
            cluster.networkFilter.addFilter(anyId(), id(4)::equals, message -> {
                if (message instanceof ApplyThenWaitUntilApplied && isRequested(((ApplyThenWaitUntilApplied) message).txnId) && ((ApplyThenWaitUntilApplied) message).scope.toRanges().containsAll(Ranges.of(range)))
                    sentTo4.incrementAndGet();
                return false;
            });
            for (Node node : cluster)
                node.topology().reportTopology(topology2);

            Node node = cluster.get(2);
            Ranges ranges = Ranges.of(range);
            AsyncResult<DurabilityResults> request = node.durability().sync("Test", ExclusiveSyncPoint, TxnId.minForEpoch(2), ranges, NoLocal, All, UnknownReadable, 1, TimeUnit.HOURS);
            // repeated, so it has answered before
            spinUntilSuccess(() -> assertTrue(sentTo4.get() > 1));
            assertFalse(request.isDone());

            for (Node n : cluster)
                n.topology().reportTopology(topology3);
            assertTrue(getUninterruptibly(request, 30, TimeUnit.SECONDS).ranges().containsAll(ranges));
        }
    }

    private static boolean isRequested(TxnId txnId)
    {
        return txnId.node.equals(id(2)) && txnId.is(ExclusiveSyncPoint);
    }
}
