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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.local.durability.DurabilityService.SyncLocal;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.TxnId;
import accord.primitives.Unseekable;
import accord.utils.async.AsyncResult;

import static accord.NetworkFilter.anyId;
import static accord.NetworkFilter.isId;
import static accord.Utils.idList;
import static accord.impl.IntKey.range;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.topology.TopologyUtils.topology;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ShardDurabilityTest
{
    private static final IntKey.Splitter SPLITTER = new IntKey.Splitter();
    private static final Ranges ALL = Ranges.of(range(0, 800));

    @Test
    void requestNeedsOneSyncPointForAShard() throws Exception
    {
        try (MockCluster cluster = startCluster())
        {
            Set<TxnId> syncPoints = ConcurrentHashMap.newKeySet();
            cluster.networkFilter.addFilter(isId(idList(1)), anyId(), message -> {
                if (isForRequest(message))
                    syncPoints.add(((PreAccept) message).txnId);
                return false;
            });

            getUninterruptibly(sync(cluster.get(1), ALL, SyncLocal.Self, SyncRemote.NoRemote), 30, TimeUnit.SECONDS);
            assertEquals(1, syncPoints.size());
        }
    }

    @Test
    void requestSkipsWhatAnotherNodeHasCovered() throws Exception
    {
        Ranges covered = Ranges.of(range(0, 400));
        try (MockCluster cluster = startCluster())
        {
            CountDownLatch asked = new CountDownLatch(1);
            CountDownLatch coveredByOther = new CountDownLatch(1);
            Set<TxnId> repeated = ConcurrentHashMap.newKeySet();
            cluster.networkFilter.addFilter(isId(idList(1)), isId(idList(2, 3)), message -> {
                if (!isForRequest(message))
                    return false;
                asked.countDown();
                if (coveredByOther.getCount() > 0)
                    return true;
                if (((PreAccept) message).scope.intersects(covered))
                    repeated.add(((PreAccept) message).txnId);
                return false;
            });

            ((TestAgent) cluster.get(1).agent()).retrySyncPointDelaySeconds = 1;
            AsyncResult<?> request = sync(cluster.get(1), ALL, SyncLocal.Self, SyncRemote.NoRemote);
            assertTrue(asked.await(10, TimeUnit.SECONDS));
            getUninterruptibly(sync(cluster.get(2), covered, SyncLocal.NoLocal, SyncRemote.All), 30, TimeUnit.SECONDS);
            assertFalse(request.isDone());
            coveredByOther.countDown();

            getUninterruptibly(request, 30, TimeUnit.SECONDS);
            assertTrue(repeated.isEmpty());
        }
    }

    private static MockCluster startCluster()
    {
        MockCluster cluster = MockCluster.builder().nodes(3).topology(topology(1, idList(1, 2, 3), ALL, 3)).build();
        // only the first eighth of the shard in the background
        for (Node node : cluster.nodes(1, 2, 3))
            node.durability().shards().setShardCycleTime(1, TimeUnit.DAYS);
        return cluster;
    }

    private static boolean isForRequest(Message message)
    {
        if (!(message instanceof PreAccept))
            return false;

        long size = 0;
        for (Unseekable range : ((PreAccept) message).scope)
            size += SPLITTER.sizeOf((Range) range);
        return size > 100;
    }

    private static AsyncResult<?> sync(Node node, Ranges ranges, SyncLocal local, SyncRemote remote)
    {
        return node.durability().sync("test", ExclusiveSyncPoint, ranges, local, remote, UnknownReadable, 30, TimeUnit.SECONDS);
    }
}
