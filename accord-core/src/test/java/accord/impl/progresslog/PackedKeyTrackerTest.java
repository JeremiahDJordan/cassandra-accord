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

package accord.impl.progresslog;

import org.junit.jupiter.api.Test;

import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.primitives.Keys;
import accord.primitives.Routable;
import accord.primitives.Route;
import accord.primitives.Txn;
import accord.topology.ActiveEpoch;
import accord.topology.Topology;

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class PackedKeyTrackerTest
{
    @Test
    void reportCoversAllKeysOfItsRound() throws Throwable
    {
        Keys keys = keys(1000, 2000, 3000, 4000, 5000);
        try (MockCluster cluster = MockCluster.builder().nodes(3).build())
        {
            Node node = cluster.get(1);
            Route<?> route = node.computeRoute(node.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Routable.Domain.Key), keys);
            ActiveEpoch epoch = node.topology().active().get(1);
            assertEquals(0b11, PackedKeyTracker.roundCallbackBitSet(epoch, id(2), route, 0, 0, 2));
            assertEquals(0b11, PackedKeyTracker.roundCallbackBitSet(epoch, id(2), route, 1, 1, 2));
            assertEquals(0b1, PackedKeyTracker.roundCallbackBitSet(epoch, id(2), route, 2, 2, 2));
            assertEquals(0, PackedKeyTracker.roundCallbackBitSet(epoch, id(2), route, 0, 1, 2));
        }
    }

    @Test
    void marksOnlyTheKeysOfItsRound() throws Throwable
    {
        Keys keys = keys(1000, 2000, 3000, 4000, 5000);
        try (MockCluster cluster = MockCluster.builder().nodes(3).build())
        {
            Node node = cluster.get(1);
            Route<?> route = node.computeRoute(node.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Routable.Domain.Key), keys);
            assertEquals(0b11, PackedKeyTracker.initialiseBitSet(0, route, route, 0, 2, 0));
            assertEquals(0b11, PackedKeyTracker.initialiseBitSet(0, route, route, 1, 2, 0));
            assertEquals(0b1, PackedKeyTracker.initialiseBitSet(0, route, route, 2, 2, 0));
        }
    }

    @Test
    void reportOnlyCountsForTheKeysOfTheReplica() throws Throwable
    {
        Keys keys = keys(1000, 4000);
        Topology topology = topology(1, shard(range(0, 3000), idList(1, 2, 3), idSet(1, 2, 3)),
                                        shard(range(3000, 6000), idList(1, 4, 5), idSet(1, 4, 5)));
        try (MockCluster cluster = MockCluster.builder().nodes(5).topology(topology).build())
        {
            Node node = cluster.get(1);
            Route<?> route = node.computeRoute(node.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Routable.Domain.Key), keys);
            ActiveEpoch epoch = node.topology().active().get(1);
            assertEquals(0b01, PackedKeyTracker.roundCallbackBitSet(epoch, id(2), route, 0, 0, 2));
            assertEquals(0b10, PackedKeyTracker.roundCallbackBitSet(epoch, id(4), route, 0, 0, 2));
        }
    }
}
