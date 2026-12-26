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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package accord.local;

import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.coordinate.CoordinateMaxConflict;
import accord.impl.mock.MockCluster;
import accord.local.ExecutionContext.Empty;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.Timestamp;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.utils.async.AsyncChainUtils;

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;

public class CoordinateMaxConflictTest
{
    private static final Keys KEYS = keys(150);
    private static final Range RANGE = range(100, 200);

    /**
     * Node 7 asks the replicas of the first epoch, which don't know the conflict that those of the second one have
     */
    @Test
    public void maxConflictOfNewerEpoch() throws Exception
    {
        // node 7 needs a command store to ask
        Shard other = shard(range(0, 100), idList(7), idSet(7));
        Topology topology1 = topology(1, other, shard(RANGE, idList(1, 2, 3), idSet(1, 2, 3)));
        Topology topology2 = topology(2, other, shard(RANGE, idList(4, 5, 6), idSet(4, 5, 6)));
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(7)
                                              .topology(topology1)
                                              .setFetchTopology(epoch -> topology2)
                                              .build())
        {
            Timestamp conflict = Timestamp.fromValues(2, Long.MAX_VALUE >> 20, id(4));
            cluster.nodes(1, 2, 3, 4, 5, 6).forEach(node -> node.topology().reportTopology(topology2));
            cluster.nodes(4, 5, 6).forEach(node -> {
                for (CommandStore commandStore : node.commandStores().all())
                    AsyncChainUtils.awaitUninterruptibly(commandStore.chain((Empty) () -> "Test", safeStore -> {
                        commandStore.updateMaxConflicts(commandStore.unsafeGetRangesForEpoch().all(), conflict);
                    }));
            });

            Node node = cluster.get(7);
            Assertions.assertEquals(1, node.epoch());
            Timestamp maxConflict = AsyncChainUtils.getUninterruptibly(CoordinateMaxConflict.maxConflict(node, KEYS), 10, TimeUnit.SECONDS);
            Assertions.assertTrue(maxConflict.compareTo(conflict) >= 0, () -> maxConflict + " < " + conflict);
        }
    }
}
