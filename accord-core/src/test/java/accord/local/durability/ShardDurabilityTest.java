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

import org.junit.jupiter.api.Test;

import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.primitives.Ranges;
import accord.topology.Shard;
import accord.utils.TinyEnumSet;

import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.spinUntilSuccess;
import static accord.Utils.topology;
import static accord.impl.IntKey.range;
import static org.junit.jupiter.api.Assertions.assertEquals;

class ShardDurabilityTest
{
    @Test
    void durabilityAdvancesAfterRangeRemoval()
    {
        Shard dropped = shard(range(0, 100), idList(1)), live = shard(range(100, 200), idList(1));
        Shard dropping = Shard.create(dropped.range, dropped.nodes, idSet(1), new TinyEnumSet<>(Shard.Flag.PENDING_REMOVAL));
        try (MockCluster cluster = MockCluster.builder().nodes(1).topology(topology(1, dropped, live)).build())
        {
            Node node = cluster.get(1);
            node.topology().reportTopology(topology(2, dropping, live));
            node.topology().reportTopology(topology(3, live));

            // The last range to retire in epoch 2 is the one being removed.
            node.topology().onEpochRetired(Ranges.of(live.range), 2);
            node.topology().onEpochRetired(Ranges.of(dropped.range), 2);
            assertEquals(3, node.topology().minEpoch());

            node.durability().shards().setShardCycleTime(200, TimeUnit.MILLISECONDS);
            spinUntilSuccess(() -> assertEquals(3, node.durableBefore().minEntry(Ranges.of(live.range)).universal.epoch()));
        }
    }

    @Test
    void retiresRestOfRangeAfterPartOfIt()
    {
        Shard live = shard(range(0, 100), idList(1)), dropped = shard(range(100, 200), idList(1));
        Shard dropping = Shard.create(dropped.range, dropped.nodes, idSet(1), new TinyEnumSet<>(Shard.Flag.PENDING_REMOVAL));
        try (MockCluster cluster = MockCluster.builder().nodes(1).topology(topology(1, live, dropped)).build())
        {
            Node node = cluster.get(1);
            node.topology().reportTopology(topology(2, live, dropping));
            node.topology().onEpochRetired(Ranges.of(range(100, 150)), 2);

            node.durability().shards().setShardCycleTime(200, TimeUnit.MILLISECONDS);
            spinUntilSuccess(() -> assertEquals(Ranges.of(dropped.range), node.topology().active().getKnown(2).retired()));
        }
    }
}
