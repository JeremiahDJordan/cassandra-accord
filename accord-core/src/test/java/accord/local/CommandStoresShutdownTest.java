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

package accord.local;

import java.util.List;

import org.junit.jupiter.api.Test;

import accord.api.Journal;
import accord.impl.mock.MockCluster;
import accord.utils.ThreadPoolScheduler;

import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.impl.IntKey.range;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CommandStoresShutdownTest
{
    @Test
    void storesDeletedDuringShutdownAreGoneAfterRestart() throws Exception
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(topology(1, shard(range(0, 100), idList(1, 2)), shard(range(100, 200), idList(1, 2)))).build())
        {
            Node node = cluster.get(1);
            CommandStores stores = node.commandStores();
            stores.updateTopology(node, topology(2, shard(range(0, 100), idList(2, 3)), shard(range(100, 200), idList(1, 2))));
            stores.updateTopology(node, topology(3, shard(range(0, 100), idList(2, 3)), shard(range(100, 200), idList(2, 3))));
            int count = stores.count();
            ((ThreadPoolScheduler) node.scheduler()).stop();
            node.shutdown();
            // the epochs can be reported in any order
            stores.removeCommandStoresBefore(3);
            stores.removeCommandStoresBefore(2);
            assertEquals(count, stores.count());

            List<? extends Journal.TopologyUpdate> saved = stores.journal.loadTopologies();
            assertTrue(saved.get(saved.size() - 1).commandStores.isEmpty());
        }
    }
}
