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
import org.mockito.Mockito;

import accord.api.Journal;
import accord.api.MessageSink;
import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.basic.InMemoryJournal;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockTopologyService;
import accord.local.CommandStores.ShardHolder;
import accord.primitives.Range;
import accord.topology.Topology;
import accord.utils.DefaultRandom;
import accord.utils.ThreadPoolScheduler;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CommandStoreIdsTest
{
    private static final Range KEPT = IntKey.range(0, 100);
    private static final Range LOST = IntKey.range(100, 200);

    private final Journal journal = new InMemoryJournal(id(1), new DefaultRandom());

    @Test
    public void allStoresDeletedBeforeRestart()
    {
        Topology owned = topology(1, shard(LOST, idList(1, 2)));
        Topology lost = topology(2, shard(LOST, idList(2, 3)));
        assertNewIdsAfterRestart(owned, lost, 0, topology(3, shard(LOST, idList(1, 2))));
    }

    @Test
    public void newestStoresDeletedBeforeRestart()
    {
        Topology owned = topology(1, shard(KEPT, idList(1, 2)), shard(LOST, idList(1, 2)));
        Topology lost = topology(2, shard(KEPT, idList(1, 2)), shard(LOST, idList(2, 3)));
        assertNewIdsAfterRestart(owned, lost, 4, topology(3, shard(KEPT, idList(1, 2)), shard(LOST, idList(1, 2))));
    }

    @Test
    public void resetTopologyWithDeletedStoreIds()
    {
        Topology owned = topology(1, shard(KEPT, idList(1, 2)), shard(LOST, idList(1, 2)));
        Topology lost = topology(2, shard(KEPT, idList(1, 2)), shard(LOST, idList(2, 3)));
        Topology regained = topology(3, shard(KEPT, idList(1, 2)), shard(LOST, idList(1, 2)));
        Node node = start(owned);
        try
        {
            node.commandStores().updateTopology(node, lost);
            node.commandStores().removeCommandStoresBefore(2);
            assertEquals(4, node.commandStores().count());
            node.commandStores().updateTopology(node, regained);
            int[] ids = node.commandStores().ids();
            assertTrue(ids.length > 4);
            assertTrue(ids[ids.length - 1] >= ids.length);

            Journal.TopologyUpdate update = node.commandStores().current().asTopologyUpdate();
            node.commandStores().resetTopology(update);
            assertArrayEquals(ids, node.commandStores().ids());
            for (int id : ids)
                assertNotNull(node.commandStores().forId(id));
        }
        finally
        {
            stop(node);
        }
    }

    @Test
    public void storesDeletedDuringShutdownAreGoneAfterRestart()
    {
        Node node = start(topology(1, shard(KEPT, idList(1, 2)), shard(LOST, idList(1, 2))));
        node.commandStores().updateTopology(node, topology(2, shard(KEPT, idList(1, 2)), shard(LOST, idList(2, 3))));
        node.commandStores().updateTopology(node, topology(3, shard(KEPT, idList(2, 3)), shard(LOST, idList(2, 3))));
        int[] ids = node.commandStores().ids();
        stop(node);
        // the epochs can be reported in any order
        node.commandStores().removeCommandStoresBefore(3);
        node.commandStores().removeCommandStoresBefore(2);
        assertArrayEquals(ids, node.commandStores().ids());

        List<? extends Journal.TopologyUpdate> saved = journal.loadTopologies();
        assertTrue(saved.get(saved.size() - 1).commandStores.isEmpty());
    }

    private void assertNewIdsAfterRestart(Topology owned, Topology lost, int remaining, Topology regained)
    {
        Node node = start(owned);
        node.commandStores().updateTopology(node, lost);
        saveRanges(node);
        int[] ids = node.commandStores().ids();
        int highestId = ids[ids.length - 1];
        node.commandStores().removeCommandStoresBefore(2);
        assertEquals(remaining, node.commandStores().count());
        Journal.TopologyUpdate update = node.commandStores().current().asTopologyUpdate();
        stop(node);

        node = start(Topology.EMPTY);
        node.commandStores().initializeTopologyUnsafe(update);
        node.commandStores().updateTopology(node, regained);
        ids = node.commandStores().ids();
        assertTrue(ids.length > remaining);
        for (int i = remaining; i < ids.length; ++i)
            assertTrue(ids[i] > highestId, ids[i] + " is not above " + highestId);
        stop(node);
    }

    private Node start(Topology topology)
    {
        MockCluster.Clock clock = new MockCluster.Clock(100);
        return createNode(id(1), new MockTopologyService(ignore -> null, topology), Mockito.mock(MessageSink.class), clock, new TestAgent(clock), null, journal);
    }

    private static void stop(Node node)
    {
        ((ThreadPoolScheduler) node.scheduler()).stop();
        node.shutdown();
    }

    // the in-memory stores don't save their ranges
    private void saveRanges(Node node)
    {
        for (ShardHolder shard : node.commandStores().current())
        {
            Journal.FieldUpdates updates = new Journal.FieldUpdates();
            updates.newRangesForEpoch = shard.ranges;
            journal.saveStoreState(shard.store.id(), updates, null);
        }
    }
}
