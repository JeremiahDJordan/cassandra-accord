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

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import accord.api.Journal;
import accord.api.MessageSink;
import accord.impl.IntKey;
import accord.impl.mock.MockCluster;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.topology.Topology;
import accord.utils.ThreadPoolScheduler;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class LostAgainRangesTest
{
    private static final Range RANGE = IntKey.range(0, 100);
    private static final Keys KEYS = IntKey.keys(50);

    private Node node;

    // node 1 owns the range in the epochs 1 and 3, and has a command store for each
    @BeforeEach
    public void before()
    {
        node = createNode(id(1), owners(1, 1, 2), Mockito.mock(MessageSink.class), new MockCluster.Clock(100));
        node.commandStores().updateTopology(node, owners(2, 2, 3));
        node.commandStores().updateTopology(node, owners(3, 1, 2));
        node.commandStores().updateTopology(node, owners(4, 2, 3));
    }

    @AfterEach
    public void after()
    {
        ((ThreadPoolScheduler) node.scheduler()).stop();
        node.shutdown();
    }

    @Test
    public void requestsForTheLastOwnership() throws Exception
    {
        assertEquals(1, forEach(3, 4));
    }

    @Test
    public void requestsForBothOwnerships()
    {
        assertRefused(1, 4);
    }

    @Test
    public void requestsForAThirdOwnership() throws Exception
    {
        node.commandStores().updateTopology(node, owners(5, 1, 2));
        assertRefused(3, 5);
        assertEquals(1, forEach(3, 4));
        assertEquals(1, forEach(5, 5));
    }

    @Test
    public void requestsAfterRestart() throws Exception
    {
        Journal.TopologyUpdate update = node.commandStores().current().asTopologyUpdate();
        after();
        node = createNode(id(1), Topology.EMPTY, Mockito.mock(MessageSink.class), new MockCluster.Clock(100));
        node.commandStores().initializeTopologyUnsafe(update);

        requestsForTheLastOwnership();
        requestsForBothOwnerships();
    }

    private void assertRefused(long minEpoch, long maxEpoch)
    {
        assertEquals(OverlappingCommandStoresException.class, assertThrows(ExecutionException.class, () -> forEach(minEpoch, maxEpoch)).getCause().getClass());
    }

    private int forEach(long minEpoch, long maxEpoch) throws Exception
    {
        AtomicInteger count = new AtomicInteger();
        getUninterruptibly(node.commandStores().forEach("Test", KEYS.toParticipants(), minEpoch, maxEpoch, safeStore -> count.incrementAndGet()), 10, TimeUnit.SECONDS);
        return count.get();
    }

    private static Topology owners(long epoch, int... ids)
    {
        return topology(epoch, shard(RANGE, idList(ids)));
    }
}
