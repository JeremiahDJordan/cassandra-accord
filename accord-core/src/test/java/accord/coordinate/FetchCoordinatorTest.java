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

package accord.coordinate;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import accord.api.DataStore.FetchRanges;
import accord.api.MessageSink;
import accord.coordinate.tracking.AbstractTracker;
import accord.impl.IntKey;
import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.TopologyException;
import accord.utils.SortedArrays.SortedArrayList;
import accord.utils.ThreadPoolScheduler;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topology;

public class FetchCoordinatorTest
{
    private static final Range FIRST = IntKey.range(0, 100);
    private static final Range SECOND = IntKey.range(100, 200);

    private Node node;
    private FetchRanges fetchRanges;

    @BeforeEach
    public void before()
    {
        node = createNode(id(1), topology(1, shard(FIRST, idList(1, 2, 4)), shard(SECOND, idList(1, 3))), Mockito.mock(MessageSink.class), new MockCluster.Clock(100));
        fetchRanges = Mockito.mock(FetchRanges.class);
    }

    @AfterEach
    public void after()
    {
        ((ThreadPoolScheduler) node.scheduler()).stop();
        node.shutdown();
    }

    @Test
    public void finishesIfAnotherRangeHasNoReplica() throws TopologyException
    {
        TestCoordinator coordinator = new TestCoordinator(node, fetchRanges, idList(2));
        coordinator.start();
        Assertions.assertEquals(List.of(id(2)), coordinator.contacted);
        Mockito.verify(fetchRanges).fail(Mockito.eq(Ranges.of(SECOND)), Mockito.any());
        Assertions.assertEquals(0, coordinator.done);

        coordinator.success(id(2), Ranges.of(FIRST));
        Assertions.assertEquals(1, coordinator.done);
        Assertions.assertEquals(Ranges.of(FIRST), coordinator.fetched);
        Assertions.assertNotNull(coordinator.failure);
    }

    @Test
    public void finishesIfAnotherRangeIsAborted() throws TopologyException
    {
        TestCoordinator coordinator = new TestCoordinator(node, fetchRanges, idList(2, 3));
        coordinator.start();
        Assertions.assertEquals(List.of(id(2), id(3)), coordinator.contacted);

        coordinator.abort(Ranges.of(SECOND));
        coordinator.unavailable(id(3), Ranges.of(SECOND));
        Assertions.assertEquals(0, coordinator.done);

        coordinator.success(id(2), Ranges.of(FIRST));
        Assertions.assertEquals(1, coordinator.done);
        Assertions.assertEquals(Ranges.of(FIRST), coordinator.fetched);
        Assertions.assertNull(coordinator.failure);
    }

    @Test
    public void finishesWhileAnAbortedRangeIsInFlight() throws TopologyException
    {
        TestCoordinator coordinator = new TestCoordinator(node, fetchRanges, idList(2, 3));
        coordinator.start();
        coordinator.abort(Ranges.of(SECOND));
        coordinator.success(id(2), Ranges.of(FIRST));
        Assertions.assertEquals(1, coordinator.done);
        Assertions.assertNull(coordinator.failure);

        coordinator = new TestCoordinator(node, fetchRanges, idList(2, 3));
        coordinator.start();
        coordinator.success(id(2), Ranges.of(FIRST));
        Assertions.assertEquals(0, coordinator.done);
        coordinator.abort(Ranges.of(SECOND));
        Assertions.assertEquals(1, coordinator.done);
        Assertions.assertNull(coordinator.failure);
    }

    @Test
    public void succeedsIfFailedRangesAreFetchedOrAborted() throws TopologyException
    {
        TestCoordinator coordinator = new TestCoordinator(node, fetchRanges, idList(2, 3, 4));
        coordinator.start();
        coordinator.fail(id(2), Ranges.of(FIRST), new RuntimeException());
        Assertions.assertEquals(List.of(id(2), id(3), id(4)), coordinator.contacted);
        coordinator.abort(Ranges.of(SECOND));
        coordinator.fail(id(3), Ranges.of(SECOND), new RuntimeException());
        Assertions.assertEquals(0, coordinator.done);

        coordinator.success(id(4), Ranges.of(FIRST));
        Assertions.assertEquals(1, coordinator.done);
        Assertions.assertEquals(Ranges.of(FIRST), coordinator.fetched);
        Assertions.assertNull(coordinator.failure);
    }

    @Test
    public void finishesIfTheOthersAreExhaustedOrAborted() throws TopologyException
    {
        for (boolean abortFirst : new boolean[]{ true, false })
        {
            TestCoordinator coordinator = new TestCoordinator(node, fetchRanges, idList(2, 3));
            coordinator.start();
            if (abortFirst) coordinator.abort(Ranges.of(SECOND));
            coordinator.fail(id(2), Ranges.of(FIRST), new RuntimeException());
            if (!abortFirst) coordinator.abort(Ranges.of(SECOND));
            Assertions.assertEquals(1, coordinator.done);
            Assertions.assertNotNull(coordinator.failure);

            coordinator.success(id(3), Ranges.of(SECOND));
            Assertions.assertEquals(1, coordinator.done);
        }
    }

    @Test
    public void finishesOnceIfItCannotStart() throws TopologyException
    {
        TestCoordinator coordinator = new TestCoordinator(node, fetchRanges, idList(2, 3))
        {
            @Override
            protected void contact(Node.Id to, Ranges ranges)
            {
                if (to.equals(id(3)))
                    throw new IllegalStateException();
                super.contact(to, ranges);
            }
        };
        IllegalStateException failure = Assertions.assertThrows(IllegalStateException.class, coordinator::start);
        coordinator.finishOnFailure(failure);
        Assertions.assertEquals(1, coordinator.done);
        Assertions.assertEquals(failure, coordinator.failure);

        // the request that was sent times out
        coordinator.fail(id(2), new RuntimeException());
        Assertions.assertEquals(1, coordinator.done);
    }

    private static class TestCoordinator extends FetchCoordinator
    {
        final List<Node.Id> contacted = new ArrayList<>();
        int done;
        Ranges fetched;
        Throwable failure;

        TestCoordinator(Node node, FetchRanges fetchRanges, SortedArrayList<Node.Id> readable) throws TopologyException
        {
            super(node, node.someExclusiveExecutor(), Ranges.of(FIRST, SECOND), new TxnId(1, 1, 0, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, id(1)), readable, fetchRanges);
        }

        @Override
        protected void contact(Node.Id to, Ranges ranges)
        {
            contacted.add(to);
        }

        @Override
        protected void onDone(Ranges success, Throwable failure)
        {
            ++done;
            fetched = success;
            this.failure = failure;
        }

        @Override
        public AbstractTracker<?> tracker()
        {
            return null;
        }
    }
}
