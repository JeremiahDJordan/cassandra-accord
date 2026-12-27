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

package accord.coordinate.tracking;

import accord.api.TopologySorter;
import accord.api.TopologySorter.NodeStatus;
import accord.local.Node.Id;
import accord.primitives.Ranges;
import accord.topology.Shard;
import accord.topology.ShardSelection;
import accord.topology.Topologies;
import accord.topology.Topology;
import accord.topology.TopologyUtils;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static accord.Utils.*;

public class ReadTrackerTest
{
    private static final Id[] ids = ids(5).toArray(Id[]::new);
    private static final Ranges ranges = TopologyUtils.initialRanges(5, 500);
    private static final Topology topology = TopologyUtils.initialTopology(ids, ranges, 3);
        /*
        (000, 100](100, 200](200, 300](300, 400](400, 500]
        [1, 2, 3] [2, 3, 4] [3, 4, 5] [4, 5, 1] [5, 1, 2]
         */

    static class AutoReadTracker extends ReadTracker
    {
        public AutoReadTracker(Topologies topologies)
        {
            super(topologies);
        }

        @Override
        public RequestStatus trySendMore()
        {
            return super.trySendMore((s, i) -> s.add(i.id), inflight);
        }
    }

    static class TestReadTracker extends ReadTracker
    {
        public TestReadTracker(Topologies topologies)
        {
            super(topologies);
            Assertions.assertTrue(initialise(null));
        }

        @Override
        public RequestStatus trySendMore()
        {
            return RequestStatus.NoChange;
        }
    }

    private static void assertResponseState(ReadTracker responses,
                                            boolean complete,
                                            boolean failed)
    {
        Assertions.assertEquals(complete, responses.hasData());
        Assertions.assertEquals(failed, responses.hasFailed());
    }

    @Test
    void singleShard()
    {
        Topology subTopology = topology(topology.get(0));
        ReadTracker tracker = new ReadTracker(topologies(subTopology))
        {
            @Override
            protected RequestStatus trySendMore()
            {
                return RequestStatus.NoChange;
            }
        };

        tracker.recordInFlightRead(ids[0]);
        assertResponseState(tracker, false, false);

        tracker.recordReadSuccess(ids[0]);
        assertResponseState(tracker, true, false);
    }

    @Test
    void singleShardRetry()
    {
        Topology subTopology = topology(topology.get(0));
        ReadTracker tracker = new AutoReadTracker(topologies(subTopology));

        tracker.recordInFlightRead(ids[0]);
        assertResponseState(tracker, false, false);

        tracker.recordFailure(ids[0]);
        assertResponseState(tracker, false, false);

        tracker.recordInFlightRead(ids[1]);
        assertResponseState(tracker, false, false);

        tracker.recordReadSuccess(ids[1]);
        assertResponseState(tracker, true, false);
    }

    @Test
    void singleShardFailure()
    {
        Topology subTopology = topology(topology.get(0));
        ReadTracker tracker = new TestReadTracker(topologies(subTopology));

        tracker.recordInFlightRead(ids[0]);
        tracker.recordFailure(ids[0]);
        assertResponseState(tracker, false, false);

        tracker.recordInFlightRead(ids[1]);
        tracker.recordFailure(ids[1]);
        assertResponseState(tracker, false, false);

        tracker.recordInFlightRead(ids[2]);
        tracker.recordFailure(ids[2]);
        assertResponseState(tracker, false, true);
    }

    @Test
    void multiShardSuccess()
    {
        Topology subTopology = new Topology(1, topology.get(0), topology.get(1), topology.get(2));
        ReadTracker responses = new AutoReadTracker(topologies(subTopology));
        /*
        (000, 100](100, 200](200, 300]
        [1, 2, 3] [2, 3, 4] [3, 4, 5]
         */

        responses.recordInFlightRead(ids[2]);
        responses.recordReadSuccess(ids[2]);
        assertResponseState(responses, true, false);
    }

    @Test
    void multiShardRetryAndReadSet()
    {
        Topology subTopology = new Topology(1, topology.get(0), topology.get(1), topology.get(2));
        ReadTracker responses = new TestReadTracker(topologies(subTopology));
        /*
        (000, 100](100, 200](200, 300]
        [1, 2, 3] [2, 3, 4] [3, 4, 5]
         */

        assertContacts(Sets.newHashSet(ids[2]), responses);

        assertResponseState(responses, false, false);

        responses.recordFailure(ids[2]);
        assertResponseState(responses, false, false);

        assertContacts(Sets.newHashSet(ids[1], ids[3]), responses);
        assertResponseState(responses, false, false);

        responses.recordFailure(ids[1]);
        assertContacts(Sets.newHashSet(ids[0]), responses);

        responses.recordReadSuccess(ids[3]);
        assertResponseState(responses, false, false);
        try
        {
            responses.trySendMore((i,j)->{}, null);
            Assertions.fail();
        }
        catch (IllegalStateException t)
        {
        }

        responses.recordReadSuccess(ids[0]);
        assertResponseState(responses, true, false);
    }

    private static ReadTracker askAll(Shard ... shards)
    {
        ReadTracker tracker = new TestReadTracker(topologies(topology(shards)));
        tracker.askAllWithoutData();
        return tracker;
    }

    @Test
    void quorumWithoutData()
    {
        ReadTracker tracker = new TestReadTracker(topologies(topology(topology.get(0))));
        tracker.recordInFlightRead(ids[0]);
        Assertions.assertEquals(RequestStatus.NoChange, tracker.recordQuorumReadSuccess(ids[0]));
        tracker.recordInFlightRead(ids[1]);
        Assertions.assertEquals(RequestStatus.Success, tracker.recordQuorumReadSuccess(ids[1]));
        assertResponseState(tracker, false, false);
    }

    @Test
    void askAllFindsDataOnLastReplica()
    {
        ReadTracker tracker = askAll(topology.get(0));
        askWithoutData(tracker, ids[0], ids[1]);

        tracker.recordInFlightRead(ids[2]);
        Assertions.assertEquals(RequestStatus.Success, tracker.recordReadSuccess(ids[2]));
        assertResponseState(tracker, true, false);
    }

    @Test
    void askAllWithoutDataOnAnyReplica()
    {
        ReadTracker tracker = askAll(topology.get(0));
        askWithoutData(tracker, ids[0], ids[1]);

        tracker.recordInFlightRead(ids[2]);
        Assertions.assertEquals(RequestStatus.Success, tracker.recordQuorumReadSuccess(ids[2]));
        assertResponseState(tracker, false, false);
    }

    @Test
    void askAllWithFailureOfLastReplica()
    {
        ReadTracker tracker = askAll(topology.get(0));
        askWithoutData(tracker, ids[0], ids[1]);

        tracker.recordInFlightRead(ids[2]);
        Assertions.assertEquals(RequestStatus.Success, tracker.recordFailure(ids[2]));
        assertResponseState(tracker, false, false);
    }

    @Test
    void askAllDoesNotWaitForSlowReplica()
    {
        ReadTracker tracker = askAll(topology.get(0));
        askWithoutData(tracker, ids[0], ids[1]);

        tracker.recordInFlightRead(ids[2]);
        Assertions.assertEquals(RequestStatus.Success, tracker.recordSlowResponse(ids[2]));
        assertResponseState(tracker, false, false);
    }

    @Test
    void askAllWithSlowFirstReplica()
    {
        ReadTracker tracker = askAll(topology.get(0));
        tracker.recordInFlightRead(ids[0]);
        Assertions.assertEquals(RequestStatus.NoChange, tracker.recordSlowResponse(ids[0]));
        askWithoutData(tracker, ids[1]);

        tracker.recordInFlightRead(ids[2]);
        Assertions.assertEquals(RequestStatus.Success, tracker.recordQuorumReadSuccess(ids[2]));
        assertResponseState(tracker, false, false);
    }

    @Test
    void askAllFailsWithoutQuorum()
    {
        ReadTracker tracker = askAll(topology.get(0));
        askWithoutData(tracker, ids[0]);
        tracker.recordInFlightRead(ids[1]);
        Assertions.assertEquals(RequestStatus.NoChange, tracker.recordFailure(ids[1]));
        tracker.recordInFlightRead(ids[2]);
        Assertions.assertEquals(RequestStatus.Failed, tracker.recordFailure(ids[2]));
        assertResponseState(tracker, false, true);
    }

    @Test
    void askAllMultiShard()
    {
        /*
        (000, 100](100, 200]
        [1, 2, 3] [2, 3, 4]
         */
        ReadTracker tracker = askAll(topology.get(0), topology.get(1));
        askWithoutData(tracker, ids[1], ids[2]);

        tracker.recordInFlightRead(ids[0]);
        tracker.recordInFlightRead(ids[3]);
        // the first shard has the data, the second has only a quorum without it
        Assertions.assertEquals(RequestStatus.NoChange, tracker.recordReadSuccess(ids[0]));
        Assertions.assertEquals(RequestStatus.Success, tracker.recordFailure(ids[3]));
        assertResponseState(tracker, false, false);
    }

    /**
     * A tracker for replicas 1, 2 and 3 that collects whom it contacts
     */
    private static ReadTracker contacting(List<Id> contacted, boolean permitUnreadable, Map<Id, NodeStatus> statuses)
    {
        return contacting(topology(topology.get(0)), contacted, permitUnreadable, statuses);
    }

    private static ReadTracker contacting(Topology topology, List<Id> contacted, boolean permitUnreadable, Map<Id, NodeStatus> statuses)
    {
        TopologySorter sorter = new TopologySorter()
        {
            @Override
            public int compare(Id node1, Id node2, ShardSelection shards)
            {
                return node2.id - node1.id;
            }

            @Override
            public NodeStatus status(Id node)
            {
                return statuses.getOrDefault(node, NodeStatus.HEALTHY);
            }
        };
        return new ReadTracker(new Topologies.Single(sorter, topology))
        {
            @Override
            protected boolean permitUnreadable(Id replica)
            {
                return permitUnreadable;
            }

            @Override
            protected RequestStatus trySendMore()
            {
                return trySendMore(List::add, contacted);
            }
        };
    }

    @Test
    void unreadableIsAskedAfterReadable()
    {
        List<Id> contacted = new ArrayList<>();
        ReadTracker tracker = contacting(contacted, true, Map.of(ids[0], NodeStatus.UNREADABLE));
        Assertions.assertTrue(tracker.initialise(null));

        tracker.trySendMore();
        Assertions.assertEquals(List.of(ids[1]), contacted);
        Assertions.assertEquals(RequestStatus.NoChange, tracker.recordFailure(ids[1]));
        Assertions.assertEquals(List.of(ids[1], ids[2]), contacted);

        Assertions.assertEquals(RequestStatus.NoChange, tracker.recordFailure(ids[2]));
        Assertions.assertEquals(List.of(ids[1], ids[2], ids[0]), contacted);
        Assertions.assertEquals(RequestStatus.Success, tracker.recordReadSuccess(ids[0]));
    }

    @Test
    void unreadableCountsTowardsQuorum()
    {
        List<Id> contacted = new ArrayList<>();
        ReadTracker tracker = contacting(contacted, true, Map.of(ids[0], NodeStatus.UNREADABLE, ids[1], NodeStatus.UNREADABLE, ids[2], NodeStatus.UNAVAILABLE));
        Assertions.assertTrue(tracker.initialise(null));

        tracker.trySendMore();
        Assertions.assertEquals(List.of(ids[0]), contacted);
        Assertions.assertEquals(RequestStatus.NoChange, tracker.recordQuorumReadSuccess(ids[0]));
        Assertions.assertEquals(List.of(ids[0], ids[1]), contacted);
        Assertions.assertEquals(RequestStatus.Success, tracker.recordQuorumReadSuccess(ids[1]));
    }

    @Test
    void onlyReplicasOfRemainingShardsAreAsked()
    {
        // [1, 2, 3] and [3, 4, 5]
        List<Id> contacted = new ArrayList<>();
        ReadTracker tracker = contacting(topology(topology.get(0), topology.get(2)), contacted, true, Map.of(ids[0], NodeStatus.UNREADABLE, ids[1], NodeStatus.UNREADABLE, ids[2], NodeStatus.UNREADABLE));
        Assertions.assertTrue(tracker.initialise(null));

        tracker.trySendMore();
        Assertions.assertEquals(List.of(ids[3], ids[0]), contacted);
    }

    @Test
    void unreadableIsNotTriedFirst()
    {
        ReadTracker tracker = contacting(new ArrayList<>(), true, Map.of(ids[0], NodeStatus.UNREADABLE));
        Assertions.assertTrue(tracker.initialise(null));
        Assertions.assertFalse(tracker.tryIfUniversal(ids[0]));
        Assertions.assertTrue(tracker.tryIfUniversal(ids[1]));
    }

    @Test
    void unreadableIsNotAskedIfNotPermitted()
    {
        Map<Id, NodeStatus> statuses = Map.of(ids[0], NodeStatus.UNREADABLE, ids[1], NodeStatus.UNREADABLE, ids[2], NodeStatus.UNREADABLE);
        Assertions.assertFalse(contacting(new ArrayList<>(), false, statuses).initialise(null));
    }

    @Test
    void replicasBelowUnreadableAreNotAsked()
    {
        Map<Id, NodeStatus> statuses = Map.of(ids[0], NodeStatus.UNABLE_TO_CALCULATE_DEPS, ids[1], NodeStatus.UNABLE_TO_CALCULATE_DEPS, ids[2], NodeStatus.UNAVAILABLE);
        Assertions.assertFalse(contacting(new ArrayList<>(), true, statuses).initialise(null));
    }

    private static void askWithoutData(ReadTracker tracker, Id ... from)
    {
        for (Id id : from)
        {
            tracker.recordInFlightRead(id);
            Assertions.assertEquals(RequestStatus.NoChange, tracker.recordQuorumReadSuccess(id));
        }
    }

    private static void assertContacts(Set<Id> expect, ReadTracker tracker)
    {
        Set<Id> actual = new HashSet<>();
        tracker.trySendMore(Set::add, actual);
        Assertions.assertEquals(expect, actual);
    }

    @Test
    void hardRemovedNodeIsNotRead()
    {
        ReadTracker tracker = new TestReadTracker(topologies(topology(topology.get(0)).withHardRemoved(idList(1))));
        Assertions.assertEquals(idList(2, 3), idList(tracker.candidates.stream().mapToInt(id -> id.id).sorted().toArray()));
    }
}
