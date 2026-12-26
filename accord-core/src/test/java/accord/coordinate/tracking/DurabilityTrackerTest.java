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

import java.util.Arrays;
import java.util.stream.IntStream;

import accord.primitives.Range;
import accord.topology.Topology;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.topologies;
import static accord.Utils.topology;
import static accord.impl.IntKey.range;

public class DurabilityTrackerTest
{
    private static final Range range = range(100, 200);
    // node 4 replaces node 1
    private static final Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
    private static final Topology topology2 = topology(2, shard(range, idList(2, 3, 4), idSet(2, 3, 4)));

    /**
     * a failure in one epoch should not prevent waiting for the replicas of another
     */
    @Test
    void multiTopologyFailure()
    {
        DurabilityTracker responses = new DurabilityTracker(topologies(topology2, topology1));
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordFailure(id(4)));
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(2)));
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(3)));
        Assertions.assertTrue(responses.hasQuorumSuccess());
        Assertions.assertEquals(RequestStatus.Failed, responses.recordSuccess(id(1)));
    }

    @Test
    void hardRemovedNodeAnswersFirst()
    {
        DurabilityTracker responses = hardRemoved(3, 1);
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(1)));
        assertQuorums(false, false, responses);
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(2)));
        assertQuorums(true, false, responses);
        Assertions.assertEquals(RequestStatus.Success, responses.recordSuccess(id(3)));
        assertQuorums(true, true, responses);

        responses = hardRemoved(2, 1);
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(1)));
        assertQuorums(false, false, responses);
        Assertions.assertEquals(RequestStatus.Success, responses.recordSuccess(id(2)));
        assertQuorums(true, true, responses);

        responses = hardRemoved(5, 2);
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(1)));
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(2)));
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(3)));
        assertQuorums(false, false, responses);
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(4)));
        assertQuorums(true, false, responses);
        Assertions.assertEquals(RequestStatus.Success, responses.recordSuccess(id(5)));
    }

    @Test
    void hardRemovedNodeAnswersLast()
    {
        DurabilityTracker responses = hardRemoved(3, 1);
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(2)));
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(3)));
        assertQuorums(true, true, responses);
        Assertions.assertEquals(RequestStatus.Success, responses.recordSuccess(id(1)));
        Assertions.assertFalse(responses.hasFailed());
    }

    @Test
    void hardRemovedNodeFails()
    {
        DurabilityTracker responses = hardRemoved(3, 1);
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordFailure(id(1)));
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(2)));
        assertQuorums(true, false, responses);
        Assertions.assertEquals(RequestStatus.Success, responses.recordSuccess(id(3)));

        // the answer doesn't make up for another failure
        responses = hardRemoved(3, 1);
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordFailure(id(2)));
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(1)));
        Assertions.assertEquals(RequestStatus.Failed, responses.recordSuccess(id(3)));
        assertQuorums(true, false, responses);
    }

    /**
     * node 4 can be hard removed, and then two others are a quorum
     */
    @Test
    void nodeOutsideElectorateAnswers()
    {
        DurabilityTracker responses = new DurabilityTracker(topologies(topology(1, shard(range, idList(1, 2, 3, 4), idSet(1, 2, 3)))));
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(4)));
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(1)));
        assertQuorums(false, false, responses);
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(2)));
        assertQuorums(true, true, responses);

        // with an odd number of replicas, a quorum doesn't get smaller than the original one
        responses = new DurabilityTracker(topologies(topology(1, shard(range, idList(1, 2, 3, 4, 5), idSet(1, 2, 3)))));
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(4)));
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(5)));
        assertQuorums(false, false, responses);
        Assertions.assertEquals(RequestStatus.NoChange, responses.recordSuccess(id(1)));
        assertQuorums(true, true, responses);
    }

    private static void assertQuorums(boolean minority, boolean quorum, DurabilityTracker responses)
    {
        Assertions.assertEquals(minority, responses.hasMinorityQuorumSuccess());
        Assertions.assertEquals(quorum, responses.hasQuorumSuccess());
    }

    // the nodes with the lowest ids are removed
    private static DurabilityTracker hardRemoved(int rf, int removed)
    {
        int[] ids = IntStream.rangeClosed(1, rf).toArray();
        Topology topology = topology(1, shard(range, idList(ids), idSet(ids)));
        return new DurabilityTracker(topologies(topology.withHardRemoved(idList(Arrays.copyOf(ids, removed)))));
    }
}
