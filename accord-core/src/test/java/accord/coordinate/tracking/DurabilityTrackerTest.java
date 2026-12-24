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
}
