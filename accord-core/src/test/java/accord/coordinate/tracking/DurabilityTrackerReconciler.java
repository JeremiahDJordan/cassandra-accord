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

import java.util.ArrayList;

import accord.coordinate.tracking.DurabilityTracker.DurabilityShardTracker;
import accord.local.Node;
import accord.topology.Topologies;
import accord.utils.RandomSource;
import org.junit.jupiter.api.Assertions;

public class DurabilityTrackerReconciler extends TrackerReconciler<DurabilityShardTracker, DurabilityTracker, DurabilityTrackerReconciler.Rsp>
{
    enum Rsp { SUCCESS, FAIL }

    DurabilityTrackerReconciler(RandomSource random, Topologies topologies)
    {
        this(random, new DurabilityTracker(topologies));
    }

    private DurabilityTrackerReconciler(RandomSource random, DurabilityTracker tracker)
    {
        super(random, Rsp.class, tracker, new ArrayList<>(tracker.nodes()));
    }

    @Override
    RequestStatus invoke(Rsp event, DurabilityTracker tracker, Node.Id from)
    {
        inflight.remove(from);
        switch (event)
        {
            default: throw new AssertionError();
            case SUCCESS: return tracker.recordSuccess(from);
            case FAIL:    return tracker.recordFailure(from);
        }
    }

    @Override
    void validate(RequestStatus status)
    {
        Assertions.assertEquals(inflight.isEmpty(), status != RequestStatus.NoChange);
        Assertions.assertEquals(tracker.all(DurabilityShardTracker::hasQuorumSuccess), tracker.hasQuorumSuccess());
        switch (status)
        {
            case Failed:
                Assertions.assertTrue(tracker.hasFailed());
                Assertions.assertFalse(tracker.hasSucceeded());
                break;

            case Success:
                Assertions.assertTrue(tracker.hasSucceeded());
                Assertions.assertFalse(tracker.hasFailed());
        }
    }
}
