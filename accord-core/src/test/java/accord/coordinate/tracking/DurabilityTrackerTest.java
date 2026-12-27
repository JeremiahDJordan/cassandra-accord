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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.local.durability.DurabilityLevel;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.topology.Topology;
import accord.utils.SortedArrays.SortedArrayList;

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topologies;
import static accord.Utils.topology;
import static accord.impl.IntKey.range;

public class DurabilityTrackerTest
{
    private static final Range RANGE = range(0, 100);
    private static final Ranges RANGES = Ranges.of(RANGE);

    @Test
    void replicasThatHaveGainedTheRangeAreNotNeeded()
    {
        DurabilityTracker tracker = tracker(3);
        tracker.recordUnavailable(id(2), Ranges.EMPTY);
        tracker.recordUnavailable(id(3), Ranges.EMPTY);
        Assertions.assertEquals(SyncRemote.NoRemote, remote(tracker));
        tracker.recordSuccess(id(1));
        Assertions.assertEquals(SyncRemote.MinorityQuorumAndWaitedForAll, remote(tracker));
        // but they are for a quorum
        Assertions.assertFalse(tracker.hasQuorumSuccess());
    }

    @Test
    void allOtherReplicasAreNeeded()
    {
        DurabilityTracker tracker = tracker(5);
        for (int i = 3; i <= 5; i++)
            tracker.recordUnavailable(id(i), Ranges.EMPTY);
        tracker.recordSuccess(id(1));
        Assertions.assertEquals(SyncRemote.NoRemote, remote(tracker));
        tracker.recordSuccess(id(2));
        Assertions.assertEquals(SyncRemote.MinorityQuorumAndWaitedForAll, remote(tracker));
    }

    @Test
    void replicasThatOwnedTheRangeOrDoNotAnswerStillCount()
    {
        DurabilityTracker lostLog = tracker(3);
        lostLog.recordSuccess(id(1));
        lostLog.recordUnavailable(id(2), RANGES);
        lostLog.recordUnavailable(id(3), RANGES);
        Assertions.assertEquals(SyncRemote.NoRemote, remote(lostLog));

        DurabilityTracker down = tracker(3);
        down.recordSuccess(id(1));
        down.recordFailure(id(2));
        down.recordFailure(id(3));
        Assertions.assertEquals(SyncRemote.NoRemote, remote(down));
    }

    @Test
    void someReplicaHasToSucceed()
    {
        DurabilityTracker tracker = tracker(3);
        for (int i = 1; i <= 3; i++)
            tracker.recordUnavailable(id(i), Ranges.EMPTY);
        Assertions.assertEquals(SyncRemote.NoRemote, remote(tracker));
    }

    @Test
    void staleReplicaDoesNotStandInForAnother()
    {
        // 2 is stale, 3 to 5 have gained the range
        Topology topology = new Topology(1, Topology.NO_IDS, Topology.NO_IDS, idList(2), shard(RANGE, idList(1, 2, 3, 4, 5)));
        DurabilityTracker tracker = new DurabilityTracker(topologies(topology));
        for (int i = 3; i <= 5; i++)
            tracker.recordUnavailable(id(i), Ranges.EMPTY);
        tracker.recordSuccess(id(2));
        tracker.recordFailure(id(1));
        Assertions.assertEquals(SyncRemote.NoRemote, remote(tracker));
    }

    private static DurabilityTracker tracker(int rf)
    {
        int[] ids = new int[rf];
        for (int i = 0; i < rf; i++)
            ids[i] = i + 1;
        return new DurabilityTracker(topologies(topology(1, shard(RANGE, idList(ids)))));
    }

    private static SyncRemote remote(DurabilityTracker tracker)
    {
        return tracker.results(id(1), true, false, SortedArrayList.ofSorted(id(1))).foldl((DurabilityLevel level, SyncRemote ignore) -> level.remote, null);
    }
}
