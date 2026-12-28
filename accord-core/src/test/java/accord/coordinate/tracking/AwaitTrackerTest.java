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

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.topologies;
import static accord.Utils.topology;
import static accord.coordinate.tracking.RequestStatus.Failed;
import static accord.coordinate.tracking.RequestStatus.NoChange;
import static accord.coordinate.tracking.RequestStatus.Success;
import static accord.impl.IntKey.range;

public class AwaitTrackerTest
{
    private static AwaitTracker twoShards()
    {
        return new AwaitTracker(topologies(topology(1, shard(range(0, 100), idList(1, 2, 3), idSet(1, 2, 3)),
                                                       shard(range(100, 200), idList(4, 5, 6), idSet(4, 5, 6)))));
    }

    @Test
    void failureAfterReadyIsIgnored()
    {
        AwaitTracker tracker = twoShards();
        Assertions.assertEquals(NoChange, tracker.recordSuccess(id(1), true));
        Assertions.assertEquals(NoChange, tracker.recordFailure(id(2)));
        Assertions.assertEquals(NoChange, tracker.recordFailure(id(3)));
        Assertions.assertFalse(tracker.hasFailed());
        Assertions.assertEquals(Success, tracker.recordSuccess(id(4), true));
    }

    @Test
    void shardIsCountedOnce()
    {
        AwaitTracker tracker = twoShards();
        Assertions.assertEquals(NoChange, tracker.recordSuccess(id(1), false));
        Assertions.assertEquals(NoChange, tracker.recordSuccess(id(2), true));
        Assertions.assertEquals(NoChange, tracker.recordFailure(id(3)));
        Assertions.assertEquals(Success, tracker.recordSuccess(id(4), true));
    }

    @Test
    void failsIfAllReplicasOfAShardFail()
    {
        AwaitTracker tracker = twoShards();
        Assertions.assertEquals(NoChange, tracker.recordFailure(id(1)));
        Assertions.assertEquals(NoChange, tracker.recordFailure(id(2)));
        Assertions.assertEquals(Failed, tracker.recordFailure(id(3)));
    }
}
