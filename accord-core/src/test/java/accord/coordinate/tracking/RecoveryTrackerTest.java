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

import java.util.stream.IntStream;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.coordinate.Recover.InferredFastPath;
import accord.primitives.Deps;
import accord.primitives.Participants;
import accord.primitives.RoutingKeys;
import accord.primitives.TxnId;

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.topologies;
import static accord.Utils.topology;
import static accord.impl.IntKey.range;
import static accord.impl.IntKey.routing;
import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.Txn.Kind.Write;
import static accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithDeps;
import static accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithoutDeps;

public class RecoveryTrackerTest
{
    private static final Participants<?> KEY = RoutingKeys.of(routing(10));
    // node 1 has coordinated it, and doesn't answer
    private static final TxnId TXN_ID = new TxnId(1, 1, PrivilegedCoordinatorWithDeps.bits, Write, Key, id(1));

    /**
     * Four votes of the six nodes in the electorate were needed. Without nodes 5 and 6, it needs those of all others.
     */
    @Test
    void replicaOutsideElectorate()
    {
        RecoveryTracker tracker = tracker(7, 6);
        tracker.recordSuccess(id(3), true);
        tracker.recordSuccess(id(5), false);
        assertReliesOnOtherCoordinator(false, tracker);
        tracker.recordSuccess(id(7), false);
        assertReliesOnOtherCoordinator(false, tracker);
        tracker.recordSuccess(id(6), false);
        assertReliesOnOtherCoordinator(true, tracker);
    }

    @Test
    void allReplicasInElectorate()
    {
        RecoveryTracker tracker = tracker(5, 5);
        tracker.recordSuccess(id(3), true);
        tracker.recordSuccess(id(4), false);
        assertReliesOnOtherCoordinator(false, tracker);
        tracker.recordSuccess(id(5), false);
        assertReliesOnOtherCoordinator(true, tracker);
    }

    /**
     * Node 5 has a vote in the next epoch, and coordinates a transaction there without a dependency on this one, which nodes
     * 1 to 3 have decided on the fast path
     */
    @Test
    void laterCoordinatorOutsideElectorate()
    {
        TxnId txnId = new TxnId(1, 1, PrivilegedCoordinatorWithoutDeps.bits, Write, Key, id(1));
        RecoveryTracker tracker = tracker(5, 4);
        tracker.recordSuccess(id(2), true);
        tracker.recordSuccess(id(3), true);
        tracker.recordSuccess(id(4), false);
        Assertions.assertEquals(InferredFastPath.Accept, tracker.inferFastPathDecision(txnId, KEY, KEY, laterFrom(5)));
    }

    @Test
    void laterCoordinatorInElectorate()
    {
        TxnId txnId = new TxnId(1, 1, PrivilegedCoordinatorWithoutDeps.bits, Write, Key, id(1));
        RecoveryTracker tracker = tracker(5, 5);
        tracker.recordSuccess(id(2), true);
        tracker.recordSuccess(id(3), true);
        tracker.recordSuccess(id(4), false);
        Assertions.assertEquals(InferredFastPath.Reject, tracker.inferFastPathDecision(txnId, KEY, KEY, laterFrom(5)));
        // not a replica in this epoch
        Assertions.assertEquals(InferredFastPath.Unknown, tracker.inferFastPathDecision(txnId, KEY, KEY, laterFrom(6)));
    }

    private static Deps laterFrom(int coordinator)
    {
        try (Deps.Builder builder = new Deps.Builder(true))
        {
            builder.add(routing(10), new TxnId(2, 2, PrivilegedCoordinatorWithDeps.bits, Write, Key, id(coordinator)));
            return builder.build();
        }
    }

    private static void assertReliesOnOtherCoordinator(boolean expected, RecoveryTracker tracker)
    {
        // another replica has reported the vote of node 1
        Assertions.assertEquals(InferredFastPath.Unknown, tracker.inferFastPathDecision(TXN_ID, KEY, KEY, Deps.NONE));
        Assertions.assertEquals(expected, tracker.get(0, 0).fastPathReliesOnUnwitnessedCoordinatorVote(TXN_ID, KEY));
    }

    private static RecoveryTracker tracker(int replicas, int electorate)
    {
        return new RecoveryTracker(topologies(topology(1, shard(range(0, 100), idList(IntStream.rangeClosed(1, replicas).toArray()),
                                                                idSet(IntStream.rangeClosed(1, electorate).toArray())))));
    }
}
