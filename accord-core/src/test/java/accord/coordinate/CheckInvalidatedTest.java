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

import java.util.concurrent.TimeUnit;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import accord.impl.IntKey;
import accord.impl.mock.MockCluster;
import accord.local.Commands;
import accord.local.Node;
import accord.local.StoreParticipants;
import accord.primitives.Participants;
import accord.primitives.TxnId;
import accord.topology.Shard;
import accord.topology.Topology;

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class CheckInvalidatedTest
{
    @ParameterizedTest
    @CsvSource({ "1, 0, 0, false",
                 "2, 0, 0, true",
                 "2, 1, 0, true",   // one replica is down
                 "1, 2, 0, false",  // the others are down
                 "1, 0, 2, false" }) // the others are removed, so a quorum of what is left is a single replica
    void needsQuorumOfReplicas(int invalidated, int down, int removed, boolean expected) throws Throwable
    {
        Topology topology = new Topology(1, Shard.create(range(0, 100), idList(1, 2, 3), idList(1, 2, 3), removed == 0 ? idList() : idList(2, 3), Shard.NO_FLAGS));
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(topology).build())
        {
            Node node = cluster.get(1);
            TxnId txnId = node.nextTxnId(writeTxn(keys(10)));
            Participants<?> participants = keys(10).toParticipants();
            for (int i = 1; i <= invalidated; ++i)
            {
                getUninterruptibly(cluster.get(i).commandStores().forEach("Test", txnId, participants, 1, 1, safeStore ->
                    Commands.commitInvalidate(safeStore, safeStore.get(txnId, StoreParticipants.notAccept(safeStore, participants, txnId)), participants)));
            }
            for (int i = 0; i < down; ++i)
                cluster.networkFilter.isolate(id(3 - i));

            assertEquals(expected, getUninterruptibly(CheckInvalidated.checkInvalidated(node, txnId, IntKey.routing(10)), 30, TimeUnit.SECONDS));
        }
    }
}
