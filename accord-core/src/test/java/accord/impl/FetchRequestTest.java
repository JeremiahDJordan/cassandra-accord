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

package accord.impl;

import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import accord.impl.AbstractFetchCoordinator.FetchRequest;
import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.topology.Topology;

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.primitives.Txn.Kind.Write;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class FetchRequestTest
{
    /**
     * The two transactions are in different command stores, the earlier one has the higher hlc
     */
    @Test
    void sourceReportsHighestEpochAndHlcOfItsStores() throws Throwable
    {
        Range range = range(0, 800);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        Topology topology2 = topology(2, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(topology1).setFetchTopology(epoch -> topology2).build())
        {
            Node node = cluster.get(1);
            long hlc = node.now(), highHlc = hlc + 1_000_000;
            Keys key1 = keys(10), key2 = keys(790);
            getUninterruptibly(node.coordinate(new TxnId(1, highHlc, 0, Write, Domain.Key, id(1)), writeTxn(key1)), 30, TimeUnit.SECONDS);
            cluster.nodes(1, 2, 3).forEach(n -> n.topology().reportTopology(topology2));
            getUninterruptibly(node.coordinate(new TxnId(2, hlc, 0, Write, Domain.Key, id(1)), writeTxn(key2)), 30, TimeUnit.SECONDS);

            Ranges ranges = Ranges.single(range);
            FetchRequest request = new FetchRequest(2, new TxnId(2, hlc + 1, 0, ExclusiveSyncPoint, Domain.Range, id(1)), ranges, null) {};
            for (Keys keys : new Keys[] { key1, key2 })
                getUninterruptibly(node.commandStores().forEach("Test", TxnId.NONE, keys.toParticipants(), 2, 2, request::readStarted));

            Timestamp safeToReadAfter = request.safeToReadAfter();
            assertEquals(2, safeToReadAfter.epoch());
            assertTrue(safeToReadAfter.hlc() >= highHlc, safeToReadAfter::toString);
        }
    }
}
