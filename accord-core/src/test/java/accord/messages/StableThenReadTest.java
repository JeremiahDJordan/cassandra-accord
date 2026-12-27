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

package accord.messages;

import org.junit.jupiter.api.Test;

import accord.api.TopologySorter;
import accord.local.Node;
import accord.primitives.Deps;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topologies;

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.messages.Commit.Kind.StableFastPath;
import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.Txn.Kind.Write;
import static org.junit.jupiter.api.Assertions.assertNull;

public class StableThenReadTest
{
    private static final Range KEPT = range(0, 100);
    private static final Range GAINED = range(100, 200);
    private static final Node.Id REPLICA = id(3);
    private static final Topologies TOPOLOGIES = new Topologies.Multi((TopologySorter.StaticSorter)(a, b, s) -> 0,
                                                                      topology(2, shard(KEPT, idList(1, 2, 3)), shard(GAINED, idList(3, 4, 5))),
                                                                      topology(1, shard(KEPT, idList(1, 2, 3)), shard(GAINED, idList(4, 5, 6))));

    @Test
    void replicaGetsNoTxnIfItGainedOnlyAnotherRange()
    {
        assertNull(stableThenRead(keys(50)).partialTxn());
    }

    private static StableThenRead stableThenRead(Keys keys)
    {
        Txn txn = writeTxn(keys);
        FullRoute<?> route = keys.toRoute(keys.get(0).toUnseekable());
        TxnId txnId = new TxnId(1, 100, 0, Write, Key, id(1));
        return new StableThenRead(StableFastPath, REPLICA, TOPOLOGIES, txnId, txn, route, Timestamp.fromValues(2, 200, id(1)), Deps.NONE);
    }
}
