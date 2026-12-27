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

package accord.local;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.RoutingKey;
import accord.local.Node.Id;
import accord.primitives.Routable.Domain;
import accord.primitives.RoutingKeys;
import accord.primitives.Timestamp;
import accord.primitives.Txn.Kind;
import accord.primitives.TxnId;

public class MaxConflictsTest extends AbstractMaxConflictsTest
{
    @Override
    protected void assertTrue(boolean isTrue)
    {
        Assertions.assertTrue(isTrue);
    }

    @Test
    public void test()
    {
        super.test();
    }

    @Test
    public void testHigherEpochAndHlcOnDifferentKeys()
    {
        RoutingKey a = key(0, 1), b = key(0, 2);
        Timestamp higherHlc = Timestamp.fromValues(1, 200, new Id(2));
        Timestamp higherEpoch = Timestamp.fromValues(2, 100, new Id(1));
        testHigherEpochAndHlc(MaxConflicts.EMPTY.update(RoutingKeys.of(a), higherHlc, higherHlc).update(RoutingKeys.of(b), higherEpoch, higherEpoch), a, b);
        testHigherEpochAndHlc(MaxConflicts.EMPTY.update(RoutingKeys.of(a), higherEpoch, higherEpoch).update(RoutingKeys.of(b), higherHlc, higherHlc), a, b);
    }

    private static void testHigherEpochAndHlc(MaxConflicts conflicts, RoutingKey a, RoutingKey b)
    {
        for (Kind kind : new Kind[] { Kind.Read, Kind.Write })
        {
            Timestamp maxConflict = conflicts.get(new TxnId(1, 300, kind, Domain.Key, new Id(2)), RoutingKeys.of(a, b));
            Assertions.assertEquals(2, maxConflict.epoch());
            Assertions.assertEquals(200, maxConflict.hlc());
        }
    }
}
