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

import accord.impl.IntKey;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.RoutingKeys;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.utils.BTreeReducingRangeMap;

import static accord.utils.Property.qt;

public class DurableBeforeTest extends AbstractDurableBeforeTest
{
    @Test
    public void test()
    {
        super.test();
    }

    @Override
    protected void assertEquals(Object a, Object b)
    {
        Assertions.assertEquals(a, b);
    }

    @Override
    protected void assertTrue(boolean isTrue)
    {
        Assertions.assertTrue(isTrue);
    }

    /**
     * The bounds of neighbouring ranges often differ only in one of their two parts, so an update can make them equal
     */
    @Test
    public void testUpdatesThatJoinEntries()
    {
        qt().withExamples(20000).check(rs -> {
            int size = rs.nextInt(40, 120);
            long[] quorum = new long[size + 1], universal = new long[size + 1];
            DurableBefore durableBefore = DurableBefore.EMPTY;
            // one bound for a majority and many for all replicas, then updates that can reach beyond them on both sides
            long majority = rs.nextInt(2, 10);
            int last = rs.nextInt(20, size + 1);
            for (int i = 0; i < last; i++)
                durableBefore = update(durableBefore, quorum, universal, i, i + 1, majority, rs.nextInt(1, (int) majority + 1));
            for (int i = 0; i < 4; i++)
            {
                int start = rs.nextBoolean() ? 0 : rs.nextInt(size);
                int end = rs.nextBoolean() ? size : rs.nextInt(start, size) + 1;
                long q = rs.nextInt(1, 12);
                durableBefore = update(durableBefore, quorum, universal, start, end, q, rs.nextInt(1, (int) q + 1));
                Assertions.assertTrue(BTreeReducingRangeMap.isWellFormed(durableBefore));
                for (int k = 1; k <= size; k++)
                {
                    DurableBefore.Entry entry = durableBefore.minEntry(RoutingKeys.of(IntKey.routing(k)));
                    assertEquals(quorum[k], entry.quorum.hlc());
                    assertEquals(universal[k], entry.universal.hlc());
                }
            }
        });
    }

    private static DurableBefore update(DurableBefore durableBefore, long[] quorum, long[] universal, int start, int end, long q, long u)
    {
        for (int k = start + 1; k <= end; k++)
        {
            quorum[k] = Math.max(quorum[k], q);
            universal[k] = Math.max(universal[k], u);
        }
        return durableBefore.update(Ranges.of(IntKey.range(start, end)), syncId(q), syncId(u));
    }

    private static TxnId syncId(long hlc)
    {
        return new TxnId(1, hlc, 0, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, new Node.Id(1));
    }
}
