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

import org.junit.jupiter.api.Test;

import accord.impl.IntKey;
import accord.local.ShardDistributor.EvenSplit;
import accord.primitives.Range;
import accord.primitives.Ranges;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ShardDistributorTest
{
    private static final EvenSplit<Long> DISTRIBUTOR = new EvenSplit<>(1, ignore -> new IntKey.Splitter());

    @Test
    public void selectFirstSubRangesOfRangeThatDividesEvenly()
    {
        assertEquals(8, countSplits(IntKey.range(0, 800), Ranges.of(IntKey.range(0, 800)), 8));
    }

    @Test
    public void selectFirstSubRangesOfRangeWithRemainder()
    {
        for (int size = 801; size < 808; ++size)
            assertEquals(8, countSplits(IntKey.range(0, size), Ranges.of(IntKey.range(0, size)), 8));
    }

    @Test
    public void selectFirstSubRangesOfSeveralRanges()
    {
        Ranges ranges = Ranges.of(IntKey.range(0, 50), IntKey.range(60, 300), IntKey.range(400, 803));
        assertEquals(7, countSplits(IntKey.range(0, 803), ranges, 8));
    }

    @Test
    public void selectFirstSubRangesOfRangeSmallerThanSplits()
    {
        assertEquals(3, countSplits(IntKey.range(0, 3), Ranges.of(IntKey.range(0, 3)), 8));
        assertEquals(5, countSplits(IntKey.range(0, 9), Ranges.of(IntKey.range(0, 9)), 8));
    }

    @Test
    public void selectFirstSubRangesOfSplitRange()
    {
        for (int size = 800; size < 808; ++size)
        {
            Range range = IntKey.range(0, size);
            Ranges covered = Ranges.EMPTY;
            for (int i = 0; i < 8; ++i)
            {
                Ranges split = Ranges.of(DISTRIBUTOR.splitRange(range, i, i + 1, 8));
                assertEquals(1, countSplits(range, split, 8));
                covered = covered.with(split);
            }
            assertEquals(Ranges.of(range), covered.mergeTouching());
        }
    }

    private static int countSplits(Range range, Ranges remaining, int numSplits)
    {
        int count = 0;
        while (!remaining.isEmpty())
        {
            Ranges next = DISTRIBUTOR.selectFirstSubRanges(range, remaining, numSplits);
            assertTrue(remaining.containsAll(next));
            remaining = remaining.without(next);
            ++count;
        }
        return count;
    }
}
