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

package accord.impl.progresslog;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class PackedLogLinearIntegerTest
{
    @Test
    public void test()
    {
        testCycle("10011", "10100", 3, 5);
        for (int h = 1; h <= 5; h++)
        {
            for (int l = 0; l + h <= 30; l++)
            {
                int highestBitPosition = Math.min(30, (1 << h) - 2 + l);
                int highestBit = 1 << highestBitPosition;
                int highestValue = highestBit + (((1 << l) - 1) << (highestBitPosition - l));
                testRange(l, l + h, highestValue);
                testExactCycle(0, l, h);
                testExactCycle(1, l, h);
                testExactCycle((1 << l) - 1, l, h);
                testExactCycle(highestBit, l, h);
                testExactCycle(highestValue, l, h);
                testCycle(highestValue + 1, highestValue, l, h);
                if (l >= 1)
                {
                    testExactCycle((1 << (l - 1)) - 1, l, h);
                    testExactCycle((1 << (l - 1)), l, h);
                }
            }
        }
    }

    private void testRange(int lowBits, int bits, int highestValue)
    {
        int previous = 0;
        for (int bit = 0; bit < 31; bit++)
        {
            int first = 1 << bit;
            int last = first + (first - 1);
            int error = first >>> (lowBits + 1);
            // Sample either side of the rounding boundary below each power of two.
            int[] samples = error == 0 ? new int[] { first, last }
                                       : new int[] { first, last - error, last - error + 1, last };
            for (int value : samples)
            {
                int encoded = PackedLogLinearInteger.encode(value, lowBits, bits);
                int decoded = PackedLogLinearInteger.decode(encoded, lowBits);
                String context = "value=" + value + ", lowBits=" + lowBits + ", bits=" + bits + ", decoded=" + decoded;
                Assertions.assertTrue(decoded >= previous, context);
                if (value >= highestValue)
                    Assertions.assertEquals(highestValue, decoded, context);
                else
                    Assertions.assertTrue(Math.abs(decoded - value) <= error, context);
                previous = decoded;
            }
        }
    }

    private void testExactCycle(int value, int lowBits, int highBits)
    {
        int encoded = PackedLogLinearInteger.encode(value, lowBits, lowBits + highBits);
        int decoded = PackedLogLinearInteger.decode(encoded, lowBits);
        Assertions.assertEquals(value, decoded);
    }

    private void testCycle(String inStr, String outStr, int lowBits, int highBits)
    {
        int in = Integer.parseInt(inStr, 2);
        int out = Integer.parseInt(outStr, 2);
        testCycle(in, out, lowBits, highBits);
    }

    private void testCycle(int in, int out, int lowBits, int highBits)
    {
        int encoded = PackedLogLinearInteger.encode(in, lowBits, lowBits + highBits);
        int decoded = PackedLogLinearInteger.decode(encoded, lowBits);
        Assertions.assertEquals(out, decoded);
    }

}
