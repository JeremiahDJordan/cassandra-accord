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

package accord.topology;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.function.Predicate;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.impl.IntKey;
import accord.local.Node;
import accord.utils.SortedArrays.SortedArrayList;

import static accord.Utils.id;

public class ShardTest
{
    @Test
    void toleratedFailures()
    {
        Assertions.assertEquals(0, Shard.maxToleratedFailures(1));
        Assertions.assertEquals(0, Shard.maxToleratedFailures(2));
        Assertions.assertEquals(1, Shard.maxToleratedFailures(3));
        Assertions.assertEquals(1, Shard.maxToleratedFailures(4));
        Assertions.assertEquals(2, Shard.maxToleratedFailures(5));
        Assertions.assertEquals(2, Shard.maxToleratedFailures(6));
        Assertions.assertEquals(3, Shard.maxToleratedFailures(7));
        Assertions.assertEquals(3, Shard.maxToleratedFailures(8));
        Assertions.assertEquals(4, Shard.maxToleratedFailures(9));
        Assertions.assertEquals(4, Shard.maxToleratedFailures(10));
        Assertions.assertEquals(5, Shard.maxToleratedFailures(11));
        Assertions.assertEquals(5, Shard.maxToleratedFailures(12));
        Assertions.assertEquals(6, Shard.maxToleratedFailures(13));
        Assertions.assertEquals(6, Shard.maxToleratedFailures(14));
        Assertions.assertEquals(7, Shard.maxToleratedFailures(15));
        Assertions.assertEquals(7, Shard.maxToleratedFailures(16));
        Assertions.assertEquals(8, Shard.maxToleratedFailures(17));
        Assertions.assertEquals(8, Shard.maxToleratedFailures(18));
        Assertions.assertEquals(9, Shard.maxToleratedFailures(19));
        Assertions.assertEquals(9, Shard.maxToleratedFailures(20));
    }

    void assertSimpleFastQuorumSize(int expected, int replicas, int fpElectorate)
    {
        int f = Shard.maxToleratedFailures(replicas);
        int actual = Shard.simpleFastQuorumSize(replicas, fpElectorate, replicas - f);
        Assertions.assertEquals(expected, actual);
    }

    void assertIllegalArgument(Runnable runnable, String msg)
    {
        try
        {
            runnable.run();
            Assertions.fail(msg);
        }
        catch (IllegalArgumentException e)
        {
            // noop
        }
    }

    void assertInvalidFastPathElectorateSize(int replicas, int fpElectorate)
    {
        int f = Shard.maxToleratedFailures(replicas);
        assertIllegalArgument(() -> Shard.simpleFastQuorumSize(replicas, fpElectorate, replicas - f),
                              String.format("Expected exception for fp electorate size %s for replica set size %s (f %s)",
                                            fpElectorate, replicas, f));
    }

    @Test
    void slowQuorumSizeTest()
    {
        Assertions.assertEquals(1, Shard.slowQuorumSize(1));
        Assertions.assertEquals(2, Shard.slowQuorumSize(2));
        Assertions.assertEquals(2, Shard.slowQuorumSize(3));
        Assertions.assertEquals(3, Shard.slowQuorumSize(4));
        Assertions.assertEquals(3, Shard.slowQuorumSize(5));
    }

    @Test
    void simpleFastQuorumSizeTest()
    {
        // rf=3
        assertSimpleFastQuorumSize(3, 3, 3);
        assertSimpleFastQuorumSize(2, 3, 2);
        assertInvalidFastPathElectorateSize(3, 1);

        // rf=4
        assertSimpleFastQuorumSize(3, 4, 4);
        assertSimpleFastQuorumSize(3, 4, 3);
        assertInvalidFastPathElectorateSize(4, 2);

        // rf=5
        assertSimpleFastQuorumSize(4, 5, 5);
        assertSimpleFastQuorumSize(4, 5, 4);
        assertSimpleFastQuorumSize(3, 5, 3);
        assertInvalidFastPathElectorateSize(5, 2);

        // rf=6
        assertSimpleFastQuorumSize(5, 6, 6);
        assertSimpleFastQuorumSize(4, 6, 5);
        assertSimpleFastQuorumSize(4, 6, 4);
        assertInvalidFastPathElectorateSize(6, 3);

        // rf=7
        assertSimpleFastQuorumSize(6, 7, 7);
        assertSimpleFastQuorumSize(5, 7, 6);
        assertSimpleFastQuorumSize(5, 7, 5);
        assertSimpleFastQuorumSize(4, 7, 4);
        assertInvalidFastPathElectorateSize(7, 3);

        // rf=8
        assertSimpleFastQuorumSize(6, 8, 8);
        assertSimpleFastQuorumSize(6, 8, 7);
        assertSimpleFastQuorumSize(5, 8, 6);
        assertInvalidFastPathElectorateSize(8, 4);

        // rf=9
        assertSimpleFastQuorumSize(7, 9, 9);
        assertSimpleFastQuorumSize(7, 9, 8);
        assertSimpleFastQuorumSize(6, 9, 7);
        assertSimpleFastQuorumSize(6, 9, 6);
        assertSimpleFastQuorumSize(5, 9, 5);
        assertInvalidFastPathElectorateSize(9, 4);
    }

    private static final int LOST = 0;

    @Test
    void recoveryQuorumIfNodesAreHardRemoved()
    {
        // the recovery quorum without any node hard removed, with one, two, ...
        assertRecoveryQuorums(1, 1, 1, LOST);
        assertRecoveryQuorums(2, 2, 2, 1, LOST);
        assertRecoveryQuorums(3, 2, 2, 2, LOST, LOST);
        assertRecoveryQuorums(3, 3, 2, 2, LOST, LOST);
        assertRecoveryQuorums(4, 3, 3, 2, LOST, LOST, LOST);
        assertRecoveryQuorums(4, 4, 3, 3, LOST, LOST, LOST);
        assertRecoveryQuorums(5, 3, 3, 3, 3, LOST, LOST, LOST);
        assertRecoveryQuorums(5, 5, 3, 3, 3, LOST, LOST, LOST);
        assertRecoveryQuorums(6, 4, 4, 4, 3, LOST, LOST, LOST, LOST);
        assertRecoveryQuorums(6, 5, 4, 4, 4, LOST, LOST, LOST, LOST);
        assertRecoveryQuorums(6, 6, 4, 4, 4, LOST, LOST, LOST, LOST);
        assertRecoveryQuorums(7, 7, 4, 4, 4, 4, LOST, LOST, LOST, LOST);
        assertRecoveryQuorums(8, 5, 5, 5, 5, 4, LOST, LOST, LOST, LOST, LOST);
        assertRecoveryQuorums(8, 6, 5, 5, 5, 5, LOST, LOST, LOST, LOST, LOST);
        assertRecoveryQuorums(8, 7, 5, 5, 5, 5, LOST, LOST, LOST, LOST, LOST);
        assertRecoveryQuorums(8, 8, 5, 5, 5, 5, LOST, LOST, LOST, LOST, LOST);
        assertRecoveryQuorums(9, 9, 5, 5, 5, 5, 5, LOST, LOST, LOST, LOST, LOST);
    }

    private static void assertRecoveryQuorums(int rf, int electorate, int... expected)
    {
        Assertions.assertEquals(rf + 1, expected.length);
        for (int removed = 0; removed <= rf; ++removed)
        {
            Shard shard = shard(rf, electorate, removed);
            String message = removed + " of " + rf + " removed, electorate " + electorate;
            Assertions.assertEquals(expected[removed] == LOST, shard.hasLostQuorum(), message);
            if (expected[removed] != LOST)
            {
                Assertions.assertEquals(expected[removed], shard.recoveryQuorumSize, message);
                Assertions.assertEquals(expected[removed], shard.slowQuorumSize, message);
            }
        }
    }

    /**
     * Nodes are hard removed one after the other, or several at once, and a coordinator may not know of the last ones yet
     */
    @Test
    void quorumsOverlapIfNodesAreHardRemoved()
    {
        for (int rf = 1; rf <= 6; ++rf)
        {
            for (int electorate = Shard.slowQuorumSize(rf); electorate <= rf; ++electorate)
            {
                for (int removedLast = 0; removedLast < 1 << rf; ++removedLast)
                {
                    Shard last = shardWithout(rf, electorate, removedLast);
                    if (last.hasLostQuorum())
                        continue;

                    int minFastQuorum = Math.min(last.simpleFastQuorumSize, Math.min(last.privilegedWithDepsFastQuorumSize, last.privilegedWithoutDepsFastQuorumSize));
                    assertOverlap(last, removedLast, all(electorate), minFastQuorum);
                    for (int removedFirst = 0; removedFirst < 1 << rf; ++removedFirst)
                    {
                        if ((removedFirst & ~removedLast) != 0)
                            continue;

                        Shard first = shardWithout(rf, electorate, removedFirst);
                        assertOverlap(last, removedLast, all(rf) & ~removedFirst, first.slowQuorumSize);
                        assertBootstrapIsSeen(last, removedLast, nodes(rf, first::countsForMinorityQuorum) & ~removedFirst, first.minorityQuorumSize());
                    }
                }
            }
        }
    }

    private static void assertOverlap(Shard shard, int removed, int nodes, int size)
    {
        for (int quorum : subsets(all(shard.rf) & ~removed, shard.slowQuorumSize))
        {
            for (int earlier : subsets(nodes, size))
                Assertions.assertTrue((quorum & earlier) != 0, () -> shard + ": " + Integer.toBinaryString(quorum) + ' ' + Integer.toBinaryString(earlier));
        }
    }

    /**
     * Before a node bootstraps from a minority quorum, this has applied all earlier transactions. The bootstrapping node
     * has them only as data and doesn't report them, so a quorum that contains any other node must contain one of these.
     */
    private static void assertBootstrapIsSeen(Shard shard, int removed, int applying, int size)
    {
        for (int bootstrapping = 1; bootstrapping < 1 << shard.rf; bootstrapping <<= 1)
        {
            for (int quorum : subsets(all(shard.rf) & ~removed, shard.slowQuorumSize))
            {
                if (quorum == bootstrapping)
                    continue;
                // otherwise the bootstrap can't finish
                Assertions.assertTrue(shard.rf == 1 || Integer.bitCount(applying & ~bootstrapping) >= size, shard::toString);
                for (int applied : subsets(applying & ~bootstrapping, size))
                    Assertions.assertTrue((quorum & applied) != 0, () -> shard + ": " + Integer.toBinaryString(quorum) + ' ' + Integer.toBinaryString(applied));
            }
        }
    }

    private static int nodes(int rf, Predicate<Node.Id> include)
    {
        int nodes = 0;
        for (int i = 0; i < rf; ++i)
        {
            if (include.test(id(i + 1)))
                nodes |= 1 << i;
        }
        return nodes;
    }

    private static int all(int count)
    {
        return (1 << count) - 1;
    }

    private static List<Integer> subsets(int nodes, int size)
    {
        List<Integer> result = new ArrayList<>();
        for (int subset = nodes; ; subset = (subset - 1) & nodes)
        {
            if (Integer.bitCount(subset) == size)
                result.add(subset);
            if (subset == 0)
                return result;
        }
    }

    // the nodes with the lowest ids are the electorate
    private static Shard shardWithout(int rf, int electorate, int removed)
    {
        SortedArrayList<Node.Id> ids = ids(all(rf));
        return Shard.create(IntKey.range(0, 100), ids, new HashSet<>(ids(all(electorate))), ids(removed), Shard.NO_FLAGS);
    }

    private static SortedArrayList<Node.Id> ids(int nodes)
    {
        List<Node.Id> ids = new ArrayList<>();
        for (int i = 0; nodes >> i != 0; ++i)
        {
            if ((nodes >> i & 1) == 1)
                ids.add(id(i + 1));
        }
        return SortedArrayList.ofSorted(ids.toArray(new Node.Id[0]));
    }

    @Test
    void minorityQuorumIfNodesAreHardRemoved()
    {
        // the minority quorum without any node hard removed, with one, two, ...
        assertMinorityQuorums(2, 1, 1);
        assertMinorityQuorums(3, 2, 1, 1);
        assertMinorityQuorums(4, 2, 2, 1, 1);
        assertMinorityQuorums(5, 3, 2, 2, 1, 1);
        assertMinorityQuorums(6, 3, 3, 2, 2, 1, 1);
        assertMinorityQuorums(7, 4, 3, 3, 2, 2, 1, 1);
    }

    private static void assertMinorityQuorums(int rf, int... expected)
    {
        for (int removed = 0; removed < expected.length; ++removed)
        {
            for (int electorate = Shard.slowQuorumSize(rf); electorate <= rf; ++electorate)
            {
                Shard shard = shard(rf, electorate, removed);
                String message = removed + " of " + rf + " removed, electorate " + electorate;
                Assertions.assertEquals(expected[removed], shard.minorityQuorumSize(), message);
                if (!shard.hasLostQuorum())
                    Assertions.assertTrue(expected[removed] + shard.slowQuorumSize > rf - removed, message);
            }
        }
    }

    // the nodes with the lowest ids are the electorate, those with the highest ones are removed
    private static Shard shard(int rf, int electorate, int removed)
    {
        Node.Id[] nodes = new Node.Id[rf];
        for (int i = 0; i < rf; ++i)
            nodes[i] = id(i + 1);
        SortedArrayList<Node.Id> ids = SortedArrayList.ofSorted(nodes);
        return Shard.create(IntKey.range(0, 100), ids, new HashSet<>(ids.subList(0, electorate)), SortedArrayList.ofSorted(ids.subList(rf - removed, rf).toArray(new Node.Id[0])), Shard.NO_FLAGS);
    }
}
