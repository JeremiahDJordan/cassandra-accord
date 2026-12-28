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

import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.MessageSink;
import accord.api.TopologyService;
import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockTopologyService;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.RoutingKeys;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.utils.BTreeReducingRangeMap;
import accord.utils.ThreadPoolScheduler;
import accord.utils.async.AsyncChainUtils;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.impl.IntKey.range;
import static accord.primitives.Status.Durability.HasOutcome.None;
import static accord.primitives.Status.Durability.HasOutcome.Universal;
import static accord.utils.Property.qt;

public class DurableBeforeTest extends AbstractDurableBeforeTest
{
    @Test
    public void test()
    {
        super.test();
    }

    @Test
    public void savingOneRangeAgainKeepsOthers() throws Exception
    {
        Range first = range(0, 100), second = range(100, 200);
        MockCluster.Clock clock = new MockCluster.Clock(100);
        Node node = createNode(id(1), topology(1, shard(first, idList(1)), shard(second, idList(1))), new MessageSink.NoOpSink(), clock, new TestAgent(clock));
        try
        {
            markDurable(node, first, 1);
            markDurable(node, second, 1);
            markDurable(node, first, 1);
            Assertions.assertEquals(Universal, node.durableBefore().min(txnId(1, 1), Ranges.of(second)));
        }
        finally
        {
            ((ThreadPoolScheduler) node.scheduler()).stop();
            node.shutdown();
        }
    }

    @Test
    public void removedRangeDoesNotHoldBackMinimum() throws Exception
    {
        Range live = range(0, 100), dropped = range(100, 200), added = range(200, 300);
        MockCluster.Clock clock = new MockCluster.Clock(100);
        AtomicBoolean isDropped = new AtomicBoolean();
        TopologyService topologies = new MockTopologyService(ignore -> null, topology(1, shard(live, idList(1)), shard(dropped, idList(1))))
        {
            @Override
            public boolean isRemoved(Range range, long epoch)
            {
                return isDropped.get() && range.equals(dropped);
            }
        };
        Node node = createNode(id(1), topologies, new MessageSink.NoOpSink(), clock, new TestAgent(clock), null);
        try
        {
            markDurable(node, dropped, 1);
            node.topology().reportTopology(topology(2, shard(live, idList(1))));
            markDurable(node, live, 2);
            // the epochs may no longer have a range whose transactions are still needed
            node.topology().onEpochRetired(Ranges.of(live, dropped), 1);
            markDurable(node, live, 2);
            Assertions.assertEquals(None, node.durableBefore().min(txnId(2, 1)));

            isDropped.set(true);
            markDurable(node, live, 2);
            markDurable(node, live, 2);
            Assertions.assertEquals(Universal, node.durableBefore().min(txnId(2, 1)));
            // the range has the bound itself, so the minimum is the same after a restart
            Assertions.assertEquals(Universal, node.durableBefore().min(txnId(2, 1), Ranges.of(dropped)));

            // a new range counts at once
            node.topology().reportTopology(topology(3, shard(live, idList(1)), shard(added, idList(1))));
            markDurable(node, live, 3);
            Assertions.assertEquals(Universal, node.durableBefore().min(txnId(2, 1)));
            Assertions.assertEquals(None, node.durableBefore().min(txnId(3, 1)));
        }
        finally
        {
            ((ThreadPoolScheduler) node.scheduler()).stop();
            node.shutdown();
        }
    }

    private static void markDurable(Node node, Range range, long epoch) throws Exception
    {
        TxnId bound = new TxnId(epoch, 10, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, id(1));
        AsyncChainUtils.getUninterruptibly(node.markDurable(Ranges.of(range), bound, bound));
    }

    private static TxnId txnId(long epoch, long hlc)
    {
        return new TxnId(epoch, hlc, Txn.Kind.Write, Routable.Domain.Range, id(1));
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
