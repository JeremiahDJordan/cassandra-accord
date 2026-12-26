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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.agrona.collections.Int2ObjectHashMap;
import org.junit.jupiter.api.Test;

import accord.api.Journal;
import accord.api.MessageSink;
import accord.api.TopologyListener;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.durability.DurabilityLevel;
import accord.local.durability.DurabilityResult;
import accord.primitives.Ballot;
import accord.primitives.Deps;
import accord.primitives.FullRoute;
import accord.primitives.KeyDeps;
import accord.primitives.Range;
import accord.primitives.RangeDeps;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.TxnId;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.utils.SortedArrays.SortedArrayList;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.impl.IntKey.range;
import static accord.local.RedundantStatus.SomeStatus.LOCALLY_APPLIED_ONLY;
import static accord.local.RedundantStatus.SomeStatus.LOCALLY_WITNESSED_ONLY;
import static accord.local.RedundantStatus.SomeStatus.SHARD_APPLIED_ONLY;
import static accord.local.RedundantStatus.SomeStatus.UNREADY_ONLY;
import static accord.local.durability.DurabilityService.SyncLocal.KnownToSelf;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static accord.local.durability.DurabilityService.SyncRemote.Quorum;
import static accord.primitives.Timestamp.Flag.SHARD_BOUND;
import static accord.primitives.Txn.Kind.VisibilitySyncPoint;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Node 1 starts again and replays its topologies
 */
public class ReplayTopologyTest
{
    private static final Range RANGE = range(0, 100);
    private static final Range OTHER = range(100, 200);

    // the replicas change in the epochs 2 and 4
    private static final Topology[] TOPOLOGIES = {
        topology(1, replicas(RANGE, 1, 2, 3)),
        topology(2, replicas(RANGE, 1, 2, 3, 4)),
        topology(3, replicas(RANGE, 1, 2, 3, 4)),
        topology(4, replicas(RANGE, 1, 2, 3, 4, 5)),
        topology(5, replicas(RANGE, 1, 2, 3, 4, 5))
    };

    // the replicas of both ranges change in epoch 2
    private static final Topology[] TWO_RANGES = {
        topology(1, replicas(RANGE, 1, 2, 3), replicas(OTHER, 1, 2, 3)),
        topology(2, replicas(RANGE, 1, 2, 3, 4), replicas(OTHER, 1, 2, 3, 4))
    };

    private final List<Long> reported = new ArrayList<>();

    @Test
    public void nothingIsSynced()
    {
        replay(TxnId.NONE, TOPOLOGIES);
        assertEquals(List.of(1L), reported);
    }

    @Test
    public void earlierChangeIsSynced()
    {
        replay(syncPoint(2), TOPOLOGIES);
        assertEquals(List.of(1L, 2L, 3L), reported);
    }

    @Test
    public void everythingIsSynced()
    {
        replay(syncPoint(4), TOPOLOGIES);
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L), reported);
    }

    @Test
    public void bootstrapStartedInLaterEpoch()
    {
        Node node = replay(RedundantBefore.create(Ranges.of(RANGE), syncPoint(5), UNREADY_ONLY), TOPOLOGIES);
        assertEquals(List.of(1L), reported);
        sync(node, RANGE);
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L), reported);
    }

    /**
     * Both epochs wait for the same bound, the later one for more ranges
     */
    @Test
    public void bootstrapStartedAfterRangeIsAdded()
    {
        Topology[] topologies = { topology(1, replicas(RANGE, 1, 2, 3)),
                                  topology(2, replicas(RANGE, 1, 2, 3, 4), replicas(OTHER, 1, 2, 3)),
                                  topology(3, replicas(RANGE, 1, 2, 3, 4, 5), replicas(OTHER, 1, 2, 3, 4)) };
        Node node = replay(RedundantBefore.create(Ranges.of(RANGE, OTHER), syncPoint(3), UNREADY_ONLY), topologies);
        assertEquals(List.of(1L), reported);
        sync(node, RANGE);
        assertEquals(List.of(1L), reported);
        sync(node, OTHER);
        assertEquals(List.of(1L, 2L, 3L), reported);
    }

    @Test
    public void oneOfTwoRangesIsSynced()
    {
        replay(syncPoint(2), TWO_RANGES);
        assertEquals(List.of(1L), reported);
    }

    @Test
    public void rangeIsAddedLater()
    {
        replay(TxnId.NONE, topology(1, replicas(RANGE, 1, 2, 3)), topology(2, replicas(RANGE, 1, 2, 3), replicas(OTHER, 1, 2, 3)));
        assertEquals(List.of(1L, 2L), reported);
    }

    @Test
    public void rangeNoLongerExists()
    {
        replay(syncPoint(2), TWO_RANGES[0], TWO_RANGES[1], topology(3, replicas(RANGE, 1, 2, 3, 4)));
        assertEquals(List.of(1L, 2L, 3L), reported);
    }

    @Test
    public void rangeIsDroppedAfterReplay()
    {
        Node node = replay(syncPoint(2), TWO_RANGES);
        node.topology().reportTopology(topology(3, replicas(RANGE, 1, 2, 3, 4)));
        assertEquals(List.of(1L, 2L, 3L), reported);
    }

    @Test
    public void rangeHasMovedToAnotherNode()
    {
        Node node = replay(syncPoint(2), TWO_RANGES[0], TWO_RANGES[1], topology(3, replicas(RANGE, 1, 2, 3, 4), replicas(OTHER, 2, 3, 4)));
        // epoch 2 isn't retired, so node 1 has to wait until it has registered the dependencies of the sync point
        agree(node, OTHER);
        assertEquals(List.of(1L), reported);
        sync(node, OTHER);
        assertEquals(List.of(1L, 2L, 3L), reported);
    }

    @Test
    public void rangeHasMovedAndEpochIsRetired()
    {
        Node node = replay(syncPoint(2), TWO_RANGES[0], TWO_RANGES[1], topology(3, replicas(RANGE, 1, 2, 3, 4), replicas(OTHER, 2, 3, 4)));
        node.topology().onEpochRetired(Ranges.of(OTHER), 2);
        assertEquals(List.of(1L), reported);
        agree(node, OTHER);
        assertEquals(List.of(1L, 2L, 3L), reported);
    }

    /**
     * A sync point has a bound of epoch 2 as dependency. That can come from a replica that has rebootstrapped, so node 1
     * has only synced if it knows that all replicas have applied it.
     */
    @Test
    public void syncPointDependsOnBound()
    {
        replay(RedundantBefore.EMPTY, ReplayTopologyTest::acceptSyncPointWithBound, TOPOLOGIES[0], TOPOLOGIES[1]);
        assertEquals(List.of(1L), reported);
    }

    @Test
    public void syncPointDependsOnBoundThatAllHaveApplied()
    {
        RedundantBefore applied = RedundantBefore.merge(RedundantBefore.create(Ranges.of(RANGE), syncPoint(2), SHARD_APPLIED_ONLY),
                                                        RedundantBefore.create(Ranges.of(RANGE), syncPoint(2), LOCALLY_APPLIED_ONLY));
        replay(applied, ReplayTopologyTest::acceptSyncPointWithBound, TOPOLOGIES[0], TOPOLOGIES[1]);
        assertEquals(List.of(1L, 2L), reported);
    }

    /**
     * Node 1 learns that the others have retired the epoch before it gets the next one
     */
    @Test
    public void epochOfOwnedRangeIsRetired()
    {
        Node node = replay(TxnId.NONE, TOPOLOGIES[0], TOPOLOGIES[1]);
        node.topology().onEpochRetired(Ranges.of(RANGE), 2);
        agree(node, RANGE);
        assertEquals(List.of(1L), reported);
    }

    /**
     * The bound comes from another sync point than the one that node 1 waits for
     */
    @Test
    public void rangeIsWitnessedAfterReplay()
    {
        Node node = replay(TxnId.NONE, TOPOLOGIES[0], TOPOLOGIES[1]);
        node.commandStores().forAllUnsafe(store -> witness(store, syncPoint(2)));
        assertEquals(List.of(1L), reported);
        agree(node, RANGE);
        assertEquals(List.of(1L, 2L), reported);
    }

    private static void witness(CommandStore store, TxnId bound)
    {
        store.unsafeSetRedundantBefore(RedundantBefore.merge(store.unsafeGetRedundantBefore(), RedundantBefore.create(Ranges.of(RANGE), bound, LOCALLY_WITNESSED_ONLY)));
    }

    private static void acceptSyncPointWithBound(CommandStore store)
    {
        TxnId syncId = syncPoint(3);
        FullRoute<?> route = Ranges.of(RANGE).toRoute(RANGE.end());
        Deps deps = new Deps(KeyDeps.NONE, RangeDeps.of(Map.of(syncPoint(2).addFlag(SHARD_BOUND), Ranges.of(RANGE))));
        store.execute(ExecutionContext.unsequenced(syncId, "Accept"), safeStore -> CheckedCommands.accept(safeStore, syncId, Ballot.ZERO, route, syncId, deps.intersecting(route)));
    }

    private static Shard replicas(Range range, int... nodes)
    {
        return shard(range, idList(nodes), idSet(nodes));
    }

    private static TxnId syncPoint(long epoch)
    {
        return new TxnId(epoch, 1, VisibilitySyncPoint, Domain.Range, id(2));
    }

    private Node replay(TxnId witnessedBefore, Topology... topologies)
    {
        return replay(RedundantBefore.create(Ranges.of(RANGE), witnessedBefore, LOCALLY_WITNESSED_ONLY), topologies);
    }

    private Node replay(RedundantBefore redundantBefore, Topology... topologies)
    {
        return replay(redundantBefore, store -> {}, topologies);
    }

    private Node replay(RedundantBefore redundantBefore, Consumer<CommandStore> beforeStop, Topology... topologies)
    {
        MockCluster.Clock clock = new MockCluster.Clock(0);
        Node node = createNode(id(1), Topology.EMPTY, new MessageSink.NoOpSink(), clock, new TestAgent(clock));
        CommandStores.RangesForEpoch ranges = new CommandStores.RangesForEpoch(1, topologies[0].ranges());
        for (int i = 1; i < topologies.length; i++)
        {
            Ranges local = topologies[i].forNode(id(1)).ranges();
            if (!local.equals(ranges.currentRanges()))
                ranges = ranges.withRanges(topologies[i].epoch(), local);
        }
        Int2ObjectHashMap<CommandStores.RangesForEpoch> stores = new Int2ObjectHashMap<>();
        stores.put(0, ranges);
        node.commandStores().initializeTopologyUnsafe(new Journal.TopologyUpdate(stores, topologies[topologies.length - 1], CommandStores.PreviouslyOwned.EMPTY));
        node.commandStores().forAllUnsafe(store -> store.unsafeSetRedundantBefore(RedundantBefore.merge(store.unsafeGetRedundantBefore(), redundantBefore)));
        node.commandStores().forAllUnsafe(beforeStop);

        node.topology().addListener(new TopologyListener()
        {
            @Override
            public void onReadyToCoordinate(Topology topology)
            {
                reported.add(topology.epoch());
            }
        });
        node.unsafeSetReplaying(true);
        for (Topology topology : topologies)
            node.topology().reportTopology(topology);
        node.unsafeSetReplaying(false);
        return node;
    }

    private static void agree(Node node, Range range)
    {
        DurabilityLevel level = new DurabilityLevel(KnownToSelf, Quorum, UnknownReadable, null);
        node.durability().report(new DurabilityResult(syncPoint(4), Ranges.of(range), level, SortedArrayList.empty(), SortedArrayList.empty(), null));
    }

    private static void sync(Node node, Range range)
    {
        node.commandStores().forAllUnsafe(store -> store.execute((ExecutionContext.Empty) () -> "Sync", safeStore -> store.markVisible(safeStore, syncPoint(6), Ranges.of(range))));
    }
}
