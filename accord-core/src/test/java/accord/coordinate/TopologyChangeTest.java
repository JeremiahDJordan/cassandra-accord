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

import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockStore;
import accord.impl.mock.MockTopologyService;
import accord.local.BootstrapReason;
import accord.local.Command;
import accord.local.Node;
import accord.local.SafeCommand;
import accord.local.StoreParticipants;
import accord.messages.Apply;
import accord.messages.Await;
import accord.messages.CheckStatus;
import accord.messages.Commit;
import accord.messages.GetMaxConflict;
import accord.messages.InformDurable;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.messages.Request;
import accord.primitives.*;
import accord.topology.EpochReady;
import accord.topology.Topology;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncChainUtils;
import accord.utils.async.AsyncResult;

import com.google.common.base.Predicates;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.Predicate;

import static accord.Utils.*;
import static accord.api.ProgressLog.BlockedUntil.HasDecidedExecuteAt;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.Routables.Slice.Minimal;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.primitives.Txn.Kind.Write;

import static accord.utils.async.AsyncChainUtils.getUninterruptibly;

public class TopologyChangeTest
{
    @Test
    void disjointElectorate() throws Throwable
    {
        Keys keys = keys(150);
        Range range = range(100, 200);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2)));
        Topology topology2 = topology(2, shard(range, idList(3, 4, 5), idSet(4, 5)));
        LongFunction<Topology> fetchTopology = (epoch) -> {
            Assertions.assertEquals(2, epoch);
            return topology2;
        };
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(5)
                                              .topology(topology1)
                                              .setFetchTopology(fetchTopology)
                                              .build())
        {
            for (Node node : cluster)
                ((TestAgent) node.agent()).durabilityRetryDelayMillis = 100;

            Node node1 = cluster.get(1);
            TxnId txnId1 = node1.nextTxnIdWithDefaultFlags(keys, Write, Key);
            Txn txn1 = writeTxn(keys);
            getUninterruptibly(node1.coordinate(txnId1, txn1));

            getUninterruptibly(node1.commandStores().forEach("Test", txnId1, keys.toParticipants(), 1, 1, safeStore -> {
                StoreParticipants participants = StoreParticipants.read(safeStore, keys.toParticipants(), txnId1);
                Command command = safeStore.get(txnId1, participants).current();
                Assertions.assertTrue(command.partialDeps().isEmpty());
            }));

            // A visibility sync point can carry the dependency on the first write.
            Set<TxnId> witnesses = ConcurrentHashMap.newKeySet();
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), Predicates.alwaysTrue(), message -> {
                if (message instanceof Apply)
                {
                    Apply apply = (Apply) message;
                    if (apply.txnId.is(Txn.Kind.VisibilitySyncPoint) && apply.deps().contains(txnId1))
                        witnesses.add(apply.txnId);
                }
                return false;
            });

            for (Node node : cluster.nodes(4, 5))
            {
                getUninterruptibly(node.topology().await(2, null), 30, TimeUnit.SECONDS);
                getUninterruptibly(node.topology().active().epochReady(2).coordinate, 30, TimeUnit.SECONDS);
            }

            Node node4 = cluster.get(4);
            TxnId txnId2 = node4.nextTxnIdWithDefaultFlags(2, cluster.get(5).uniqueNow(), keys, Write, Key, TxnId.Cardinality.Any);
            Txn txn2 = writeTxn(keys);
            getUninterruptibly(node4.coordinate(txnId2, txn2));

            for (Node node : cluster.nodes(4, 5))
            {
                spinUntilSuccess(() -> getUninterruptibly(node.commandStores().forEach("Test", txnId2, keys.toParticipants(), 2, 2, safeStore -> {
                    SafeCommand safeCommand = safeStore.ifInitialised(txnId2);
                    Assertions.assertNotNull(safeCommand);
                    Command command = safeCommand.current();
                    Assertions.assertTrue(command.saveStatus().hasBeen(Status.Stable), () -> command.saveStatus().toString());
                    PartialDeps deps = command.partialDeps();
                    Assertions.assertNotNull(deps);
                    Assertions.assertTrue(deps.contains(txnId1) || deps.txnIds().stream().anyMatch(witnesses::contains), deps::toString);
                })));
            }
        }
    }

    private static boolean isForExclSyncPoint(Message message)
    {
        if (!(message instanceof Request))
            return false;

        TxnId txnId = ((Request) message).primaryTxnId();
        return txnId != null && txnId.is(ExclusiveSyncPoint);
    }

    private static void assertEpochRejection(Node node, Keys keys, long epoch, boolean rejectionExpected)
    {
        RoutingKeys participants = keys.toParticipants();
        try
        {
            if (node.epoch() < epoch)
                throw new AssertionError(String.format("node[%s] epoch %s is less than check epoch %s", node.id(), node.epoch(), epoch));

            getUninterruptibly(node.commandStores().forEach("Test", participants, 1, node.epoch(), safeStore -> {
                boolean rejected = safeStore.commandStore().isRejectedIfNotPreAccepted(TxnId.minForEpoch(epoch), participants);
                if (rejected != rejectionExpected)
                {
                    String msg = String.format("Epoch %s %s rejected on node %s and a rejection %s expected",
                                               epoch,
                                               rejected? "was" : "was not",
                                               node.id(),
                                               rejectionExpected? "was" : "was not");
                    throw new AssertionError(msg);
                }
            }));
        }
        catch (Throwable e)
        {
            throw new RuntimeException(e);
        }
    }

    private static <V> V getUncheckedTimeout(AsyncResult<V> result, long timeout, TimeUnit unit)
    {
        return getUncheckedTimeout(result.chain(), timeout, unit);
    }

    private static <V> V getUncheckedTimeout(AsyncChain<V> chain, long timeout, TimeUnit unit)
    {
        try
        {
            return AsyncChainUtils.getUninterruptibly(chain, timeout, unit);
        }
        catch (ExecutionException | TimeoutException e)
        {
            throw new RuntimeException(e);
        }
    }

    /**
     * Confirm that a new node won't start coordinating before it's applied its own bootstrap exclusiveSync point
     */
    @Test
    void lateBarrierTest() throws Throwable
    {
        Keys keys = keys(150);
        Range range = range(100, 200);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2)));
        Topology topology2 = topology(2, shard(range, idList(2, 3, 4), idSet(2, 3)));
        Topology topology3 = topology(3, shard(range, idList(3, 4, 5), idSet(3, 4)));
        try (MockCluster cluster = MockCluster.builder()
                .nodes(5)
                .topology(topology1)
                .build())
        {
            for (Node node : cluster)
                ((TestAgent) node.agent()).durabilityRetryDelayMillis = 100;
            cluster.nodes(1, 2, 3).forEach(node -> assertEpochRejection(node, keys, 1, false));
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), to -> id(4).equals(to), message -> message instanceof PreAccept && isForExclSyncPoint(message));

            cluster.nodes(1, 2, 3, 4, 5).forEach(node -> node.topology().reportTopology(topology2));
            cluster.nodes(4).forEach(node -> {
                getUncheckedTimeout(node.topology().await(2, null), 5, TimeUnit.SECONDS);
                MockTopologyService topologyService = (MockTopologyService) node.topology().topologyService();
                getUncheckedTimeout(topologyService.ackFor(2).coordinate, 5, TimeUnit.SECONDS);
                assertEpochRejection(node, keys, 1, true);
            });

            cluster.nodes(2, 3).forEach(node -> {
                MockTopologyService topologyService = (MockTopologyService) node.topology().topologyService();
                getUncheckedTimeout(topologyService.ackFor(2).coordinate, 5, TimeUnit.SECONDS);
                assertEpochRejection(node, keys, 1, true);
            });

            Node node4 = cluster.get(4);
            TxnId epoch2txnId = node4.nextTxnIdWithDefaultFlags(keys, Write, Key);
            Assertions.assertEquals(2, epoch2txnId.epoch());

            cluster.nodes(1, 2, 3, 4, 5).forEach(node -> node.topology().reportTopology(topology3));
            cluster.nodes(2, 3).forEach(node -> {
                MockTopologyService topologyService = (MockTopologyService) node.topology().topologyService();
                getUncheckedTimeout(topologyService.ackFor(3).coordinate, 5, TimeUnit.SECONDS);
                assertEpochRejection(node, keys, 2, true);
            });

            cluster.nodes(4).forEach(node -> {
                MockTopologyService topologyService = (MockTopologyService) node.topology().topologyService();
                getUncheckedTimeout(topologyService.ackFor(3).coordinate, 5, TimeUnit.SECONDS);
                assertEpochRejection(node, keys, 1, true);
                assertEpochRejection(node, keys, 2, true);
            });

            // A transaction from the previous epoch should be rejected.
            try
            {
                AsyncChainUtils.getUninterruptibly(node4.coordinate(epoch2txnId, writeTxn(keys)), 5, TimeUnit.SECONDS);
                Assertions.fail("Expected to be invalidated");
            }
            catch (ExecutionException e)
            {
                Throwable cause = e.getCause();
                Assertions.assertTrue(cause instanceof Invalidated || cause instanceof Preempted, "Expected failure to be txn invalidation");
            }
        }
    }

    @Test
    void bootstrapGoesOnWithoutRemovedRange() throws Throwable
    {
        Range kept = range(100, 200), removed = range(200, 300);
        assertBootstrapCompletes(kept, removed, topology(3, shard(kept, idList(2, 3, 4), idSet(2, 3, 4))));
    }

    @Test
    void bootstrapCompletesIfAllRangesAreRemoved() throws Throwable
    {
        assertBootstrapCompletes(range(100, 200), range(200, 300), topology(3, shard(range(300, 400), idList(1, 2, 3), idSet(1, 2, 3))));
    }

    @Test
    void rebootstrapCompletesIfAllRangesAreRemoved() throws Throwable
    {
        Topology topology1 = topology(1, shard(range(100, 200), idList(2, 3, 4), idSet(2, 3, 4)));
        Topology topology2 = topology(2, shard(range(300, 400), idList(1, 2, 3), idSet(1, 2, 3)));
        assertBootstrapCompletes(topology1, cluster -> cluster.get(4).commandStores().rebootstrap(cluster.get(4), BootstrapReason.LOG_INCOMPLETE), topology2);
    }

    /**
     * Node 4 gains the ranges
     */
    private static void assertBootstrapCompletes(Range range1, Range range2, Topology topology3) throws Throwable
    {
        Topology topology1 = topology(1, shard(range1, idList(1, 2, 3), idSet(1, 2, 3)), shard(range2, idList(1, 2, 3), idSet(1, 2, 3)));
        Topology topology2 = topology(2, shard(range1, idList(2, 3, 4), idSet(2, 3, 4)), shard(range2, idList(2, 3, 4), idSet(2, 3, 4)));
        assertBootstrapCompletes(topology1, cluster -> {
            cluster.forEach(node -> node.topology().reportTopology(topology2));
            Node node4 = cluster.get(4);
            getUncheckedTimeout(node4.topology().await(2, null), 5, TimeUnit.SECONDS);
            return node4.topology().active().epochReady(2);
        }, topology2, topology3);
    }

    /**
     * The topology changes before the replicas answer node 4's question for the max conflict
     */
    private static void assertBootstrapCompletes(Topology initial, Function<MockCluster, EpochReady> bootstrap, Topology... changes) throws Throwable
    {
        Topology next = changes[changes.length - 1];
        CountDownLatch failed = new CountDownLatch(1);
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(4)
                                              .topology(initial)
                                              .setFetchTopology(epoch -> changes[Math.toIntExact(epoch - initial.epoch() - 1)])
                                              .agent(time -> new TestAgent(time)
                                              {
                                                  @Override
                                                  public void onFailedBootstrap(int attempt, String phase, Ranges ranges, Runnable retry, Runnable fail, Throwable failure)
                                                  {
                                                      failed.countDown();
                                                      CompletableFuture.delayedExecutor(100, TimeUnit.MILLISECONDS).execute(retry);
                                                  }
                                              })
                                              .build())
        {
            for (Node node : cluster)
                ((TestAgent) node.agent()).durabilityRetryDelayMillis = 100;

            cluster.networkFilter.addFilter(id(4)::equals, Predicates.alwaysTrue(), message -> message instanceof GetMaxConflict);
            EpochReady ready = bootstrap.apply(cluster);
            Assertions.assertTrue(failed.await(10, TimeUnit.SECONDS));

            cluster.forEach(node -> node.topology().reportTopology(next));
            cluster.networkFilter.clear();
            getUncheckedTimeout(ready.coordinate, 20, TimeUnit.SECONDS);
            getUncheckedTimeout(ready.reads, 20, TimeUnit.SECONDS);
        }
    }

    /**
     * bootstrapping nodes should not be able to coordinate if their bootstrap sync points don't reach a quorum
     */
    @Test
    void lostBarrierTest() throws Throwable
    {
        Keys keys = keys(150);
        Range range = range(100, 200);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2)));
        Topology topology2 = topology(2, shard(range, idList(2, 3, 4), idSet(2, 3)));
        try (MockCluster cluster = MockCluster.builder()
                .nodes(4)
                .topology(topology1)
                .build())
        {
            cluster.nodes(1, 2, 3).forEach(node -> assertEpochRejection(node, keys, 1, false));
            CountDownLatch dropped = new CountDownLatch(1);
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), Predicates.alwaysTrue(), message -> {
                if (!isForExclSyncPoint(message))
                    return false;

                if (((Request) message).primaryTxnId().node.equals(id(4)))
                    dropped.countDown();
                return true;
            });

            cluster.nodes(1, 2, 3, 4).forEach(node -> node.topology().reportTopology(topology2));
            Node node = cluster.get(4);
            getUncheckedTimeout(node.topology().await(2, null), 5, TimeUnit.SECONDS);
            Assertions.assertTrue(dropped.await(5, TimeUnit.SECONDS), "No bootstrap sync point from node 4");
            MockTopologyService topologyService = (MockTopologyService) node.topology().topologyService();
            Assertions.assertThrows(TimeoutException.class,
                                    () -> getUninterruptibly(topologyService.ackFor(2).coordinate, 5, TimeUnit.SECONDS));
        }
    }

    /**
     * A replica that was asked to pre-accept a sync point as the owner of an earlier epoch must learn that it was invalidated
     */
    @Test
    void earlierOwnerLearnsOfInvalidation() throws Throwable
    {
        Range range = range(100, 200);
        Ranges ranges = Ranges.single(range);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        Topology topology2 = topology(2, shard(range, idList(1, 3, 4), idSet(1, 3, 4)));
        try (MockCluster cluster = MockCluster.builder()
                .nodes(4)
                .topology(topology1)
                .build())
        {
            // no sync point is decided, so that epoch 1 stays open
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), Predicates.alwaysTrue(), message -> !(message instanceof PreAccept) && message instanceof Request);
            cluster.nodes(1, 2, 3, 4).forEach(node -> node.topology().reportTopology(topology2));

            Node node1 = cluster.get(1);
            TxnId txnId = new TxnId(2, node1.now(), 0, ExclusiveSyncPoint, Routable.Domain.Range, node1.id());
            TxnId laterTxnId = new TxnId(2, txnId.hlc() + 1000, 0, ExclusiveSyncPoint, Routable.Domain.Range, node1.id());
            Assertions.assertThrows(ExecutionException.class, () -> getUninterruptibly(CoordinateSyncPoint.exclusive(node1, laterTxnId, ranges)));

            cluster.networkFilter.clear();
            ExecutionException failure = Assertions.assertThrows(ExecutionException.class, () -> getUninterruptibly(CoordinateSyncPoint.exclusive(node1, txnId, ranges)));
            Assertions.assertEquals(Invalidated.class, failure.getCause().getClass());

            for (Node node : cluster)
            {
                spinUntilSuccess(() -> getUninterruptibly(node.commandStores().forEach("Test", txnId, ranges, 1, 2, safeStore -> {
                    SafeCommand safeCommand = safeStore.ifInitialised(txnId);
                    Assertions.assertNotNull(safeCommand);
                    Assertions.assertEquals(SaveStatus.Invalidated, safeCommand.current().saveStatus());
                })));
            }
        }
    }

    /**
     * As above, but the invalidation gets lost, and the others don't know the outcome any more. The replica doesn't need it once
     * it has applied a sync point of the epoch in which it has lost the range.
     */
    @Test
    void earlierOwnerForgetsUndecided() throws Throwable
    {
        Range kept = range(0, 100), range = range(100, 200);
        Ranges ranges = Ranges.single(range);
        Topology topology1 = topology(1, shard(kept, idList(1, 2, 3), idSet(1, 2, 3)), shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        Topology topology2 = topology(2, shard(kept, idList(1, 2, 3), idSet(1, 2, 3)), shard(range, idList(1, 3, 4), idSet(1, 3, 4)));
        try (MockCluster cluster = MockCluster.builder()
                .nodes(4)
                .topology(topology1)
                .build())
        {
            Predicate<Message> notPreAccept = message -> !(message instanceof PreAccept) && message instanceof Request;
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), Predicates.alwaysTrue(), notPreAccept);
            cluster.nodes(1, 2, 3, 4).forEach(node -> node.topology().reportTopology(topology2));

            Node node1 = cluster.get(1), node2 = cluster.get(2);
            TxnId txnId = new TxnId(2, node1.now(), 0, ExclusiveSyncPoint, Routable.Domain.Range, node1.id());
            TxnId laterTxnId = new TxnId(2, txnId.hlc() + 1000, 0, ExclusiveSyncPoint, Routable.Domain.Range, node1.id());
            Assertions.assertThrows(ExecutionException.class, () -> getUninterruptibly(CoordinateSyncPoint.exclusive(node1, laterTxnId, ranges)));

            cluster.networkFilter.clear();
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), id(2)::equals, message -> message instanceof Commit.Invalidate && ((Commit.Invalidate) message).txnId.equals(txnId));
            Assertions.assertThrows(ExecutionException.class, () -> getUninterruptibly(CoordinateSyncPoint.exclusive(node1, txnId, ranges)));
            Assertions.assertEquals(SaveStatus.PreAccepted, saveStatus(node2, txnId, ranges));

            // node 2 isn't asked, so that the sync point doesn't depend on the undecided one
            TxnId syncId = new TxnId(2, txnId.hlc() + 2000, 0, ExclusiveSyncPoint, Routable.Domain.Range, node1.id());
            cluster.networkFilter.addFilter(Predicates.alwaysTrue(), id(2)::equals, message -> message instanceof PreAccept && ((PreAccept) message).txnId.equals(syncId));
            SyncPoint syncPoint = getUninterruptibly(CoordinateSyncPoint.exclusive(node1, syncId, ranges));
            ExecuteSyncPoint.coordinate(node1, syncPoint, 1);
            spinUntilSuccess(() -> Assertions.assertTrue(saveStatus(node2, syncId, ranges).hasBeen(Status.Applied)));

            // node 2 only knows this one as a dependency on the lost range, but it is also for the one that node 2 still owns
            TxnId unknownId = new TxnId(2, txnId.hlc() + 1500, 0, ExclusiveSyncPoint, Routable.Domain.Range, node1.id());
            cluster.networkFilter.addFilter(id(2)::equals, Predicates.alwaysTrue(), message -> message instanceof CheckStatus || message instanceof Await);
            for (TxnId waitingOn : List.of(txnId, unknownId))
            {
                getUninterruptibly(node2.commandStores().forEach("Test", waitingOn, ranges, 1, 2, safeStore -> {
                    Ranges local = ranges.slice(safeStore.ranges().all(), Minimal);
                    SafeCommand safeCommand = safeStore.get(waitingOn, StoreParticipants.notAccept(safeStore, local, waitingOn));
                    if (safeCommand.current().saveStatus().compareTo(HasDecidedExecuteAt.unblockedFrom) < 0)
                        safeStore.progressLog().waiting(HasDecidedExecuteAt, safeStore, safeCommand, null, local, null);
                }));
            }
            // a store may already have asked for the outcome before that, and then knows it
            spinUntilSuccess(() -> Assertions.assertTrue(Set.of(SaveStatus.Vestigial, SaveStatus.Invalidated).containsAll(saveStatuses(node2, txnId, ranges))));
            Thread.sleep(2000);
            Assertions.assertEquals(SaveStatus.NotDefined, saveStatus(node2, unknownId, ranges));
        }
    }

    private static SaveStatus saveStatus(Node node, TxnId txnId, Ranges ranges) throws ExecutionException
    {
        Set<SaveStatus> result = saveStatuses(node, txnId, ranges);
        Assertions.assertEquals(1, result.size(), result::toString);
        return result.iterator().next();
    }

    private static Set<SaveStatus> saveStatuses(Node node, TxnId txnId, Ranges ranges) throws ExecutionException
    {
        Set<SaveStatus> result = ConcurrentHashMap.newKeySet();
        getUninterruptibly(node.commandStores().forEach("Test", txnId, ranges, 1, 2, safeStore -> {
            SafeCommand safeCommand = safeStore.ifInitialised(txnId);
            result.add(safeCommand == null ? SaveStatus.Uninitialised : safeCommand.current().saveStatus());
        }));
        return result;
    }

    /**
     * Only the coordinator of the write knows its epoch. The others have a conflict with a lower epoch but a higher hlc on
     * another key of the later transaction.
     */
    @Test
    void transactionExecutesAfterFinishedWriteOfNextEpoch() throws Throwable
    {
        Range range = range(100, 200);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        Topology topology2 = topology(2, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(3)
                                              .topology(topology1)
                                              .setFetchTopology(epoch -> topology2)
                                              .build())
        {
            Node node1 = cluster.get(1), node2 = cluster.get(2), node3 = cluster.get(3);
            long hlc = node1.now();
            Keys keys = keys(101, 102);
            getUninterruptibly(node2.coordinate(new TxnId(1, hlc + 2000, 0, Write, Key, node2.id()), writeTxn(keys(101))));

            node1.topology().reportTopology(topology2);
            TxnId writeId = new TxnId(2, hlc + 1000, 0, Write, Key, node1.id());
            getUninterruptibly(node1.coordinate(writeId, writeTxn(keys(102))));
            Assertions.assertEquals(1, node2.epoch());
            Assertions.assertEquals(1, node3.epoch());

            TxnId laterId = new TxnId(1, hlc + 3000, 0, Write, Key, node2.id());
            cluster.networkFilter.addFilter(id(2)::equals, id(1)::equals, message -> message instanceof PreAccept && ((PreAccept) message).txnId.equals(laterId));
            getUncheckedTimeout(node2.coordinate(laterId, writeTxn(keys)), 10, TimeUnit.SECONDS);
            getUninterruptibly(node2.commandStores().forEach("Test", laterId, keys.toParticipants(), 1, 2, safeStore -> {
                Timestamp executeAt = safeStore.ifInitialised(laterId).current().executeAt();
                Assertions.assertTrue(executeAt.compareTo(writeId) > 0, executeAt::toString);
            }));
        }
    }

    /**
     * The sync point of a bootstrap is in a later epoch than the data it fetches, but can have a lower hlc
     */
    @Test
    void bootstrapKeepsHlcOfEarlierEpoch() throws Throwable
    {
        Range range = range(100, 200);
        Keys keys = keys(150);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        Topology topology2 = topology(2, shard(range, idList(2, 3, 4), idSet(2, 3, 4)));
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(4)
                                              .topology(topology1)
                                              .setFetchTopology(epoch -> topology2)
                                              .build())
        {
            Node node4 = cluster.get(4);
            Timestamp maxApplied = Timestamp.fromValues(1, node4.now() + 1_000_000, id(2));
            ((MockStore) node4.commandStores().dataStore()).maxApplied = maxApplied;
            cluster.nodes(1, 2, 3, 4).forEach(node -> node.topology().reportTopology(topology2));
            // a sync point that collides with another one is tried again after a minute
            spinUntilSuccess(() -> getUninterruptibly(node4.commandStores().forEach("Test", TxnId.NONE, keys.toParticipants(), 2, 2, safeStore -> {
                Timestamp maxConflict = safeStore.commandStore().maxConflict(TxnId.NONE, keys);
                Assertions.assertTrue(maxConflict.hlc() >= maxApplied.hlc(), maxConflict::toString);
            })), 90);
        }
    }

    /**
     * Only the coordinator of the write knows its epoch, and it doesn't answer
     */
    @Test
    void maxConflictWaitsForItsEpoch() throws Throwable
    {
        Range range = range(100, 200);
        Keys keys = keys(150);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        Topology topology2 = topology(2, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(3)
                                              .topology(topology1)
                                              .setFetchTopology(epoch -> topology2)
                                              .build())
        {
            Node node1 = cluster.get(1), node2 = cluster.get(2);
            node1.topology().reportTopology(topology2);
            // this would tell the others of the epoch
            cluster.networkFilter.addFilter(id(1)::equals, to -> !id(1).equals(to), message -> message instanceof InformDurable);
            TxnId writeId = new TxnId(2, node1.now(), 0, Write, Key, node1.id());
            getUninterruptibly(node1.coordinate(writeId, writeTxn(keys)));
            Assertions.assertEquals(1, node2.epoch());

            cluster.networkFilter.isolate(id(1));
            Timestamp maxConflict = getUncheckedTimeout(CoordinateMaxConflict.maxConflict(node2, keys.toParticipants()), 10, TimeUnit.SECONDS);
            Assertions.assertEquals(2, maxConflict.epoch());
            Assertions.assertEquals(2, node2.epoch());
        }
    }
}
