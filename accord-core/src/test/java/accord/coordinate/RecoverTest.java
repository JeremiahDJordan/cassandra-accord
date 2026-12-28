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

import accord.api.Result;
import accord.api.RoutingKey;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockStore;
import accord.local.*;
import accord.messages.AbstractRequest;
import accord.messages.Accept;
import accord.messages.BeginRecovery;
import accord.messages.GetMaxConflict;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.messages.Request;
import accord.primitives.Ballot;
import accord.primitives.Deps;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.SaveStatus;
import accord.primitives.Status;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Shard;
import accord.topology.Topologies;
import accord.topology.Topology;
import accord.utils.SortedArrays.SortedArrayList;
import accord.utils.TinyEnumSet;
import accord.utils.async.AsyncResult;
import accord.utils.async.AsyncResults;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static accord.NetworkFilter.anyId;
import static accord.NetworkFilter.isId;
import static accord.NetworkFilter.notMessageType;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.ids;
import static accord.Utils.shard;
import static accord.Utils.spinUntilSuccess;
import static accord.Utils.topology;
import static accord.Utils.writeTxn;
import static accord.impl.InMemoryCommandStore.inMemory;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithDeps;
import static accord.primitives.TxnId.FastPath.Unoptimised;
import static accord.primitives.TxnId.MediumPath.NoMediumPath;
import static accord.topology.SelectShards.ALL;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RecoverTest
{
    private static CommandStore getCommandShard(Node node, RoutingKey key)
    {
        return node.unsafeForKey(key);
    }

    private static Command getCommand(Node node, RoutingKey key, TxnId txnId)
    {
        CommandStore commandStore = getCommandShard(node, key);
        Assertions.assertTrue(inMemory(commandStore).hasCommand(txnId));
        return inMemory(commandStore).command(txnId).value();
    }

    private static void assertStatus(Node node, RoutingKey key, TxnId txnId, Status status)
    {
        Command command = getCommand(node, key, txnId);

        Assertions.assertNotNull(command);
        Assertions.assertEquals(status, command.status());
    }

    private static void assertMissing(Node node, RoutingKey key, TxnId txnId)
    {
        CommandStore commandStore = getCommandShard(node, key);
        Assertions.assertFalse(inMemory(commandStore).hasCommand(txnId));
    }

    /**
     * Node 6 replaces node 5. A write of the first epoch is decided with the votes of nodes 1 to 3 and acknowledged, and node 1
     * fails before the others learn of it. Nodes 2 to 4 have synced for the second epoch, so node 6 can coordinate a transaction
     * in it, but node 6 hasn't synced itself, so this transaction doesn't have the write as a dependency.
     */
    @Test
    void laterCoordinatorHasNotSynced() throws Throwable
    {
        Keys keys = keys(150);
        Range range = range(100, 200);
        try (MockCluster cluster = MockCluster.builder().nodes(6).topology(topology(1, shard(range, idList(1, 2, 3, 4, 5)))).build())
        {
            awaitReady(cluster, 1, 1, 2, 3, 4, 5);
            Node node1 = cluster.get(1);
            Txn txn = writeTxn(keys);
            TxnId txnId = node1.nextTxnId(txn);
            assertTrue(txnId.is(PrivilegedCoordinatorWithDeps));

            // nodes 4 and 5 get a later transaction first, so they don't vote for the write
            cluster.networkFilter.isolate(ids(1, 3));
            Node node5 = cluster.get(5);
            TxnId next;
            do next = node5.nextTxnId(txn, Unoptimised, NoMediumPath);
            while (next.compareTo(txnId) < 0);
            TxnId other = next;
            assertThrows(ExecutionException.class, () -> getUninterruptibly(node5.coordinate(other, txn), 10, TimeUnit.SECONDS));

            cluster.networkFilter.clear();
            Predicate<Message> isOfWrite = message -> message instanceof AbstractRequest && ((AbstractRequest<?, ?>) message).txnId.equals(txnId);
            cluster.networkFilter.addFilter(isId(idList(1)), isId(ids(2, 6)), isOfWrite.and(notMessageType(PreAccept.class)));
            // with their answers it would take the slow path
            cluster.networkFilter.addFilter(isId(ids(4, 5)), isId(idList(1)), message -> true);
            assertEquals(MockStore.RESULT, getUninterruptibly(node1.coordinate(txnId, txn), 10, TimeUnit.SECONDS));

            cluster.networkFilter.isolate(id(1));
            AtomicBoolean canRecover = new AtomicBoolean();
            cluster.networkFilter.addFilter(anyId(), anyId(), message -> message instanceof BeginRecovery && !canRecover.get());
            cluster.networkFilter.addFilter(anyId(), isId(idList(6)), message -> message instanceof Request);
            TxnId[] later = new TxnId[1];
            // node 6 can't sync, and only node 2 gets the later transaction
            Predicate<Message> isPreAcceptOfLater = message -> message instanceof PreAccept && ((PreAccept) message).txnId.equals(later[0]);
            cluster.networkFilter.addFilter(isId(idList(6)), isId(idList(2)), notMessageType(GetMaxConflict.class).and(isPreAcceptOfLater.negate()));
            cluster.networkFilter.addFilter(isId(idList(6)), isId(idList(1, 3, 4, 5, 6)), notMessageType(GetMaxConflict.class));
            changeOwners(cluster, topology(2, shard(range, idList(1, 2, 3, 4, 6))), 2, 3, 4);

            Node node2 = cluster.get(2);
            Node node6 = cluster.get(6);
            // node 6 takes this path like a version that doesn't check whether it is ready
            TxnId newTxnId = node6.nextTxnId(txn);
            assertTrue(newTxnId.is(Unoptimised));
            later[0] = TxnId.fromValues(newTxnId.epoch(), newTxnId.hlc(), newTxnId.flags() | PrivilegedCoordinatorWithDeps.bits, newTxnId.node);
            assertEquals(2, later[0].epoch());
            assertTrue(later[0].is(PrivilegedCoordinatorWithDeps));
            node6.coordinate(later[0], txn).begin((success, failure) -> {});
            spinUntilSuccess(() -> assertEquals(SaveStatus.PreAcceptedWithDeps, status(node2, later[0], keys, 2)));

            // node 2 recovers the write, and not the later transaction before it
            cluster.networkFilter.isolate(idList(3, 6));
            cluster.networkFilter.addFilter(isId(idList(4, 5)), anyId(), message -> message instanceof Request);
            cluster.networkFilter.addFilter(isId(idList(2)), anyId(), message -> message instanceof AbstractRequest && ((AbstractRequest<?, ?>) message).txnId.equals(later[0]));
            canRecover.set(true);
            for (Node node : cluster.nodes(2, 4, 5))
                spinUntilSuccess(() -> assertEquals(SaveStatus.Applied, status(node, txnId, keys, 1)));
        }
    }

    @Test
    void laterCoordinatorIsCoordinatorThatRegainedRange() throws Throwable
    {
        laterCoordinatorRegainedRange(1, 2, 3, 4, 5);
    }

    @Test
    void laterCoordinatorIsVoterThatRegainedRange() throws Throwable
    {
        laterCoordinatorRegainedRange(3, 2, 4, 5);
    }

    // the given node votes for a write, loses the range and gets it back, and coordinates a later write before it has synced
    private static void laterCoordinatorRegainedRange(int regains, int... ready) throws Throwable
    {
        Keys keys = keys(150);
        Range range = range(100, 200);
        SortedArrayList<Node.Id> all = idList(1, 2, 3, 4, 5);
        SortedArrayList<Node.Id> others = all.without(id(regains)::equals);
        try (MockCluster cluster = MockCluster.builder().nodes(5).topology(topology(1, shard(range, all))).setFetchTopology(epoch -> topology((int) epoch, shard(range, epoch == 2 ? others : all))).build())
        {
            awaitReady(cluster, 1, 1, 2, 3, 4, 5);
            Node node1 = cluster.get(1);
            Txn txn = writeTxn(keys);
            TxnId txnId = node1.nextTxnId(txn);
            assertTrue(txnId.is(PrivilegedCoordinatorWithDeps));

            // nodes 4 and 5 get a later transaction first, so they don't vote for the write
            cluster.networkFilter.isolate(ids(1, 3));
            Node node5 = cluster.get(5);
            TxnId next;
            do next = node5.nextTxnId(txn, Unoptimised, NoMediumPath);
            while (next.compareTo(txnId) < 0);
            TxnId other = next;
            assertThrows(ExecutionException.class, () -> getUninterruptibly(node5.coordinate(other, txn), 10, TimeUnit.SECONDS));

            cluster.networkFilter.clear();
            Predicate<Message> isOfWrite = message -> message instanceof AbstractRequest && ((AbstractRequest<?, ?>) message).txnId.equals(txnId);
            cluster.networkFilter.addFilter(isId(idList(1)), isId(ids(2, 5)), isOfWrite.and(notMessageType(PreAccept.class)));
            cluster.networkFilter.addFilter(isId(ids(4, 5)), isId(idList(1)), message -> true);
            assertEquals(MockStore.RESULT, getUninterruptibly(node1.coordinate(txnId, txn), 10, TimeUnit.SECONDS));

            if (regains != 1)
                cluster.networkFilter.isolate(id(1));
            AtomicBoolean canRecover = new AtomicBoolean();
            TxnId[] later = new TxnId[1];
            // the node can't sync, and only node 2 gets the later write
            Predicate<Message> isPreAcceptOfLater = message -> message instanceof PreAccept && ((PreAccept) message).txnId.equals(later[0]);
            cluster.networkFilter.addFilter(anyId(), anyId(), message -> message instanceof BeginRecovery && !canRecover.get());
            cluster.networkFilter.addFilter(anyId(), isId(idList(regains)), message -> message instanceof Request);
            cluster.networkFilter.addFilter(isId(idList(regains)), isId(idList(2)), notMessageType(GetMaxConflict.class).and(isPreAcceptOfLater.negate()));
            cluster.networkFilter.addFilter(isId(idList(regains)), id -> !id.equals(id(2)) && !id.equals(id(regains)), notMessageType(GetMaxConflict.class));
            changeOwners(cluster, topology(2, shard(range, others)), ready);
            changeOwners(cluster, topology(3, shard(range, all)), ready);

            Node node2 = cluster.get(2);
            Node node = cluster.get(regains);
            assertFalse(isReady(node, 3));
            later[0] = node.nextTxnId(txn);
            assertEquals(3, later[0].epoch());
            node.coordinate(later[0], txn).begin((success, failure) -> {});
            spinUntilSuccess(() -> assertTrue(status(node2, later[0], keys, 3).compareTo(SaveStatus.PreAccepted) >= 0));

            // node 2 recovers the first write, and not the later one before it
            cluster.networkFilter.isolate(idList(1, 3));
            cluster.networkFilter.addFilter(isId(idList(4, 5)), anyId(), message -> message instanceof Request);
            cluster.networkFilter.addFilter(isId(idList(2)), anyId(), message -> message instanceof AbstractRequest && ((AbstractRequest<?, ?>) message).txnId.equals(later[0]));
            canRecover.set(true);
            for (Node replica : cluster.nodes(2, 4, 5))
                spinUntilSuccess(() -> assertEquals(SaveStatus.Applied, status(replica, txnId, keys, 1)));
        }
    }

    private static void changeOwners(MockCluster cluster, Topology topology, int... ready)
    {
        for (Node node : cluster)
            node.topology().reportTopology(topology);
        awaitReady(cluster, topology.epoch(), ready);
    }

    private static boolean isReady(Node node, long epoch)
    {
        return node.topology().active().epochReady(epoch).coordinate.isSuccess();
    }

    // a sync that fails is only repeated after 30 seconds
    private static void awaitReady(MockCluster cluster, long epoch, int... nodes)
    {
        for (Node node : cluster.nodes(nodes))
            spinUntilSuccess(() -> assertTrue(isReady(node, epoch)), 90);
        for (Node node : cluster)
        {
            for (int id : nodes)
                node.topology().onReadyToCoordinate(id(id), epoch);
        }
    }

    private static SaveStatus status(Node node, TxnId txnId, Keys keys, long epoch) throws Throwable
    {
        AtomicReference<SaveStatus> status = new AtomicReference<>();
        getUninterruptibly(node.commandStores().forEach("Test", txnId, keys.toParticipants(), epoch, epoch, safeStore -> {
            StoreParticipants participants = StoreParticipants.read(safeStore, keys.toParticipants(), txnId);
            status.set(safeStore.get(txnId, participants).current().saveStatus());
        }));
        return status.get();
    }

    private static void assertTimeout(Future<?> f)
    {
        try
        {
            f.get();
            Assertions.fail("expected timeout");
        }
        catch (ExecutionException e)
        {
            // timeout expected
            Assertions.assertEquals(Timeout.class, e.getCause().getClass());
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
    }

    @Test
    void finishesTransactionProposedInEpochOfRemoval() throws Throwable
    {
        Shard live = shard(range(0, 100), idList(1)), dropped = shard(range(100, 200), idList(1));
        Shard dropping = Shard.create(dropped.range, dropped.nodes, idSet(1), new TinyEnumSet<>(Shard.Flag.PENDING_REMOVAL));
        try (MockCluster cluster = MockCluster.builder().nodes(1).topology(topology(1, live, dropped)).build())
        {
            Node node = cluster.get(1);
            Keys keys = keys(50, 150);
            Txn txn = writeTxn(keys);
            TxnId txnId = node.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Key);
            FullRoute<?> route = node.computeRoute(txnId, keys);
            Topologies topologies = node.topology().active().preciseEpochs(route, 1, 1, ALL);
            node.topology().reportTopology(topology(2, live, dropping));
            Timestamp executeAt = node.uniqueTimestamp(Timestamp::fromValues);
            Assertions.assertEquals(2, executeAt.epoch());

            CoordinationAdapter<Result> adapter = node.coordinationAdapter(txnId, CoordinationAdapter.Factory.Kind.Recovery);
            AsyncResult.Settable<Deps> deps = AsyncResults.settable();
            adapter.proposeOnly(node, node.someExclusiveExecutor(), route, route, route, Accept.Kind.SLOW, Ballot.ZERO, txnId, txn, executeAt, Deps.NONE, deps.settingCallback());
            getUninterruptibly(deps);

            AsyncResult.Settable<Result> result = AsyncResults.settable();
            adapter.stabilise(node, node.someExclusiveExecutor(), topologies, route, Ballot.ZERO, txnId, txn, executeAt, Deps.NONE, result.settingCallback());
            Assertions.assertEquals(MockStore.RESULT, getUninterruptibly(result));
        }
    }

    // TODO
//    void conflictTest() throws Throwable
//    {
//        Key key = IntKey.key(10);
//        try (MockCluster cluster = MockCluster.builder().nodes(9).replication(9).build())
//        {
//            cluster.networkFilter.isolate(ids(7, 9));
//            cluster.networkFilter.addFilter(anyId(), isId(ids(5, 6)), notMessageType(PreAccept.class));
//
//            TxnId txnId1 = new TxnId(1, 100, 0, id(100));
//            Txn txn1 = writeTxn(Keys.of(key));
//            assertTimeout(Coordinate.coordinate(cluster.get(1), txnId1, txn1, key));
//
//            TxnId txnId2 = new TxnId(1, 50, 0, id(101));
//            Txn txn2 = writeTxn(Keys.of(key));
//            cluster.networkFilter.clear();
//            cluster.networkFilter.isolate(ids(1, 7));
//            assertTimeout(Coordinate.coordinate(cluster.get(9), txnId2, txn2, key));
//
//            cluster.nodes(ids(1, 4)).forEach(n -> assertStatus(n, key, txnId1, Status.Accepted));
//            cluster.nodes(ids(5, 6)).forEach(n -> assertStatus(n, key, txnId1, Status.PreAccepted));
//            cluster.nodes(ids(7, 9)).forEach(n -> assertMissing(n, key, txnId1));
//
//            cluster.nodes(ids(1, 7)).forEach(n -> assertMissing(n, key, txnId2));
//            cluster.nodes(ids(8, 9)).forEach(n -> assertStatus(n, key, txnId2, Status.PreAccepted));
//
//            //
//            cluster.networkFilter.clear();
//            cluster.networkFilter.isolate(ids(1, 4));
//            Recover.recover(cluster.get(8), txnId2, txn2, key).get();
//
//            List<Node> nodes = cluster.nodes(ids(5, 9));
//            Assertions.assertTrue(txnId2.compareTo(txnId1) < 0);
//            nodes.forEach(n -> assertStatus(n, key, txnId2, Status.Applied));
//            nodes.forEach(n -> {
//                assertStatus(n, key, txnId2, Status.Applied);
//                Command command = getCommand(n, key, txnId2);
//                Assertions.assertEquals(txnId1, command.executeAt());
//            });
//        }
//    }
}
