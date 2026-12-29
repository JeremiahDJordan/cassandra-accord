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

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import accord.api.AsyncExecutor;
import accord.api.LocalListeners;
import accord.api.ProgressLog;
import accord.api.Result;
import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockStore;
import accord.impl.mock.Network;
import accord.impl.mock.SimpleMessageSink;
import accord.local.BootstrapReason;
import accord.local.CommandStores.LatentStoreSelector;
import accord.local.LogFaultException;
import accord.local.MapReduceCommandStores.Refuse;
import accord.local.Node;
import accord.local.RedundantBefore;
import accord.local.RedundantStatus.SomeStatus;
import accord.local.SafeCommand;
import accord.local.SafeCommandStore;
import accord.local.TimeService;
import accord.local.UniqueTimeService.AtomicUniqueAutoStaleTimes;
import accord.messages.AbstractRequest;
import accord.messages.Accept;
import accord.messages.Apply;
import accord.messages.BeginInvalidation;
import accord.messages.BeginRecovery;
import accord.messages.Callback;
import accord.messages.Commit;
import accord.messages.MessageType;
import accord.messages.PreAccept;
import accord.messages.Request;
import accord.messages.StableThenRead;
import accord.primitives.Ballot;
import accord.primitives.Keys;
import accord.primitives.ProgressToken;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Status;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncResult;
import accord.utils.async.AsyncResults;
import accord.utils.async.Cancellable;

import static accord.NetworkFilter.anyId;
import static accord.NetworkFilter.isId;
import static accord.NetworkFilter.isMessageType;
import static accord.NetworkFilter.notMessageType;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.ids;
import static accord.Utils.ranges;
import static accord.Utils.shard;
import static accord.Utils.spinUntilSuccess;
import static accord.Utils.topology;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.local.RedundantStatus.SomeStatus.LOCALLY_APPLIED_ONLY;
import static accord.local.RedundantStatus.SomeStatus.SHARD_APPLIED_ONLY;
import static accord.local.RedundantStatus.SomeStatus.UNREADY_ONLY;
import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.Routable.Domain.Range;
import static accord.primitives.Txn.Kind.EphemeralRead;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.primitives.Txn.Kind.Read;
import static accord.primitives.Txn.Kind.VisibilitySyncPoint;
import static accord.primitives.Txn.Kind.Write;
import static accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithDeps;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class CoordinateTransactionTest
{
    private static final Topology REJECTING1 = topology(1, shard(range(0, 100), idList(1, 2, 3)));

    private static final Topology REJECTING2 = topology(2, shard(range(0, 100), idList(1, 2, 3)));

    @Test
    void simpleTest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().build())
        {
            Node node = cluster.get(1);
            assertNotNull(node);

            Keys keys = keys(10);
            TxnId txnId = node.nextTxnIdWithDefaultFlags(keys, Write, Key);
            Txn txn = writeTxn(keys);
            Result result = getUninterruptibly(CoordinateTransaction.coordinate(node, txnId, txn));
            assertEquals(MockStore.RESULT, result);
        }
    }

    @Test
    void simpleRangeTest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().build())
        {
            Node node = cluster.get(1);
            assertNotNull(node);

            Ranges keys = ranges(range(1, 2));
            TxnId txnId = node.nextTxnIdWithDefaultFlags(keys, Read, Range);
            Txn txn = writeTxn(keys);
            Result result = getUninterruptibly(CoordinateTransaction.coordinate(node, txnId, txn));
            assertEquals(MockStore.RESULT, result);
        }
    }

    @Test
    void exclusiveSyncTest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().build())
        {
            Node node = cluster.get(1);
            assertNotNull(node);

            Ranges syncRanges = ranges(range(0, 1));
            TxnId oldId1 = node.nextTxnIdWithDefaultFlags(syncRanges, Write, Key);
            TxnId oldId2 = node.nextTxnIdWithDefaultFlags(syncRanges, Write, Key);

            getUninterruptibly(CoordinateSyncPoint.exclusive(node, syncRanges));
            try
            {
                Keys keys = keys(1);
                Txn txn = writeTxn(keys);
                getUninterruptibly(CoordinateTransaction.coordinate(node, oldId1, txn));
                fail();
            }
            catch (ExecutionException e)
            {
                assertTrue(e.getCause() instanceof Invalidated || e.getCause() instanceof Preempted);
            }

            Keys keys = keys(2);
            Txn txn = writeTxn(keys);
            getUninterruptibly(CoordinateTransaction.coordinate(node, oldId2, txn));
        }
    }

    @Test
    void slowPathTest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(7).replication(7).build())
        {
            cluster.networkFilter.isolate(ids(5, 7));

            Node node = cluster.get(1);
            assertNotNull(node);

            Txn txn = writeTxn(keys(10));
            Result result = getUninterruptibly(cluster.get(id(1)).coordinate(txn));
            assertEquals(MockStore.RESULT, result);
        }
    }

    private void coordinate(Node node, TxnId txnId, Keys keys) throws Throwable
    {
        Result result = getUninterruptibly(CoordinateTransaction.coordinate(node, txnId, writeTxn(keys)));
        assertEquals(MockStore.RESULT, result);
    }

    private TxnId coordinate(Node node, long clock, Keys keys) throws Throwable
    {
        TxnId txnId = node.nextTxnIdWithDefaultFlags(keys, Write, Key);
        txnId = new TxnId(txnId.epoch(), txnId.hlc() + clock, 0, Write, Key, txnId.node);
        coordinate(node, txnId, keys);
        return txnId;
    }

    @Test
    void multiKeyTest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(6).maxKey(600).build())
        {
            Node node = cluster.get(1);
            assertNotNull(node);

            Keys first = keys(50, 350, 550);
            Keys second = keys(250, 350, 450);
            Keys third = keys(50, 60, 70, 80, 350, 550);
            coordinate(node, node.nextTxnIdWithDefaultFlags(first, Write, Key), first);
            // Coordinate the last two transactions out of timestamp order.
            TxnId earlier = node.nextTxnIdWithDefaultFlags(third, Write, Key);
            coordinate(node, node.nextTxnIdWithDefaultFlags(second, Write, Key), second);
            coordinate(node, earlier, third);
        }
    }

    @Test
    void slowPathWithUnresponsiveReplicaTest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).replication(3).messageSink(UnresponsiveToAccept::new).build())
        {
            Node node = cluster.get(1);
            Keys keys = keys(10);
            coordinate(node, 1000000, keys);

            // conflicts with the later transaction, so must propose a later executeAt
            TxnId txnId = node.nextTxnIdWithDefaultFlags(keys, Write, Key);
            Result result = getUninterruptibly(CoordinateTransaction.coordinate(node, txnId, writeTxn(keys)), 10, TimeUnit.SECONDS);
            assertEquals(MockStore.RESULT, result);
        }
    }

    // node 3 never responds to Accept, and is reported as slow once the others have had time to respond
    private static class UnresponsiveToAccept extends SimpleMessageSink
    {
        UnresponsiveToAccept(Node.Id node, Network network)
        {
            super(node, network);
        }

        @Override
        public Cancellable send(Node.Id to, Request request, int attempt, AsyncExecutor executor, Callback callback)
        {
            if (!(request instanceof Accept) || !to.equals(id(3)))
                return super.send(to, request, attempt, executor, callback);

            return ((MockCluster) network).get(node).scheduler().once(() -> callback.onSlow(to), 500, TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void writeOnlyTest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).replication(3).build())
        {
            cluster.networkFilter.isolate(ids(5, 7));

            Node node = cluster.get(1);
            assertNotNull(node);

            Keys keys = keys(10);
            Txn txn = new Txn.InMemory(keys, MockStore.read(Keys.EMPTY), MockStore.QUERY, MockStore.update(keys));
            Result result = getUninterruptibly(cluster.get(id(1)).coordinate(txn));
            assertEquals(MockStore.RESULT, result);
        }
    }

    @Test
    void readOnlyTest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).replication(3).build())
        {
            cluster.networkFilter.isolate(ids(5, 7));

            Node node = cluster.get(1);
            assertNotNull(node);

            Keys keys = keys(10);
            Txn txn = new Txn.InMemory(keys, MockStore.read(keys), MockStore.QUERY, MockStore.update(Keys.EMPTY));
            Result result = getUninterruptibly(cluster.get(id(1)).coordinate(txn));
            assertEquals(MockStore.RESULT, result);
        }
    }

    @Test
    void simpleTxnThenReadOnlyTest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().build())
        {
            Node node = cluster.get(1);
            assertNotNull(node);

            Keys oneKey = keys(10);
            Keys twoKeys = keys(10, 20);
            TxnId txnId = node.nextTxnIdWithDefaultFlags(twoKeys, Write, Key);
            Txn txn = new Txn.InMemory(oneKey, MockStore.read(oneKey), MockStore.QUERY, MockStore.update(twoKeys));
            Result result = getUninterruptibly(CoordinateTransaction.coordinate(node, txnId, txn));
            assertEquals(MockStore.RESULT, result);

            txn = new Txn.InMemory(oneKey, MockStore.read(oneKey), MockStore.QUERY, MockStore.update(Keys.EMPTY));
            result = getUninterruptibly(cluster.get(id(1)).coordinate(txn));
            assertEquals(MockStore.RESULT, result);
        }
    }

    private static LocalListeners.ComplexListener commandListener(BiConsumer<SafeCommandStore, SafeCommand> listener)
    {
        return (safeStore, command) -> {
            listener.accept(safeStore, command);
            return true;
        };
    }

    @Test
    void hardRemovedNodeCannotDecideAlone() throws Throwable
    {
        for (int hardRemoved : new int[]{ 1, 2 })
        {
            // the quorum of two replicas is one if either of them is hard removed
            Topology topology = topology(1, shard(range(0, 100), idList(1, 2))).withHardRemoved(idList(hardRemoved));
            try (MockCluster cluster = MockCluster.builder().nodes(2).topology(topology).build())
            {
                cluster.networkFilter.isolate(id(2));
                Node node = cluster.get(1);
                Keys keys = keys(10);
                AsyncChain<Result> chain = CoordinateTransaction.coordinate(node, node.nextTxnIdWithDefaultFlags(keys, Write, Key), writeTxn(keys));
                if (hardRemoved == 1) assertThrows(ExecutionException.class, () -> getUninterruptibly(chain, 10, TimeUnit.SECONDS));
                else assertEquals(MockStore.RESULT, getUninterruptibly(chain, 10, TimeUnit.SECONDS));
            }
        }
    }

    /**
     * Two of the four replicas are enough if the hard removed one had no vote on the fast path, also to decide a transaction
     * that it can have known
     */
    @Test
    void pendingNodeIsHardRemoved() throws Throwable
    {
        for (boolean isPending : new boolean[]{ true, false })
        {
            Shard shard = isPending ? shard(range(0, 100), idList(1, 2, 3, 4), idSet(1, 2, 3)) : shard(range(0, 100), idList(1, 2, 3, 4));
            Topology topology = topology(1, shard).withHardRemoved(idList(4));
            try (MockCluster cluster = MockCluster.builder().nodes(4).topology(topology).build())
            {
                cluster.networkFilter.isolate(ids(3, 4));
                Node node = cluster.get(1);
                Keys keys = keys(10);
                AsyncChain<Result> chain = CoordinateTransaction.coordinate(node, node.nextTxnIdWithDefaultFlags(keys, Write, Key), writeTxn(keys));
                TxnId unknown = node.nextTxnIdWithDefaultFlags(keys, Write, Key);
                AsyncResult.Settable<Outcome> recovered = AsyncResults.settable();
                Recover.recover(node, unknown, writeTxn(keys), node.computeRoute(unknown, keys), false, recovered.settingCallback());
                if (isPending)
                {
                    assertEquals(MockStore.RESULT, getUninterruptibly(chain, 10, TimeUnit.SECONDS));
                    getUninterruptibly(recovered, 10, TimeUnit.SECONDS);
                }
                else
                {
                    assertFailsToCoordinate(() -> getUninterruptibly(chain, 10, TimeUnit.SECONDS));
                    assertFailsToCoordinate(() -> getUninterruptibly(recovered, 10, TimeUnit.SECONDS));
                }
            }
        }
    }

    /**
     * The hard removed node still answers, but doesn't count
     */
    @Test
    void hardRemovedNodeIsNotContacted() throws Throwable
    {
        Topology topology = topology(1, shard(range(0, 100), idList(1, 2, 3))).withHardRemoved(idList(3));
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(topology).build())
        {
            cluster.networkFilter.isolate(id(2));
            Node node = cluster.get(1);
            Keys keys = keys(10);
            AsyncChain<Result> chain = CoordinateTransaction.coordinate(node, node.nextTxnIdWithDefaultFlags(keys, Write, Key), writeTxn(keys));
            assertFailsToCoordinate(() -> getUninterruptibly(chain, 10, TimeUnit.SECONDS));
        }
    }

    /**
     * The hard removed node has the mark in its topology, so it needs both others
     */
    @Test
    void hardRemovedNodeFetchesDurableBefore() throws Throwable
    {
        Topology topology = topology(1, shard(range(0, 100), idList(1, 2, 3))).withHardRemoved(idList(1));
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(topology).build())
        {
            assertNotNull(getUninterruptibly(FetchDurableBefore.catchup(cluster.get(1)), 10, TimeUnit.SECONDS));
            cluster.networkFilter.isolate(id(2));
            assertFailsToCoordinate(() -> getUninterruptibly(FetchDurableBefore.catchup(cluster.get(1)), 10, TimeUnit.SECONDS));
        }
    }

    private static void assertFailsToCoordinate(Executable executable)
    {
        Throwable failure = assertThrows(ExecutionException.class, executable).getCause();
        assertTrue(failure instanceof CoordinationFailed, () -> "Unexpected failure " + failure);
    }

    @Test
    void hardRemovedNodeDoesNotCoordinate()
    {
        for (Txn.Kind kind : new Txn.Kind[]{ Write, EphemeralRead })
        {
            AtomicInteger sent = new AtomicInteger();
            Topology topology = topology(1, shard(range(0, 100), idList(1, 2, 3, 4))).withHardRemoved(idList(1));
            try (MockCluster cluster = MockCluster.builder().nodes(4).topology(topology).build())
            {
                cluster.networkFilter.addFilter(from -> from.equals(id(1)), to -> !to.equals(id(1)), message -> { sent.incrementAndGet(); return false; });
                Node node = cluster.get(1);
                Keys keys = keys(10);
                AsyncChain<Result> chain = node.coordinate(node.nextTxnIdWithDefaultFlags(keys, kind, Key), writeTxn(keys));
                assertThrows(ExecutionException.class, () -> getUninterruptibly(chain, 10, TimeUnit.SECONDS));
                assertEquals(0, sent.get());
            }
        }
    }

    @Test
    void maxConflictIncludesReads() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).replication(3).build())
        {
            Node node = cluster.get(1);
            Keys keys = keys(10);
            TxnId writeId = coordinate(node, 100, keys);
            TxnId readId = new TxnId(writeId.epoch(), writeId.hlc() + 100, 0, Read, Key, node.id());
            getUninterruptibly(CoordinateTransaction.coordinate(node, readId, new Txn.InMemory(keys, MockStore.read(keys), MockStore.QUERY)));

            Timestamp maxConflict = getUninterruptibly(CoordinateMaxConflict.maxConflict(node, keys));
            assertTrue(maxConflict.compareTo(readId) >= 0, maxConflict::toString);
        }
    }

    @Test
    void coordinatorThatRefusesDepsRequestsDoesNotVote() throws Throwable
    {
        Range range = range(0, 100);
        try (MockCluster cluster = MockCluster.builder().nodes(5).topology(topology(1, shard(range, idList(1, 2, 3, 4, 5)))).build())
        {
            Node node = cluster.get(1);
            for (int i = 1; i <= 5; i++)
                node.topology().onReadyToCoordinate(id(i), 1);
            Keys keys = keys(10);
            Txn txn = writeTxn(keys);
            assertTrue(node.nextTxnId(txn).is(PrivilegedCoordinatorWithDeps));

            rebootstrapUntilItRefusesDepsRequests(cluster, node, keys);
            assertEquals(MockStore.RESULT, coordinateUnlessRejected(node, txn));

            // it needs three votes
            cluster.networkFilter.isolate(ids(4, 5));
            assertRefused(() -> coordinateUnlessRejected(node, txn));
        }
    }

    private static void assertRefused(Executable executable)
    {
        assertEquals(LogFaultException.class, assertThrows(ExecutionException.class, executable).getCause().getClass());
    }

    private static Refuse refuses(Node node, Keys keys) throws Throwable
    {
        AtomicReference<Refuse> refuses = new AtomicReference<>();
        getUninterruptibly(node.commandStores().forEach("Test", keys.toParticipants(), 1, 1, safeStore -> {
            refuses.set(safeStore.refuses(keys.toParticipants()).max);
        }));
        return refuses.get();
    }

    // an exclusive sync point rejects transactions with an earlier id
    private static Result coordinateUnlessRejected(Node node, Txn txn) throws Throwable
    {
        while (true)
        {
            try
            {
                return getUninterruptibly(node.coordinate(txn), 30, TimeUnit.SECONDS);
            }
            catch (ExecutionException e)
            {
                if (!(e.getCause() instanceof Rejected))
                    throw e;
            }
        }
    }

    @Test
    void replicaThatRefusesDepsRequestsDoesNotInvalidate() throws Throwable
    {
        Range range = range(0, 100);
        try (MockCluster cluster = MockCluster.builder().nodes(5).topology(topology(1, shard(range, idList(1, 2, 3, 4, 5)))).build())
        {
            Node node1 = cluster.get(1);
            Node node2 = cluster.get(2);
            Keys keys = keys(10);
            Txn txn = writeTxn(keys);
            rebootstrapUntilItRefusesDepsRequests(cluster, node1, keys);
            assertEquals(ProgressToken.INVALIDATED, invalidate(node2, node1.nextTxnId(txn), keys));

            // each of the two steps needs three replicas
            AtomicReference<Class<?>> dropped = new AtomicReference<>(BeginInvalidation.class);
            cluster.networkFilter.addFilter(anyId(), isId(ids(4, 5)), message -> dropped.get().isInstance(message));
            assertRefused(() -> invalidate(node2, node1.nextTxnId(txn), keys));
            dropped.set(Accept.NotAccept.class);
            assertRefused(() -> invalidate(node2, node1.nextTxnId(txn), keys));
        }
    }

    private static Outcome invalidate(Node node, TxnId txnId, Keys keys) throws Throwable
    {
        AsyncResult.Settable<Outcome> result = AsyncResults.settable();
        Invalidate.invalidate(node, txnId, keys.toParticipants(), result.settingCallback());
        return getUninterruptibly(result, 30, TimeUnit.SECONDS);
    }

    // it only accepts all requests again after a visibility sync point
    private static void rebootstrapUntilItRefusesDepsRequests(MockCluster cluster, Node node, Keys keys) throws Throwable
    {
        cluster.networkFilter.addFilter(node.id()::equals, anyId(), message -> message instanceof AbstractRequest && ((AbstractRequest<?, ?>) message).txnId.is(VisibilitySyncPoint));
        getUninterruptibly(node.commandStores().rebootstrap(node, BootstrapReason.LOG_INCOMPLETE).refusing, 30, TimeUnit.SECONDS);
        spinUntilSuccess(() -> assertEquals(Refuse.DEPS, refuses(node, keys)), 90);
    }

    /**
     * The replica may have voted for the transaction just before it lost its log, and no other replica knows it yet
     */
    @Test
    void replicaDoesNotInvalidateTransactionsFromBeforeItLostItsLog() throws Throwable
    {
        Range range = range(0, 100);
        // sync points get an earlier hlc
        try (MockCluster cluster = MockCluster.builder().nodes(5).topology(topology(1, shard(range, idList(1, 2, 3, 4, 5))))
                                              .uniqueTime(time -> new AtomicUniqueAutoStaleTimes(time, 1, TimeUnit.MILLISECONDS)).build())
        {
            Node node1 = cluster.get(1);
            Keys keys = keys(10);
            TxnId txnId = node1.nextTxnId(writeTxn(keys));
            getUninterruptibly(node1.commandStores().rebootstrap(node1, BootstrapReason.LOG_INCOMPLETE).reads, 30, TimeUnit.SECONDS);
            spinUntilSuccess(() -> assertEquals(Refuse.NONE, refuses(node1, keys)), 30);

            // it needs three replicas
            cluster.networkFilter.isolate(ids(4, 5));
            Throwable failure = assertThrows(ExecutionException.class, () -> invalidate(cluster.get(2), txnId, keys)).getCause();
            assertTrue(failure instanceof LogFaultException || failure instanceof Timeout, failure::toString);
        }
    }

    @Test
    void failureOfCallbackIsReported() throws Throwable
    {
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        try (MockCluster cluster = MockCluster.builder().nodes(3).replication(3).agent(time -> new TestAgent(time)
        {
            @Override
            public void onException(Throwable t)
            {
                failures.add(t);
            }
        }).build())
        {
            RuntimeException failure = new RuntimeException("expected");
            CoordinateMaxConflict.maxConflict(cluster.get(1), keys(10), (success, fail) -> { throw failure; });
            spinUntilSuccess(() -> assertTrue(failures.contains(failure), failures::toString));
        }
    }

    @Test
    void commitWithoutPreAcceptTest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).replication(3).build())
        {
            Node node = cluster.get(1);
            // a conflict with a later timestamp, so that the next transaction needs the slow path
            coordinate(node, 1000000, keys(10));

            // node 2 only answers the PreAccept, so node 3 is needed for a quorum, but doesn't have the transaction
            cluster.networkFilter.addFilter(anyId(), isId(idList(3)), isMessageType(PreAccept.class));
            cluster.networkFilter.addFilter(anyId(), isId(idList(2)), notMessageType(PreAccept.class));

            Result result = getUninterruptibly(node.coordinate(writeTxn(keys(10))));
            assertEquals(MockStore.RESULT, result);
        }
    }

    @Test
    void rejectedTransactionIsInvalidated() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(REJECTING1).build())
        {
            Keys keys = keys(10);
            Txn txn = writeTxn(keys);
            TxnId txnId = nextRejectedTxnId(cluster, txn);
            Rejected rejected = coordinateRejected(cluster.get(1), txnId, txn);
            assertTrue(rejected.isInvalidated());
            assertFalse(rejected.isOverloaded());

            cluster.networkFilter.clear();
            assertEquals(ProgressToken.INVALIDATED, invalidate(cluster.get(2), txnId, keys));
            assertEquals(MockStore.RESULT, getUninterruptibly(cluster.get(1).coordinate(txn)));
        }
    }

    /**
     * Another node may still apply it
     */
    @Test
    void rejectedTransactionIsNotInvalidatedWithoutQuorum() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(REJECTING1).build())
        {
            Txn txn = writeTxn(keys(10));
            TxnId txnId = nextRejectedTxnId(cluster, txn);
            cluster.networkFilter.addFilter(anyId(), isId(ids(2, 3)), isMessageType(Accept.NotAccept.class));
            Rejected rejected = coordinateRejected(cluster.get(1), txnId, txn);
            assertFalse(rejected.isInvalidated());
        }
    }

    @Test
    void transactionThatIsTooOldIsOverloaded() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().agent(RejectingAgent::new).build())
        {
            Node node = cluster.get(1);
            Txn txn = writeTxn(keys(10));
            Rejected rejected = coordinateRejected(node, node.nextTxnId(txn), txn);
            assertTrue(rejected.isOverloaded());
            assertTrue(rejected.isInvalidated());
            assertTrue(rejected.rethrowable().isOverloaded());
            assertTrue(rejected.rethrowable().isInvalidated());
        }
    }

    @Test
    void transactionThatIsTooOldIsNotInvalidatedWithoutQuorum() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().agent(RejectingAgent::new).build())
        {
            Node node = cluster.get(1);
            Txn txn = writeTxn(keys(10));
            cluster.networkFilter.addFilter(anyId(), isId(ids(2, 3)), isMessageType(Accept.NotAccept.class));
            Rejected rejected = coordinateRejected(node, node.nextTxnId(txn), txn);
            assertTrue(rejected.isOverloaded());
            assertFalse(rejected.isInvalidated());
        }
    }

    private static class RejectingAgent extends TestAgent
    {
        RejectingAgent(TimeService time)
        {
            super(time);
        }

        @Override
        public boolean rejectPreAccept(TimeService time, TxnId txnId)
        {
            return true;
        }
    }

    /**
     * It doesn't know any more whether it has promised or accepted something else for a recovery
     */
    @Test
    void replicaThatHasForgottenTransactionDoesNotInvalidateForItsCoordinator() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(REJECTING1).build())
        {
            Node node = cluster.get(1);
            Keys keys = keys(10);
            Txn txn = writeTxn(keys);
            TxnId txnId = node.nextTxnId(txn);
            Ranges ranges = ranges(range(0, 100));
            TxnId syncId = node.nextTxnIdWithDefaultFlags(ranges, ExclusiveSyncPoint, Range);
            // only pre-accepted
            cluster.networkFilter.addFilter(anyId(), anyId(), message -> message instanceof PreAccept.PreAcceptOk || message instanceof Accept.NotAccept);
            assertThrows(ExecutionException.class, () -> getUninterruptibly(CoordinateTransaction.coordinate(node, txnId, txn), 30, TimeUnit.SECONDS));
            cluster.networkFilter.clear();

            // it has bootstrapped again, and the shard has applied what comes before
            forget(node, keys, ranges, syncId);
            // the others answer later
            cluster.networkFilter.addFilter(isId(ids(2, 3)), anyId(), message -> {
                if (message instanceof Accept.AcceptReply)
                    Uninterruptibles.sleepUninterruptibly(200, TimeUnit.MILLISECONDS);
                return false;
            });
            assertTrue(proposeInvalidate(node, Ballot.ZERO, txnId));
            cluster.networkFilter.clear();

            forget(cluster.get(2), keys, ranges, syncId);
            forget(cluster.get(3), keys, ranges, syncId);
            assertFalse(proposeInvalidate(node, Ballot.ZERO, txnId));
            assertFalse(proposeInvalidate(node, node.uniqueTimestamp(Ballot::fromValues), txnId));
        }
    }

    private static void forget(Node node, Keys keys, Ranges ranges, TxnId before) throws Throwable
    {
        upsert(node, keys, ranges, before, UNREADY_ONLY, SHARD_APPLIED_ONLY);
    }

    private static boolean proposeInvalidate(Node node, Ballot ballot, TxnId txnId) throws Throwable
    {
        AsyncResult.Settable<Void> result = AsyncResults.settable();
        Propose.NotAccept.proposeInvalidate(node, node.someExclusiveExecutor(), ballot, txnId, IntKey.routing(10), result.settingCallback());
        try
        {
            getUninterruptibly(result, 30, TimeUnit.SECONDS);
            return true;
        }
        catch (ExecutionException e)
        {
            assertEquals(ballot.equals(Ballot.ZERO) ? Preempted.class : LogFaultException.class, e.getCause().getClass());
            return false;
        }
    }

    private static Rejected coordinateRejected(Node node, TxnId txnId, Txn txn)
    {
        return (Rejected) assertThrows(ExecutionException.class, () -> getUninterruptibly(CoordinateTransaction.coordinate(node, txnId, txn), 30, TimeUnit.SECONDS)).getCause();
    }

    // an id of epoch 1 that is older than a sync point of epoch 2, which isn't decided yet
    private static TxnId nextRejectedTxnId(MockCluster cluster, Txn txn) throws Throwable
    {
        cluster.networkFilter.addFilter(anyId(), anyId(), message -> message instanceof AbstractRequest && !(message instanceof PreAccept) && ((AbstractRequest<?, ?>) message).txnId.isSyncPoint());
        Node node = cluster.get(1);
        TxnId txnId = node.nextTxnId(txn);
        assertEquals(1, txnId.epoch());
        for (Node n : cluster)
            n.topology().reportTopology(REJECTING2);
        Ranges ranges = ranges(range(0, 100));
        assertThrows(ExecutionException.class, () -> getUninterruptibly(CoordinateSyncPoint.exclusive(node, node.nextTxnIdWithDefaultFlags(ranges, ExclusiveSyncPoint, Range), ranges), 30, TimeUnit.SECONDS));
        return txnId;
    }

    /**
     * Node 4 invalidates the transaction and node 1 recovers it with a higher ballot. Node 3 has just gained the range, and
     * forgets the transaction before it gets the proposal of node 4. Node 7 has the other shard, and has missed the recovery.
     */
    @Test
    void replicaThatHasForgottenTransactionDoesNotInvalidateAppliedTransaction() throws Throwable
    {
        Topology topology = topology(1, shard(range(0, 100), idList(1, 2, 3)), shard(range(100, 200), idList(5, 6, 7)), shard(range(200, 300), idList(4, 5, 6)));
        try (MockCluster cluster = MockCluster.builder().nodes(7).topology(topology).agent(NeverSlowAgent::new).build())
        {
            Node node = cluster.get(1);
            Keys key = keys(10);
            Keys otherKey = keys(110);
            Txn txn = writeTxn(keys(10, 110));
            TxnId txnId = node.nextTxnId(txn);
            Ranges ranges = ranges(range(0, 100));
            TxnId syncId = node.nextTxnIdWithDefaultFlags(ranges, ExclusiveSyncPoint, Range);

            // it gets a later time than its id, so it has to be accepted
            getUninterruptibly(node.coordinate(writeTxn(key)), 30, TimeUnit.SECONDS);

            // nodes 1 and 3 have pre-accepted it, and node 1 has accepted it
            cluster.networkFilter.addFilter(anyId(), isId(ids(2, 2)), message -> message instanceof PreAccept || message instanceof Accept);
            cluster.networkFilter.addFilter(anyId(), isId(ids(3, 3)), message -> message instanceof Accept);
            cluster.networkFilter.addFilter(anyId(), anyId(), message -> message instanceof Accept.NotAccept);
            assertThrows(ExecutionException.class, () -> getUninterruptibly(CoordinateTransaction.coordinate(node, txnId, txn), 30, TimeUnit.SECONDS));
            cluster.networkFilter.clear();

            CountDownLatch release = new CountDownLatch(1);
            cluster.networkFilter.addFilter(isId(ids(4, 4)), isId(ids(1, 1)), message -> message instanceof BeginInvalidation || message instanceof Accept.NotAccept);
            cluster.networkFilter.addFilter(isId(ids(4, 4)), isId(ids(3, 3)), message -> {
                if (message instanceof Accept.NotAccept)
                    Uninterruptibles.awaitUninterruptibly(release, 30, TimeUnit.SECONDS);
                return false;
            });
            AsyncResult.Settable<Outcome> invalidation = AsyncResults.settable();
            Invalidate.invalidate(cluster.get(4), txnId, key.toParticipants(), invalidation.settingCallback());
            spinUntilSuccess(() -> assertEquals(Status.AcceptedInvalidate, status(cluster.get(2), key, txnId)), 10);

            cluster.networkFilter.addFilter(isId(ids(1, 1)), isId(ids(2, 2)), message -> message instanceof BeginRecovery);
            cluster.networkFilter.addFilter(isId(ids(1, 1)), id -> id.id == 3 || id.id == 7, message -> message instanceof Commit || message instanceof StableThenRead || message instanceof Apply);
            getUninterruptibly(recover(node, txnId, txn), 30, TimeUnit.SECONDS);
            spinUntilSuccess(() -> assertEquals(Status.Applied, status(cluster.get(2), key, txnId)), 10);

            forget(cluster.get(3), key, ranges, syncId);
            release.countDown();
            assertThrows(ExecutionException.class, () -> getUninterruptibly(invalidation, 30, TimeUnit.SECONDS));

            cluster.networkFilter.clear();
            // the other shard is recovered again, and node 7 gets the write
            getUninterruptibly(recover(cluster.get(5), txnId, txn), 30, TimeUnit.SECONDS);
            spinUntilSuccess(() -> assertEquals(Status.Applied, status(cluster.get(7), otherKey, txnId)), 10);
        }
    }

    // so that no node recovers the transaction by itself
    private static class NeverSlowAgent extends TestAgent
    {
        private NeverSlowAgent(TimeService time)
        {
            super(time);
        }

        @Override
        public long slowCoordinatorDelay(Node node, SafeCommandStore safeStore, TxnId txnId, TimeUnit units, int attempt)
        {
            return units.convert(60, TimeUnit.SECONDS);
        }

        @Override
        public long slowReplicaDelay(Node node, SafeCommandStore safeStore, TxnId txnId, int attempt, ProgressLog.BlockedUntil blockedUntil, TimeUnit units)
        {
            return units.convert(60, TimeUnit.SECONDS);
        }

        // the coordinator gives up the fast path if its own answer is slow
        @Override
        public long selfSlowAt(TxnId txnId, MessageType messageType, TimeUnit unit)
        {
            return 0;
        }
    }

    private static AsyncChain<? extends Outcome> recover(Node node, TxnId txnId, Txn txn)
    {
        return node.recover(txnId, Infer.InvalidIf.NotKnownToBeInvalid, txn.keys().toRoute(IntKey.routing(10)), LatentStoreSelector.standard());
    }

    private static Status status(Node node, Keys keys, TxnId txnId) throws Throwable
    {
        AtomicReference<Status> status = new AtomicReference<>();
        getUninterruptibly(node.commandStores().forEach("Test", txnId, keys.toParticipants(), 1, 1, safeStore -> {
            SafeCommand safeCommand = safeStore.ifInitialised(txnId);
            status.set(safeCommand == null ? Status.NotDefined : safeCommand.current().status());
        }));
        return status.get();
    }

    /**
     * The transaction takes the fast path, but nodes 5 and 6 don't get the decision. Node 3 has just gained its range, and
     * forgets the transaction before node 4 invalidates it with nodes 3, 5 and 6.
     */
    @Test
    void replicaThatHasForgottenTransactionDoesNotRejectFastPath() throws Throwable
    {
        Topology topology = topology(1, shard(range(0, 100), idList(1, 2, 3)), shard(range(100, 200), idList(5, 6, 7)), shard(range(200, 300), idList(4, 5, 6)));
        try (MockCluster cluster = MockCluster.builder().nodes(7).topology(topology).agent(NeverSlowAgent::new).build())
        {
            Node node = cluster.get(1);
            Keys keys = keys(10, 110);
            Txn txn = writeTxn(keys);
            TxnId txnId = node.nextTxnId(txn);
            Ranges ranges = ranges(range(0, 100));
            TxnId syncId = node.nextTxnIdWithDefaultFlags(ranges, ExclusiveSyncPoint, Range);

            cluster.networkFilter.addFilter(anyId(), id -> id.id == 3 || id.id == 5 || id.id == 6, message -> message instanceof Commit || message instanceof StableThenRead || message instanceof Apply);
            getUninterruptibly(CoordinateTransaction.coordinate(node, txnId, txn), 30, TimeUnit.SECONDS);
            assertEquals(Status.PreAccepted, status(cluster.get(5), keys(110), txnId));

            forget(cluster.get(3), keys(10), ranges, syncId);
            cluster.networkFilter.addFilter(isId(ids(4, 4)), id -> id.id == 1 || id.id == 2 || id.id == 7, message -> message instanceof BeginInvalidation || message instanceof Accept.NotAccept);
            AsyncResult.Settable<Outcome> invalidation = AsyncResults.settable();
            Invalidate.invalidate(cluster.get(4), txnId, keys.toParticipants(), invalidation.settingCallback());
            assertThrows(ExecutionException.class, () -> getUninterruptibly(invalidation, 30, TimeUnit.SECONDS));

            cluster.networkFilter.clear();
            // the recovery of another node can preempt it
            spinUntilSuccess(() -> getUninterruptibly(recover(cluster.get(5), txnId, txn), 30, TimeUnit.SECONDS), 30);
            for (int id : new int[]{ 5, 6, 7 })
                spinUntilSuccess(() -> assertEquals(Status.Applied, status(cluster.get(id), keys(110), txnId)), 10);
        }
    }

    /**
     * Node 3 has just gained its range, and has forgotten a transaction that was never decided. The other replicas of the
     * range have applied the sync point after it, so they know that it is invalid.
     */
    @ParameterizedTest
    @CsvSource({ "true, false", "true, true", "false, false", "false, true" })
    void undecidedTransactionEndsIfOneReplicaHasForgottenIt(boolean invalidate, boolean isOtherReplicaDown) throws Throwable
    {
        Topology topology = topology(1, shard(range(0, 100), idList(1, 2, 3)), shard(range(100, 200), idList(4, 5, 6)));
        try (MockCluster cluster = MockCluster.builder().nodes(6).topology(topology).agent(NeverSlowAgent::new).build())
        {
            Node node = cluster.get(1);
            Node other = cluster.get(4);
            Keys keys = keys(10, 110);
            Txn txn = writeTxn(keys);
            TxnId txnId = node.nextTxnId(txn);
            Ranges ranges = ranges(range(0, 100));
            TxnId syncId = node.nextTxnIdWithDefaultFlags(ranges, ExclusiveSyncPoint, Range);
            cluster.networkFilter.addFilter(anyId(), anyId(), message -> message instanceof PreAccept.PreAcceptOk || message instanceof Accept.NotAccept);
            assertThrows(ExecutionException.class, () -> getUninterruptibly(CoordinateTransaction.coordinate(node, txnId, txn), 30, TimeUnit.SECONDS));
            cluster.networkFilter.clear();

            forget(cluster.get(3), keys(10), ranges, syncId);
            for (int id : new int[]{ 1, 2 })
                upsert(cluster.get(id), keys(10), ranges, syncId, LOCALLY_APPLIED_ONLY, SHARD_APPLIED_ONLY);
            if (isOtherReplicaDown)
                cluster.networkFilter.isolate(id(1));

            AsyncResult.Settable<Outcome> result = AsyncResults.settable();
            if (invalidate) Invalidate.invalidate(other, txnId, keys.toParticipants(), result.settingCallback());
            else recover(other, txnId, txn).begin((outcome, failure) -> result.settingCallback().accept(outcome, failure));
            assertEquals(ProgressToken.INVALIDATED.status, getUninterruptibly(result, 30, TimeUnit.SECONDS).asProgressToken().status);
        }
    }

    private static void upsert(Node node, Keys keys, Ranges ranges, TxnId before, SomeStatus... statuses) throws Throwable
    {
        getUninterruptibly(node.commandStores().forEach("Test", keys.toParticipants(), 1, 1, safeStore -> {
            for (SomeStatus status : statuses)
                safeStore.upsertRedundantBefore(RedundantBefore.create(ranges, before, status));
        }));
    }

    /**
     * Node 4 coordinates the transaction and node 1 invalidates it. Node 3 has just gained the range, and votes for the
     * invalidation. It forgets the transaction before it gets the proposal of node 4.
     */
    @Test
    void replicaThatHasForgottenTransactionDoesNotAcceptInvalidatedTransaction() throws Throwable
    {
        Topology topology = topology(1, shard(range(0, 100), idList(1, 2, 3)), shard(range(100, 200), idList(5, 6, 7)), shard(range(200, 300), idList(4, 5, 6)));
        try (MockCluster cluster = MockCluster.builder().nodes(7).topology(topology).agent(NeverSlowAgent::new).build())
        {
            Node node = cluster.get(4);
            Keys key = keys(10);
            Txn txn = writeTxn(keys(10, 110));
            TxnId txnId = node.nextTxnId(txn);
            Ranges ranges = ranges(range(0, 100));
            TxnId syncId = node.nextTxnIdWithDefaultFlags(ranges, ExclusiveSyncPoint, Range);

            // it gets a later time than its id, so it has to be accepted
            getUninterruptibly(cluster.get(1).coordinate(writeTxn(key)), 30, TimeUnit.SECONDS);

            CountDownLatch release = new CountDownLatch(1);
            cluster.networkFilter.addFilter(isId(ids(4, 4)), isId(ids(1, 1)), message -> message instanceof Accept);
            cluster.networkFilter.addFilter(isId(ids(4, 4)), isId(ids(3, 3)), message -> {
                if (message instanceof Accept)
                    Uninterruptibles.awaitUninterruptibly(release, 30, TimeUnit.SECONDS);
                return false;
            });
            AsyncResult<?> coordination = CoordinateTransaction.coordinate(node, txnId, txn).beginAsResult();
            spinUntilSuccess(() -> assertEquals(Status.AcceptedSlow, status(cluster.get(2), key, txnId)), 10);

            // only nodes 1 and 2 get the decision
            cluster.networkFilter.addFilter(isId(ids(1, 1)), isId(ids(2, 2)), message -> message instanceof BeginInvalidation || message instanceof Accept.NotAccept);
            cluster.networkFilter.addFilter(isId(ids(1, 1)), id -> id.id >= 3, message -> message instanceof Commit.Invalidate);
            AsyncResult.Settable<Outcome> invalidation = AsyncResults.settable();
            Invalidate.invalidate(cluster.get(1), txnId, key.toParticipants(), invalidation.settingCallback());
            assertEquals(ProgressToken.INVALIDATED, getUninterruptibly(invalidation, 30, TimeUnit.SECONDS));
            spinUntilSuccess(() -> assertEquals(Status.Invalidated, status(cluster.get(2), key, txnId)), 10);

            forget(cluster.get(3), key, ranges, syncId);
            release.countDown();
            assertThrows(ExecutionException.class, () -> getUninterruptibly(coordination, 30, TimeUnit.SECONDS));

            cluster.networkFilter.clear();
            AsyncResult.Settable<Outcome> other = AsyncResults.settable();
            Invalidate.invalidate(cluster.get(5), txnId, key.toParticipants(), other.settingCallback());
            getUninterruptibly(other, 30, TimeUnit.SECONDS);
            for (int id : new int[]{ 5, 6, 7 })
                spinUntilSuccess(() -> assertEquals(Status.Invalidated, status(cluster.get(id), keys(110), txnId)), 10);
        }
    }
}
