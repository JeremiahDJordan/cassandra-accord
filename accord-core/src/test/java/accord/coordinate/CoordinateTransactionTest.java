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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import accord.api.LocalListeners;
import accord.api.ProgressLog;
import accord.api.Result;
import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockStore;
import accord.local.CommandStores.LatentStoreSelector;
import accord.local.LogFaultException;
import accord.local.Node;
import accord.local.RedundantBefore;
import accord.local.RedundantStatus.SomeStatus;
import accord.local.SafeCommand;
import accord.local.SafeCommandStore;
import accord.local.TimeService;
import accord.messages.AbstractRequest;
import accord.messages.Accept;
import accord.messages.Apply;
import accord.messages.BeginInvalidation;
import accord.messages.BeginRecovery;
import accord.messages.Commit;
import accord.messages.MessageType;
import accord.messages.PreAccept;
import accord.messages.StableThenRead;
import accord.primitives.Ballot;
import accord.primitives.Keys;
import accord.primitives.ProgressToken;
import accord.primitives.Ranges;
import accord.primitives.Status;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncResult;
import accord.utils.async.AsyncResults;

import static accord.NetworkFilter.anyId;
import static accord.NetworkFilter.isId;
import static accord.NetworkFilter.isMessageType;
import static accord.Utils.id;
import static accord.Utils.idList;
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
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.primitives.Txn.Kind.Read;
import static accord.primitives.Txn.Kind.Write;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class CoordinateTransactionTest
{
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

    private TxnId coordinate(Node node, long clock, Keys keys) throws Throwable
    {
        TxnId txnId = node.nextTxnIdWithDefaultFlags(keys, Write, Key);
        txnId = new TxnId(txnId.epoch(), txnId.hlc() + clock, 0, Write, Key, txnId.node);
        Txn txn = writeTxn(keys);
        Result result = getUninterruptibly(CoordinateTransaction.coordinate(node, txnId, txn));
        assertEquals(MockStore.RESULT, result);
        return txnId;
    }

    @Test
    void multiKeyTest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(6).maxKey(600).build())
        {
            Node node = cluster.get(1);
            assertNotNull(node);

            TxnId txnId1 = coordinate(node, 100, keys(50, 350, 550));
            TxnId txnId2 = coordinate(node, 150, keys(250, 350, 450));
            TxnId txnId3 = coordinate(node, 125, keys(50, 60, 70, 80, 350, 550));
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

    private static void forget(Node node, Keys keys, Ranges ranges, TxnId before) throws Throwable
    {
        upsert(node, keys, ranges, before, UNREADY_ONLY, SHARD_APPLIED_ONLY);
    }

    private static void upsert(Node node, Keys keys, Ranges ranges, TxnId before, SomeStatus... statuses) throws Throwable
    {
        getUninterruptibly(node.commandStores().forEach("Test", keys.toParticipants(), 1, 1, safeStore -> {
            for (SomeStatus status : statuses)
                safeStore.upsertRedundantBefore(RedundantBefore.create(ranges, before, status));
        }));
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

    private static final Topology REJECTING1 = topology(1, shard(range(0, 100), idList(1, 2, 3)));
    private static final Topology REJECTING2 = topology(2, shard(range(0, 100), idList(1, 2, 3)));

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

    private static Outcome invalidate(Node node, TxnId txnId, Keys keys) throws Throwable
    {
        AsyncResult.Settable<Outcome> result = AsyncResults.settable();
        Invalidate.invalidate(node, txnId, keys.toParticipants(), result.settingCallback());
        return getUninterruptibly(result, 30, TimeUnit.SECONDS);
    }
}
