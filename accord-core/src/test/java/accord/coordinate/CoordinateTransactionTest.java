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

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import accord.api.LocalListeners;
import accord.api.Result;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockStore;
import accord.local.BootstrapReason;
import accord.local.LogFaultException;
import accord.local.MapReduceCommandStores.Refuse;
import accord.local.Node;
import accord.local.SafeCommand;
import accord.local.SafeCommandStore;
import accord.local.UniqueTimeService.AtomicUniqueAutoStaleTimes;
import accord.messages.AbstractRequest;
import accord.messages.Accept;
import accord.messages.BeginInvalidation;
import accord.primitives.Keys;
import accord.primitives.ProgressToken;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.utils.async.AsyncResult;
import accord.utils.async.AsyncResults;

import static accord.NetworkFilter.anyId;
import static accord.NetworkFilter.isId;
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
import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.Routable.Domain.Range;
import static accord.primitives.Txn.Kind.Read;
import static accord.primitives.Txn.Kind.VisibilitySyncPoint;
import static accord.primitives.Txn.Kind.Write;
import static accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithDeps;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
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

    private static Outcome invalidate(Node node, TxnId txnId, Keys keys) throws Throwable
    {
        AsyncResult.Settable<Outcome> result = AsyncResults.settable();
        Invalidate.invalidate(node, txnId, keys.toParticipants(), result.settingCallback());
        return getUninterruptibly(result, 30, TimeUnit.SECONDS);
    }

    private static void assertRefused(Executable executable)
    {
        assertEquals(LogFaultException.class, assertThrows(ExecutionException.class, executable).getCause().getClass());
    }

    // it only accepts all requests again after a visibility sync point
    private static void rebootstrapUntilItRefusesDepsRequests(MockCluster cluster, Node node, Keys keys) throws Throwable
    {
        cluster.networkFilter.addFilter(node.id()::equals, anyId(), message -> message instanceof AbstractRequest && ((AbstractRequest<?, ?>) message).txnId.is(VisibilitySyncPoint));
        getUninterruptibly(node.commandStores().rebootstrap(node, BootstrapReason.LOG_INCOMPLETE).refusing, 30, TimeUnit.SECONDS);
        spinUntilSuccess(() -> assertEquals(Refuse.DEPS, refuses(node, keys)), 90);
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
}
