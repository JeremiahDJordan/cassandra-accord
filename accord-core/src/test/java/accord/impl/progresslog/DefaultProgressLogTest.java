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

import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.AsyncExecutor;
import accord.api.ProgressLog.BlockedUntil;
import accord.coordinate.Infer.InvalidIf;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.impl.mock.Network;
import accord.impl.mock.SimpleMessageSink;
import accord.local.CommandStore;
import accord.local.CommandStores.LatentStoreSelector;
import accord.local.Node;
import accord.local.SafeCommandStore;
import accord.local.TimeService;
import accord.messages.Apply;
import accord.messages.Await;
import accord.messages.Await.AsyncAwaitComplete;
import accord.messages.BeginRecovery;
import accord.messages.Callback;
import accord.messages.CheckStatus;
import accord.messages.Commit;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.messages.Request;
import accord.primitives.Ballot;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.SaveStatus;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.topology.TopologyException;
import accord.topology.TopologyManager;
import accord.utils.async.Cancellable;

import static accord.NetworkFilter.anyId;
import static accord.NetworkFilter.isId;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DefaultProgressLogTest
{
    private static class RefusedMessageSink extends SimpleMessageSink
    {
        private final BlockingQueue<Long> refused;

        private RefusedMessageSink(Node.Id node, Network network, BlockingQueue<Long> refused)
        {
            super(node, network);
            this.refused = refused;
        }

        @Override
        public Cancellable send(Node.Id to, Request request, int attempt, AsyncExecutor executor, Callback callback)
        {
            if (request instanceof PreAccept || request.primaryTxnId() == null || !request.primaryTxnId().is(Txn.Kind.Write))
                return super.send(to, request, attempt, executor, callback);

            // A single attempt can contact several replicas.
            if (request instanceof CheckStatus && node.equals(id(2)) && to.equals(id(1)))
                refused.offer(System.nanoTime());
            executor.execute(() -> callback.onFailure(to, null));
            return null;
        }
    }

    @Test
    void catchUpRetriesWithDelayIfRefused() throws Throwable
    {
        Keys keys = keys(150);
        Range range = range(100, 200);
        Topology topology = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        BlockingQueue<Long> refused = new ArrayBlockingQueue<>(2);
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(3)
                                              .topology(topology)
                                              .messageSink((id, network) -> new RefusedMessageSink(id, network, refused))
                                              .build())
        {
            Node node = cluster.get(2);
            getUninterruptibly(node.commandStores().forEach("Test", keys.toParticipants(), 1, 1, safeStore -> {
                ((DefaultProgressLog) safeStore.progressLog()).setModeExclusive(safeStore, DefaultProgressLog.ModeFlag.CATCH_UP);
            }));

            cluster.get(1).coordinate(writeTxn(keys)).beginAsResult();
            Long first = refused.poll(10, TimeUnit.SECONDS);
            Assertions.assertNotNull(first, "No status request");
            Long retry = refused.poll(10, TimeUnit.SECONDS);
            Assertions.assertNotNull(retry, "No retry");
            Assertions.assertTrue(retry - first >= TimeUnit.MILLISECONDS.toNanos(500), "Retried without delay");
        }
    }

    /**
     * Recovers one transaction every second for a few attempts, and then only after minutes; leaves the others alone
     */
    private static class SlowRecoveryAgent extends TestAgent
    {
        private final AtomicReference<TxnId> txnId;
        private final int attempts;
        private final CountDownLatch waiting;

        private SlowRecoveryAgent(TimeService time, AtomicReference<TxnId> txnId, int attempts, CountDownLatch waiting)
        {
            super(time);
            this.txnId = txnId;
            this.attempts = attempts;
            this.waiting = waiting;
        }

        @Override
        public long slowCoordinatorDelay(Node node, SafeCommandStore safeStore, TxnId id, TimeUnit units, int attempt)
        {
            if (id.equals(txnId.get()))
            {
                if (attempt <= attempts)
                    return units.convert(1, TimeUnit.SECONDS);
                waiting.countDown();
            }
            return units.convert(2, TimeUnit.MINUTES);
        }

        @Override
        public boolean isSlowCoordinator(long elapsed, TimeUnit units, TxnId id, int attempt)
        {
            return false;
        }
    }

    /**
     * Coordinates a transaction that only {@code nodeId} applies, and that the others cannot learn from it
     */
    private static TxnId applyOnlyOn(MockCluster cluster, int nodeId, Keys keys) throws InterruptedException
    {
        CountDownLatch isolated = new CountDownLatch(1);
        cluster.networkFilter.addFilter(isId(idList(nodeId)), anyId(), message -> {
            if (message instanceof Apply)
                isolated.countDown();
            return isolated.getCount() == 0;
        });
        TxnId txnId = cluster.get(nodeId).nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Routable.Domain.Key);
        cluster.get(nodeId).coordinate(txnId, writeTxn(keys)).begin((success, failure) -> {});
        Assertions.assertTrue(isolated.await(10, TimeUnit.SECONDS));
        return txnId;
    }

    private static void recover(Node node, TxnId txnId, Keys keys) throws TopologyException
    {
        node.recover(txnId, InvalidIf.NotKnownToBeInvalid, node.computeRoute(txnId, keys), LatentStoreSelector.standard()).begin((success, failure) -> {});
    }

    private static boolean isFor(Message message, Class<? extends Request> type, TxnId txnId)
    {
        return type.isInstance(message) && txnId.equals(type.cast(message).primaryTxnId());
    }

    @Test
    void recoversOnceReadyToExecute() throws Throwable
    {
        recoversOnceReadyToExecute(false);
    }

    @Test
    void anotherReplicaRecoversIfTheFirstFails() throws Throwable
    {
        recoversOnceReadyToExecute(true);
    }

    private static void recoversOnceReadyToExecute(boolean firstFails) throws Throwable
    {
        Keys blockedKeys = keys(9000);
        // the home key is ready to execute at once, only the other one waits for the earlier transaction
        Keys keys = keys(1000, 9000);
        AtomicReference<TxnId> txnId = new AtomicReference<>();
        AtomicReference<Node.Id> lastToRecover = new AtomicReference<>();
        CountDownLatch waitingForTimer = new CountDownLatch(2), applied = new CountDownLatch(1);
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(3)
                                              .agent(time -> new SlowRecoveryAgent(time, txnId, 4, waitingForTimer))
                                              .build())
        {
            TxnId earlier = applyOnlyOn(cluster, 1, blockedKeys);
            Node node = cluster.get(2);
            txnId.set(node.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Routable.Domain.Key));
            cluster.networkFilter.addFilter(anyId(), anyId(), message -> {
                if (isFor(message, Apply.class, txnId.get()))
                    applied.countDown();
                if (isFor(message, BeginRecovery.class, txnId.get()))
                    lastToRecover.set(((BeginRecovery) message).ballot.node);
                return false;
            });
            node.coordinate(txnId.get(), writeTxn(keys)).begin((success, failure) -> {});
            Assertions.assertTrue(waitingForTimer.await(30, TimeUnit.SECONDS));
            Assertions.assertEquals(1, applied.getCount());

            Node.Id first = lastToRecover.get();
            if (firstFails)
                cluster.networkFilter.addFilter(first::equals, anyId(), message -> isFor(message, CheckStatus.class, txnId.get()));

            recover(node, earlier, blockedKeys);
            Assertions.assertTrue(applied.await(10, TimeUnit.SECONDS), "Not recovered");
        }
    }

    /**
     * Asks for a missing transaction after a second, and then waits minutes for an answer to come by itself
     */
    private static class SlowAwaitAgent extends TestAgent
    {
        private SlowAwaitAgent(TimeService time)
        {
            super(time);
            slowCoordinatorDelaySeconds = 120;
        }

        @Override
        public long slowAwaitDelay(Node node, SafeCommandStore safeStore, TxnId txnId, int attempt, BlockedUntil retrying, TimeUnit units)
        {
            return units.convert(2, TimeUnit.MINUTES);
        }
    }

    @Test
    void fetchesOnceTheHomeKeyReports() throws Throwable
    {
        Keys blockedKeys = keys(4000), keys = keys(1000, 4000);
        CountDownLatch waitsForHome = new CountDownLatch(1), fetched = new CountDownLatch(1);
        AtomicReference<TxnId> txnId = new AtomicReference<>();
        AtomicBoolean undecided = new AtomicBoolean(true);
        Topology topology = topology(1, shard(range(0, 3000), idList(1, 2, 3), idSet(1, 2, 3)),
                                        shard(range(3000, 6000), idList(4, 5, 6), idSet(4, 5, 6)));
        try (MockCluster cluster = MockCluster.builder().nodes(6).topology(topology).agent(SlowAwaitAgent::new).build())
        {
            Node node = cluster.get(1), replica = cluster.get(4);
            txnId.set(node.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Routable.Domain.Key));
            cluster.networkFilter.addFilter(anyId(), anyId(), message -> {
                if (!(message instanceof Request) || !txnId.get().equals(((Request) message).primaryTxnId()))
                    return false;
                if (message instanceof Await && ((Await) message).callbackId == WaitingState.AWAITING_HOME_KEY_CALLBACKID)
                    waitsForHome.countDown();
                return undecided.get() && !(message instanceof PreAccept || message instanceof Await);
            });
            // the replica only learns the outcome if it asks for it
            cluster.networkFilter.addFilter(anyId(), isId(idList(4)), message -> isFor(message, Commit.class, txnId.get())
                                                                                 || isFor(message, Apply.class, txnId.get()));
            cluster.networkFilter.addFilter(isId(idList(4)), anyId(), message -> {
                if (isFor(message, CheckStatus.class, txnId.get()))
                    fetched.countDown();
                return false;
            });

            node.coordinate(txnId.get(), writeTxn(keys)).begin((success, failure) -> {});
            getUninterruptibly(replica.commandStores().forEach("Visited", blockedKeys.toParticipants(), 1, 1, safeStore -> {}));
            replica.coordinate(writeTxn(blockedKeys)).beginAsResult();
            Assertions.assertTrue(waitsForHome.await(10, TimeUnit.SECONDS), "Not waiting for the home key");
            Assertions.assertEquals(1, fetched.getCount());

            Thread.sleep(500);
            undecided.set(false);
            recover(node, txnId.get(), keys);
            Assertions.assertTrue(fetched.await(10, TimeUnit.SECONDS), "Not fetched");
        }
    }

    @Test
    void doesNotRecoverUntilAllShardsAreReadyToExecute() throws Throwable
    {
        // the home key is ready to execute at once, the other two wait for an earlier transaction each
        Keys firstKeys = keys(4000), secondKeys = keys(7000), keys = keys(1000, 4000, 7000);
        AtomicReference<TxnId> txnId = new AtomicReference<>();
        AtomicInteger recoveries = new AtomicInteger();
        CountDownLatch waitingForTimer = new CountDownLatch(3), reported = new CountDownLatch(1), applied = new CountDownLatch(1);
        Topology topology = topology(1, shard(range(0, 3000), idList(1, 2, 3), idSet(1, 2, 3)),
                                        shard(range(3000, 6000), idList(4, 5, 6), idSet(4, 5, 6)),
                                        shard(range(6000, 9000), idList(7, 8, 9), idSet(7, 8, 9)));
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(9)
                                              .topology(topology)
                                              .agent(time -> new SlowRecoveryAgent(time, txnId, 4, waitingForTimer))
                                              .build())
        {
            TxnId firstEarlier = applyOnlyOn(cluster, 4, firstKeys);
            TxnId secondEarlier = applyOnlyOn(cluster, 7, secondKeys);
            Node node = cluster.get(1);
            txnId.set(node.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Routable.Domain.Key));
            cluster.networkFilter.addFilter(anyId(), anyId(), message -> {
                if (isFor(message, BeginRecovery.class, txnId.get()))
                    recoveries.incrementAndGet();
                if (isFor(message, Apply.class, txnId.get()))
                    applied.countDown();
                if (message instanceof AsyncAwaitComplete && ((AsyncAwaitComplete) message).txnId.equals(txnId.get()) && ((AsyncAwaitComplete) message).callbackId == HomeState.AWAITING_EXECUTION_CALLBACKID)
                    reported.countDown();
                return false;
            });
            node.coordinate(txnId.get(), writeTxn(keys)).begin((success, failure) -> {});
            Assertions.assertTrue(waitingForTimer.await(30, TimeUnit.SECONDS));

            int before = recoveries.get();
            recover(cluster.get(5), firstEarlier, firstKeys);
            Assertions.assertTrue(reported.await(10, TimeUnit.SECONDS), "Not reported");
            Thread.sleep(3000);
            Assertions.assertEquals(before, recoveries.get());

            recover(cluster.get(8), secondEarlier, secondKeys);
            Assertions.assertTrue(applied.await(10, TimeUnit.SECONDS), "Not recovered");
        }
    }

    @Test
    void recoversOnceMoreIfReadyToExecuteButUnsafeToRead() throws Throwable
    {
        Keys keys = keys(1000);
        AtomicReference<TxnId> txnId = new AtomicReference<>();
        Set<Ballot> recoveries = ConcurrentHashMap.newKeySet();
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(3)
                                              .agent(time -> new SlowRecoveryAgent(time, txnId, 1, new CountDownLatch(1)))
                                              .build())
        {
            for (Node node : cluster)
                getUninterruptibly(node.commandStores().forEach("Test", keys.toParticipants(), 1, 1, safeStore -> safeStore.markUnsafeToRead(Ranges.of(range(0, 10000)))));

            Node node = cluster.get(1);
            txnId.set(node.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Routable.Domain.Key));
            cluster.networkFilter.addFilter(anyId(), anyId(), message -> {
                if (isFor(message, BeginRecovery.class, txnId.get()))
                    recoveries.add(((BeginRecovery) message).ballot);
                return false;
            });
            node.coordinate(txnId.get(), writeTxn(keys)).begin((success, failure) -> {});
            Thread.sleep(8000);
            // each replica recovers with its timer and once more
            Assertions.assertTrue(recoveries.size() >= 2 && recoveries.size() <= 6, recoveries.size() + " recoveries");
        }
    }

    @Test
    public void testTimersAnHourApart()
    {
        MockCluster.Clock clock = new MockCluster.Clock(1);
        Node node = mock(Node.class);
        CommandStore store = mock(CommandStore.class);
        TopologyManager topology = mock(TopologyManager.class);
        when(topology.epoch()).thenReturn(1L);
        when(node.topology()).thenReturn(topology);
        when(node.recentElapsed(MICROSECONDS)).thenAnswer(ignore -> MILLISECONDS.toMicros(clock.now()));
        TestAgent agent = new TestAgent.RethrowAgent(clock);
        when(node.agent()).thenReturn(agent);
        when(store.agent()).thenReturn(agent);

        DefaultProgressLog log = new DefaultProgressLog(node, store);
        log.unsafeStart();
        TxnState state = log.ensure(clock.idForNode(1, 1));
        state.waiting().setBlockedUntil(null, log, BlockedUntil.CanApply);
        clock.increment(HOURS.toMillis(1));
        state.home().set(null, log, HomePhase.Undecided, Progress.Queued);
        log.accept(null);

        state.waiting().record(log, SaveStatus.Applied);
        Assertions.assertFalse(log.isWaitingStateActive(state.txnId));
        Assertions.assertEquals(1, log.pendingHome());
    }
}
