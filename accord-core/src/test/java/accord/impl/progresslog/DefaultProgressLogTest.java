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

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
import accord.local.CommandStores.LatentStoreSelector;
import accord.local.Node;
import accord.local.SafeCommandStore;
import accord.local.TimeService;
import accord.messages.Apply;
import accord.messages.Await;
import accord.messages.Callback;
import accord.messages.CheckStatus;
import accord.messages.Commit;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.messages.Request;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.Routable;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.topology.TopologyException;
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

    private static void recover(Node node, TxnId txnId, Keys keys) throws TopologyException
    {
        node.recover(txnId, InvalidIf.NotKnownToBeInvalid, node.computeRoute(txnId, keys), LatentStoreSelector.standard()).begin((success, failure) -> {});
    }

    private static boolean isFor(Message message, Class<? extends Request> type, TxnId txnId)
    {
        return type.isInstance(message) && txnId.equals(type.cast(message).primaryTxnId());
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
}
