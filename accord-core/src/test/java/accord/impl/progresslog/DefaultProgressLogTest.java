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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.ProgressLog.BlockedUntil;
import accord.coordinate.Infer.InvalidIf;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.CommandStores.LatentStoreSelector;
import accord.local.Node;
import accord.local.SafeCommandStore;
import accord.local.TimeService;
import accord.messages.Apply;
import accord.messages.Await;
import accord.messages.CheckStatus;
import accord.messages.Commit;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.messages.Request;
import accord.primitives.Keys;
import accord.primitives.Routable;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.topology.TopologyException;

import static accord.NetworkFilter.anyId;
import static accord.NetworkFilter.isId;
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
        }

        @Override
        public long slowCoordinatorDelay(Node node, SafeCommandStore safeStore, TxnId txnId, TimeUnit units, int attempt)
        {
            return units.convert(2, TimeUnit.MINUTES);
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
