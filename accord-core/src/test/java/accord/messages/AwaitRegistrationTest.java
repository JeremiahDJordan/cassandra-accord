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


package accord.messages;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.local.SafeCommand;
import accord.messages.Await.AsyncAwaitComplete;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.Routable.Domain;
import accord.primitives.SaveStatus;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topologies;

import static accord.NetworkFilter.anyId;
import static accord.NetworkFilter.isId;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.topology.SelectShards.ALL;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AwaitRegistrationTest
{
    @Test
    void reportsIfOneStoreIsReadyBeforeTheOtherIsVisited() throws Throwable
    {
        Keys ready = keys(1000), blocked = keys(9000), both = keys(1000, 9000);
        try (MockCluster cluster = MockCluster.builder().nodes(3).build())
        {
            CountDownLatch unblock = new CountDownLatch(1), reported = new CountDownLatch(1);
            Node waiting = cluster.get(1), replica = cluster.get(3);
            replica.commandStores().forEach("Block", blocked.toParticipants(), 1, 1, safeStore -> awaitUninterruptibly(unblock)).begin(replica.agent());

            TxnId txnId = waiting.nextTxnIdWithDefaultFlags(both, Txn.Kind.Write, Domain.Key);
            FullRoute<?> route = waiting.computeRoute(txnId, both);
            Topologies topologies = waiting.topology().active().forEpoch(route, 1, ALL);
            cluster.networkFilter.addFilter(isId(idList(3)), isId(idList(1)), message -> {
                if (message instanceof AsyncAwaitComplete && ((AsyncAwaitComplete) message).txnId.equals(txnId))
                    reported.countDown();
                return false;
            });
            // nothing may update the transaction once it is applied
            cluster.networkFilter.addFilter(anyId(), isId(idList(3)), message -> message instanceof Request
                                                                                 && (message instanceof InformDurable || !txnId.equals(((Request) message).primaryTxnId())));

            cluster.networkFilter.addFilter(isId(idList(3)), anyId(), message -> message instanceof CheckStatus);

            waiting.send(id(3), new Await(id(3), topologies, txnId, route, Await.Until.HasStableDeps, 1, true), null);
            // the store that is not blocked has been visited once this has run after it
            getUninterruptibly(replica.commandStores().forEach("Visited", ready.toParticipants(), 1, 1, safeStore -> {}));
            waiting.coordinate(txnId, writeTxn(both)).begin((success, failure) -> {});
            AtomicReference<SaveStatus> status = new AtomicReference<>(SaveStatus.Uninitialised);
            for (int i = 0 ; i < 100 && status.get().compareTo(SaveStatus.Applied) < 0 ; ++i)
            {
                Thread.sleep(100);
                getUninterruptibly(replica.commandStores().forEach("Check", txnId, ready.toParticipants(), 1, 1, safeStore -> {
                    SafeCommand safeCommand = safeStore.ifInitialised(txnId);
                    if (safeCommand != null)
                        status.set(safeCommand.current().saveStatus());
                }));
            }
            assertTrue(status.get().compareTo(SaveStatus.Applied) >= 0, () -> "Not applied: " + status.get());

            unblock.countDown();
            // the truncation of the transaction reports as well, but only after some seconds
            assertTrue(reported.await(2, TimeUnit.SECONDS));
        }
    }

    private static void awaitUninterruptibly(CountDownLatch latch)
    {
        try
        {
            latch.await();
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
    }
}
