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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.impl.progresslog.DefaultProgressLog.ModeFlag;
import accord.local.Node;
import accord.messages.BeginRecovery;
import accord.messages.PreAccept;
import accord.messages.PreAccept.PreAcceptReply;
import accord.primitives.Keys;
import accord.primitives.TxnId;

import static accord.NetworkFilter.anyId;
import static accord.NetworkFilter.isId;
import static accord.Utils.idList;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.Txn.Kind.Write;

public class CatchUpTest
{
    private static final Keys KEYS = keys(10);

    @Test
    void newTransactionIsLeftToItsCoordinator() throws Exception
    {
        Assertions.assertFalse(isRecovered(0, 1));
    }

    @Test
    void oldTransactionIsRecoveredAtOnce() throws Exception
    {
        Assertions.assertTrue(isRecovered(TimeUnit.MINUTES.toMillis(1), 5));
    }

    /**
     * The coordinator is slow after the first round, and the other replicas are catching up
     */
    private static boolean isRecovered(long ageMillis, int waitSeconds) throws Exception
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).replication(3).build())
        {
            for (Node node : cluster.nodes(2, 3))
            {
                ((TestAgent) node.agent()).slowCoordinatorDelaySeconds = 10;
                node.commandStores().forAllUnsafe(store -> ((DefaultProgressLog) store.unsafeProgressLog()).setMode(ModeFlag.CATCH_UP));
            }

            Node coordinator = cluster.get(1);
            TxnId now = coordinator.nextTxnIdWithDefaultFlags(KEYS, Write, Key);
            TxnId txnId = new TxnId(now.epoch(), now.hlc() - ageMillis, 0, Write, Key, now.node);
            CountDownLatch asked = new CountDownLatch(2), recovering = new CountDownLatch(1);
            cluster.networkFilter.addFilter(isId(idList(2, 3)), anyId(), message -> {
                if (message instanceof BeginRecovery && ((BeginRecovery) message).txnId.equals(txnId))
                    recovering.countDown();
                return false;
            });
            cluster.networkFilter.addFilter(isId(idList(1)), isId(idList(2, 3)), message -> {
                if (!(message instanceof PreAccept))
                    return true;
                if (((PreAccept) message).txnId.equals(txnId))
                    asked.countDown();
                return false;
            });
            cluster.networkFilter.addFilter(isId(idList(2, 3)), isId(idList(1)), message -> !(message instanceof PreAcceptReply));

            coordinator.coordinate(txnId, writeTxn(KEYS)).begin((success, failure) -> {});
            Assertions.assertTrue(asked.await(10, TimeUnit.SECONDS));
            return recovering.await(waitSeconds, TimeUnit.SECONDS);
        }
    }
}
