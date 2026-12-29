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

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.jupiter.api.Test;

import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.local.SafeCommand;
import accord.local.SafeCommandStore;
import accord.local.TimeService;
import accord.messages.Accept;
import accord.messages.Apply;
import accord.messages.BeginRecovery;
import accord.messages.Commit;
import accord.messages.PreAccept;
import accord.messages.Request;
import accord.messages.StableThenRead;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.ProgressToken;
import accord.primitives.Ranges;
import accord.primitives.Status;
import accord.primitives.SyncPoint;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.utils.async.AsyncResult;
import accord.utils.async.AsyncResults;

import static accord.NetworkFilter.anyId;
import static accord.NetworkFilter.isId;
import static accord.Utils.idList;
import static accord.Utils.ids;
import static accord.Utils.ranges;
import static accord.Utils.shard;
import static accord.Utils.spinUntilSuccess;
import static accord.Utils.topology;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.primitives.Routable.Domain.Range;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class RecoverAfterLaterTransactionTest
{
    /**
     * Nodes 3, 4 and 5 accept a transaction with a later time before they know the recovered one, so it doesn't witness it.
     * It is applied, and truncated by a sync point with an id between the two. The recovery then contacts nodes 1, 2 and 3.
     */
    @Test
    void recoveryDoesNotCommitBeforeLaterTransactionThatWasAppliedWithoutIt() throws Throwable
    {
        Topology topology = topology(1, shard(range(0, 100), idList(1, 2, 3, 4, 5)), shard(range(100, 200), idList(6, 7, 8)));
        try (MockCluster cluster = MockCluster.builder().nodes(8).topology(topology).agent(NeverSlowAgent::new).build())
        {
            Keys keys = keys(10);
            Txn txn = writeTxn(keys);
            Ranges ranges = ranges(range(0, 100));
            FullRoute<?> route = keys.toRoute(IntKey.routing(10));
            TxnId laterId = cluster.get(7).nextTxnId(txn);
            Thread.sleep(2);
            TxnId conflictId = cluster.get(6).nextTxnId(txn);
            Thread.sleep(2);
            TxnId syncId = cluster.get(5).nextTxnIdWithDefaultFlags(ranges, ExclusiveSyncPoint, Range);
            Thread.sleep(2);
            TxnId txnId = cluster.get(6).nextTxnId(txn);

            // the later transaction gets a later time because of this one, but not on node 1, which doesn't know it
            cluster.networkFilter.addFilter(isId(ids(6, 6)), isId(ids(1, 1)), message -> message instanceof Request && conflictId.equals(((Request) message).primaryTxnId()));
            getUninterruptibly(CoordinateTransaction.coordinate(cluster.get(6), conflictId, txn), 30, TimeUnit.SECONDS);

            CountDownLatch commitLater = new CountDownLatch(1);
            cluster.networkFilter.addFilter(isId(ids(7, 7)), isId(ids(1, 1)), message -> message instanceof Accept);
            cluster.networkFilter.addFilter(isId(ids(7, 7)), isId(ids(2, 2)), message -> message instanceof PreAccept || message instanceof Accept);
            cluster.networkFilter.addFilter(isId(ids(7, 7)), anyId(), message -> {
                if (message instanceof Commit || message instanceof StableThenRead || message instanceof Apply)
                    Uninterruptibles.awaitUninterruptibly(commitLater, 30, TimeUnit.SECONDS);
                return false;
            });
            AsyncResult<?> later = CoordinateTransaction.coordinate(cluster.get(7), laterId, txn).beginAsResult();
            for (int id : new int[]{ 3, 4, 5 })
                spinUntilSuccess(() -> assertEquals(Status.AcceptedSlow, status(cluster.get(id), keys, laterId)), 10);

            // only nodes 1 and 2 pre-accept it, and it isn't decided
            cluster.networkFilter.addFilter(isId(ids(6, 6)), isId(ids(3, 5)), message -> message instanceof PreAccept);
            cluster.networkFilter.addFilter(isId(ids(6, 6)), anyId(), message -> message instanceof Accept.NotAccept);
            assertThrows(ExecutionException.class, () -> getUninterruptibly(CoordinateTransaction.coordinate(cluster.get(6), txnId, txn), 30, TimeUnit.SECONDS));

            commitLater.countDown();
            getUninterruptibly(later, 30, TimeUnit.SECONDS);
            // node 1 needs the transaction before it
            AsyncResult.Settable<Outcome> conflict = AsyncResults.settable();
            Recover.recover(cluster.get(8), conflictId, txn, route, false, conflict.settingCallback());
            getUninterruptibly(conflict, 30, TimeUnit.SECONDS);
            for (int id = 1; id <= 5; ++id)
            {
                Node node = cluster.get(id);
                spinUntilSuccess(() -> assertEquals(Status.Applied, status(node, keys, laterId)), 10);
            }

            SyncPoint sync = getUninterruptibly(CoordinateSyncPoint.exclusive(cluster.get(5), syncId, ranges), 30, TimeUnit.SECONDS);
            getUninterruptibly(ExecuteSyncPoint.coordinate(cluster.get(5), sync, 1).onDone(), 30, TimeUnit.SECONDS);
            for (int id = 1; id <= 5; ++id)
            {
                Node node = cluster.get(id);
                spinUntilSuccess(() -> assertEquals(Status.Truncated, status(node, keys, laterId)), 10);
            }

            cluster.networkFilter.addFilter(isId(ids(8, 8)), isId(ids(4, 5)), message -> message instanceof BeginRecovery);
            AsyncResult.Settable<Outcome> recovery = AsyncResults.settable();
            Recover.recover(cluster.get(8), txnId, txn, route, false, recovery.settingCallback());
            assertEquals(ProgressToken.INVALIDATED.status, getUninterruptibly(recovery, 30, TimeUnit.SECONDS).asProgressToken().status);
        }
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

    // so that no node recovers a transaction by itself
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
    }
}
