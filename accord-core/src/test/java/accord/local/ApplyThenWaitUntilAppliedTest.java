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

package accord.local;

import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import accord.api.MessageSink;
import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.durability.DurabilityService.SyncLocal;
import accord.local.durability.DurabilityService.SyncReadable;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.messages.ApplyThenWaitUntilApplied;
import accord.messages.ReadData.ReadOk;
import accord.messages.Reply;
import accord.messages.ReplyContext;
import accord.primitives.Deps;
import accord.primitives.FullRoute;
import accord.primitives.PartialDeps;
import accord.primitives.PartialTxn;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.utils.async.AsyncChainUtils;
import accord.utils.async.AsyncResult;
import com.google.common.collect.ImmutableSortedMap;
import org.junit.jupiter.api.Assertions;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.impl.mock.MockStore.RESULT;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;

/**
 * A sync point of epoch 1 executed in a later epoch, on a replica that gained the range in epoch 2
 */
public class ApplyThenWaitUntilAppliedTest
{
    private static final Range RANGE = IntKey.range(0, 100);
    private static final Ranges RANGES = Ranges.single(RANGE);
    private static final Topology TOPOLOGY1 = topology(1, shard(RANGE, idList(1, 2, 3), idSet(1, 2, 3)));
    private static final Topology TOPOLOGY2 = topology(2, shard(RANGE, idList(2, 3, 4), idSet(2, 3, 4)));
    private static final Topology TOPOLOGY3 = topology(3, shard(RANGE, idList(2, 3, 5), idSet(2, 3, 5)));
    private static final TxnId DEP = syncPoint(1, 100);
    private static final TxnId SYNC_ID = syncPoint(1, 200);
    private static final TxnId BOOTSTRAP = syncPoint(2, 300);

    private static TxnId syncPoint(long epoch, long hlc)
    {
        return new TxnId(epoch, hlc, 0, Txn.Kind.ExclusiveSyncPoint, Domain.Range, id(1));
    }

    @Test
    void unavailableBeforeBootstrap()
    {
        Assertions.assertEquals(RANGES, process(createNode4(), SYNC_ID, 1, 2).unavailable);
    }

    @Test
    void availableAfterBootstrap()
    {
        Node node = createNode4();
        bootstrap(node);
        assertAvailable(process(node, SYNC_ID, 1, 2));
    }

    /**
     * a replica that has applied the sync point must not count as durable itself before it has bootstrapped
     */
    @Test
    void notDurableToSelfBeforeBootstrap()
    {
        Node node = createNode4();
        AsyncResult<?> durable = node.durability().sync("Test", Txn.Kind.ExclusiveSyncPoint, RANGES, SyncLocal.Self, SyncRemote.NoRemote, SyncReadable.UnknownReadable, 1, TimeUnit.HOURS);
        process(node, SYNC_ID, 1, 2);
        Assertions.assertFalse(durable.isDone());

        bootstrap(node);
        process(node, BOOTSTRAP, 2, 2);
        Assertions.assertTrue(durable.isDone());
    }

    /**
     * a replica that refuses requests hasn't applied the sync point, so it must not answer that it is only unavailable. If it loses
     * the range in epoch 3 it is still counted in epoch 2
     */
    @Test
    void failsWhenRefusing()
    {
        Node node = createNode4();
        CommandStore store = node.commandStores().all()[0];
        store.execute((ExecutionContext.Empty) () -> "Test", safeStore -> store.unsafeRefuseRequests(safeStore, RANGES));
        assertRefused(node, SYNC_ID, 1, 2);
        node.topology().reportTopology(TOPOLOGY3);
        assertRefused(node, SYNC_ID, 1, 3);
        // must not prevent epoch 2 from retiring
        assertAvailable(process(node, syncPoint(3, 400), 2, 3));
    }

    private static void assertAvailable(ReadOk ok)
    {
        Assertions.assertTrue(ok.unavailable == null || ok.unavailable.isEmpty(), ok::toString);
    }

    private static Node createNode4()
    {
        MockCluster.Clock clock = new MockCluster.Clock(100);
        Node node = createNode(id(4), TOPOLOGY1, Mockito.mock(MessageSink.class), clock, new TestAgent(clock), new ShardDistributor.EvenSplit<>(1, ignore -> new IntKey.Splitter()));
        node.topology().reportTopology(TOPOLOGY2);
        return node;
    }

    private static void bootstrap(Node node)
    {
        CommandStore store = node.commandStores().all()[0];
        store.execute((ExecutionContext.Empty) () -> "Test", safeStore -> store.markBootstrapping(safeStore, ImmutableSortedMap.of(BOOTSTRAP, RANGES)));
        AsyncChainUtils.awaitUninterruptibly(store.markSafeToRead(BOOTSTRAP, BOOTSTRAP, RANGES));
    }

    private static ReadOk process(Node node, TxnId syncId, long minEpoch, long executeAtEpoch)
    {
        ArgumentCaptor<Reply> reply = ArgumentCaptor.forClass(Reply.class);
        Mockito.verify(send(node, syncId, minEpoch, executeAtEpoch)).reply(any(), any(), reply.capture(), any());
        Assertions.assertTrue(reply.getValue() instanceof ReadOk, () -> String.valueOf(reply.getValue()));
        return (ReadOk) reply.getValue();
    }

    private static void assertRefused(Node node, TxnId syncId, long minEpoch, long executeAtEpoch)
    {
        Mockito.verify(send(node, syncId, minEpoch, executeAtEpoch)).reply(any(), any(), isNull(), any(LogFaultException.class));
    }

    private static ReplyContext send(Node node, TxnId syncId, long minEpoch, long executeAtEpoch)
    {
        FullRoute<?> route = RANGES.toRoute(IntKey.routing(50));
        PartialTxn txn = node.agent().emptySystemTxn(syncId.kind(), syncId.domain()).intersecting(route, true);
        PartialDeps deps = Deps.builder(true).add(RANGE, DEP).build().intersecting(route);

        ReplyContext replyContext = Mockito.mock(ReplyContext.class);
        ApplyThenWaitUntilApplied.SerializerSupport.create(syncId, route, minEpoch, syncId, executeAtEpoch, route, txn, deps, null, RESULT)
                                                   .process(node, id(1), replyContext);
        return replyContext;
    }
}
