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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import accord.api.MessageSink;
import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.messages.ApplyThenWaitUntilApplied;
import accord.messages.ReadData.ReadOk;
import accord.messages.Reply;
import accord.messages.ReplyContext;
import accord.messages.WaitUntilApplied;
import accord.primitives.Deps;
import accord.primitives.FullRoute;
import accord.primitives.PartialTxn;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.impl.mock.MockStore.RESULT;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;

public class WaitUntilAppliedTest
{
    private static final Range RANGE = IntKey.range(0, 100);
    private static final Ranges RANGES = Ranges.single(RANGE);
    private static final Topology TOPOLOGY1 = topology(1, shard(RANGE, idList(1, 2, 3)));
    private static final Topology TOPOLOGY2 = topology(2, shard(RANGE, idList(2, 3, 4)));

    /**
     * a replica that refuses requests hasn't applied the sync point, so it must not answer that it is only unavailable
     */
    @Test
    void failsWhenRefusing()
    {
        MockCluster.Clock clock = new MockCluster.Clock(100);
        Node node = createNode(id(1), TOPOLOGY1, Mockito.mock(MessageSink.class), clock, new TestAgent(clock), new ShardDistributor.EvenSplit<>(1, ignore -> new IntKey.Splitter()));
        CommandStore store = node.commandStores().all()[0];
        store.execute((ExecutionContext.Empty) () -> "Test", safeStore -> store.unsafeRefuseRequests(safeStore, RANGES));
        Mockito.verify(apply(node, 1)).reply(any(), any(), isNull(), any(LogFaultException.class));

        node.topology().reportTopology(TOPOLOGY2);
        // it was a replica in the epoch of the sync point, and has lost the range since
        Mockito.verify(send(node, WaitUntilApplied.SerializerSupport.create(syncId(1), route(), 1, 2)))
               .reply(any(), any(), isNull(), any(LogFaultException.class));
        // must not prevent epoch 1 from retiring
        ArgumentCaptor<Reply> reply = ArgumentCaptor.forClass(Reply.class);
        Mockito.verify(apply(node, 2)).reply(any(), any(), reply.capture(), isNull());
        ReadOk ok = (ReadOk) reply.getValue();
        Assertions.assertTrue(ok.unavailable == null || ok.unavailable.isEmpty(), ok::toString);
    }

    private static ReplyContext apply(Node node, long epoch)
    {
        TxnId syncId = syncId(epoch);
        PartialTxn txn = node.agent().emptySystemTxn(syncId.kind(), syncId.domain()).intersecting(route(), true);
        return send(node, ApplyThenWaitUntilApplied.SerializerSupport.create(syncId, route(), 1, syncId, epoch, route(), txn, Deps.NONE.intersecting(route()), null, RESULT));
    }

    private static ReplyContext send(Node node, WaitUntilApplied request)
    {
        ReplyContext replyContext = Mockito.mock(ReplyContext.class);
        request.process(node, id(2), replyContext);
        return replyContext;
    }

    private static TxnId syncId(long epoch)
    {
        return new TxnId(epoch, 200, 0, Txn.Kind.ExclusiveSyncPoint, Domain.Range, id(2));
    }

    private static FullRoute<?> route()
    {
        return RANGES.toRoute(IntKey.routing(50));
    }
}
