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

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import accord.Utils;
import accord.api.MessageSink;
import accord.coordinate.tracking.QuorumTracker;
import accord.impl.IntKey;
import accord.impl.TopologyFactory;
import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.messages.Await.AwaitOk;
import accord.messages.Await.Until;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;
import org.mockito.Mockito;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.primitives.Routable.Domain.Key;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class SynchronousAwaitTest
{
    @Test
    void unavailableReplicaDoesNotCount()
    {
        List<Node.Id> ids = List.of(id(1), id(2), id(3));
        Range range = IntKey.range(0, 100);
        Topology topology = TopologyFactory.toTopology(ids, 3, range);
        Node node = createNode(id(1), topology, Mockito.mock(MessageSink.class), new MockCluster.Clock(100));
        Keys keys = Keys.of(IntKey.key(1));
        TxnId txnId = node.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Key);

        AtomicReference<Boolean> result = new AtomicReference<>();
        SynchronousAwait await = new SynchronousAwait(node, node.someExclusiveExecutor(), txnId, keys.toParticipants(), new QuorumTracker(Utils.topologies(topology)),
                                                      Until.IsApplied, true, (success, failure) -> result.set(success));
        await.onSuccessInternal(id(1), 0, AwaitOk.Unavailable);
        await.onSuccessInternal(id(2), 1, AwaitOk.Ready);
        assertNull(result.get());
        await.onSuccessInternal(id(3), 2, AwaitOk.Ready);
        assertEquals(true, result.get());
    }
}
