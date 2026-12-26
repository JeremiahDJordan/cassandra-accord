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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import accord.api.MessageSink;
import accord.impl.IntKey;
import accord.impl.TopologyFactory;
import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.primitives.Keys;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import org.mockito.Mockito;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.Utils.spinUntilSuccess;
import static accord.primitives.Routable.Domain.Key;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KeyBarriersTest
{
    @Test
    void localWaitExpires()
    {
        MockCluster.Clock clock = new MockCluster.Clock(100);
        Node node = createNode(id(1), TopologyFactory.toTopology(List.of(id(1), id(2), id(3)), 3, IntKey.range(0, 100)), Mockito.mock(MessageSink.class), clock);
        TxnId txnId = node.nextTxnIdWithDefaultFlags(Keys.of(IntKey.key(1)), Txn.Kind.Write, Key);

        AtomicReference<Throwable> result = new AtomicReference<>();
        KeyBarriers.awaitLocal(node, txnId, IntKey.routing(1)).begin((success, failure) -> result.set(failure));
        assertNull(result.get());
        clock.increment(TimeUnit.MINUTES.toMillis(1));
        spinUntilSuccess(() -> assertTrue(result.get() instanceof Timeout));
    }
}
