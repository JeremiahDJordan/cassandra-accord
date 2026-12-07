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

import java.util.List;

import org.junit.jupiter.api.Test;

import accord.api.MessageSink.ReplySink;
import accord.impl.IntKey;
import accord.impl.TopologyFactory;
import accord.impl.mock.MockCluster;
import accord.local.CheckedCommands;
import accord.local.CommandStore;
import accord.local.ExecutionContext;
import accord.local.Node;
import accord.primitives.Ballot;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.PartialDeps;
import accord.primitives.PartialTxn;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Route;
import accord.primitives.SaveStatus;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;
import org.assertj.core.api.Assertions;
import org.mockito.Mockito;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.Utils.readTxn;
import static accord.primitives.Routable.Domain.Key;
import static accord.utils.async.AsyncChainUtils.awaitUninterruptiblyAndRethrow;

class ApplyTest
{
    private static final Range RANGE = IntKey.range(0, 100);
    private static final Ranges RANGES = Ranges.single(RANGE);
    private static final Topology TOPOLOGY = TopologyFactory.toTopology(List.of(id(1), id(2), id(3)), 3, RANGE);

    // a read whose reads failed is applied without writes or a result
    @Test
    public void testApplyReadWithoutResult()
    {
        Node node = createNode(id(1), TOPOLOGY, Mockito.mock(ReplySink.class), new MockCluster.Clock(100));
        try
        {
            Keys keys = Keys.of(IntKey.key(1));
            TxnId txnId = node.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Read, Key);
            PartialTxn partialTxn = readTxn(keys).intersecting(RANGES, true);
            FullRoute<?> route = keys.toRoute(keys.get(0).toUnseekable());
            Route<?> partialRoute = route.overlapping(RANGES);
            PartialDeps deps = PartialDeps.builder(partialRoute, true).build();

            CommandStore store = node.commandStores().unsafeForKey(keys.get(0).toUnseekable());
            awaitUninterruptiblyAndRethrow(store.chain(ExecutionContext.unsequenced(txnId, "Test"), safe -> {
                CheckedCommands.preaccept(safe, txnId, partialTxn, route);
                CheckedCommands.accept(safe, txnId, Ballot.ZERO, partialRoute, txnId, deps);
                CheckedCommands.commit(safe, SaveStatus.Stable, Ballot.ZERO, txnId, route, partialTxn, txnId, deps);
                CheckedCommands.apply(safe, txnId, route, txnId, deps, partialTxn, null, null,
                                      (before, after) -> Assertions.assertThat(after.saveStatus()).isEqualTo(SaveStatus.Applied));
            }));
        }
        finally
        {
            node.shutdown();
        }
    }
}
