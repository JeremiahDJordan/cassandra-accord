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

import java.util.Map;
import java.util.TreeMap;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import accord.api.MessageSink;
import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.ExecutionContext.Empty;
import accord.local.durability.DurabilityResults;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.utils.ThreadPoolScheduler;
import accord.utils.async.AsyncChainUtils;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topology;

public class BootstrapTest
{
    private static final Ranges FIRST = Ranges.of(IntKey.range(0, 100));
    private static final Ranges SECOND = Ranges.of(IntKey.range(100, 200));

    @Test
    public void rangeIsNotSafeToReadByTheBoundOfAnother()
    {
        MockCluster.Clock clock = new MockCluster.Clock(100);
        Node node = createNode(id(1), topology(1, shard(FIRST.get(0), idList(1, 2)), shard(SECOND.get(0), idList(1, 2))), Mockito.mock(MessageSink.class), clock,
                               new TestAgent(clock), new ShardDistributor.EvenSplit<>(1, ignore -> new IntKey.Splitter()));
        try
        {
            CommandStore store = node.commandStores().all()[0];
            DurabilityResults ready = DurabilityResults.of(FIRST, txnId(10), null).merge(DurabilityResults.of(SECOND, txnId(20), null));
            Bootstrap.Attempt attempt = new Bootstrap(node, store, 1, FIRST.with(SECOND), BootstrapReason.GAIN_OWNERSHIP).new Attempt(FIRST.with(SECOND), 0, ready);

            // the first range has been bootstrapped again since, between the two bounds
            TreeMap<TxnId, Ranges> bounds = new TreeMap<>(Map.of(txnId(15), FIRST, txnId(20), SECOND));
            AsyncChainUtils.awaitUninterruptibly(store.chain((Empty) () -> "Test", safeStore -> { store.markBootstrapping(safeStore, bounds); }));
            AsyncChainUtils.awaitUninterruptibly(attempt.markSafeToRead(FIRST.with(SECOND), txnId(12)).chain());

            Ranges safeToRead = Ranges.EMPTY;
            for (Map.Entry<Timestamp, Ranges> e : store.unsafeGetSafeToRead().entrySet())
                safeToRead = safeToRead.with(e.getValue());
            Assertions.assertEquals(SECOND, safeToRead);
        }
        finally
        {
            ((ThreadPoolScheduler) node.scheduler()).stop();
            node.shutdown();
        }
    }

    private static TxnId txnId(long hlc)
    {
        return new TxnId(1, hlc, 0, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, id(1));
    }
}
