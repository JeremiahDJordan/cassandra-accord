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

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.AsyncExecutor;
import accord.impl.mock.MockCluster;
import accord.impl.mock.Network;
import accord.impl.mock.SimpleMessageSink;
import accord.local.Node;
import accord.messages.Callback;
import accord.messages.CheckStatus;
import accord.messages.PreAccept;
import accord.messages.Request;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.Txn;
import accord.topology.Topology;
import accord.utils.async.Cancellable;

import static accord.Utils.id;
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
    private static class RefusedMessageSink extends SimpleMessageSink
    {
        private final BlockingQueue<Long> refused;

        private RefusedMessageSink(Node.Id node, Network network, BlockingQueue<Long> refused)
        {
            super(node, network);
            this.refused = refused;
        }

        @Override
        public Cancellable send(Node.Id to, Request request, int attempt, AsyncExecutor executor, Callback callback)
        {
            if (request instanceof PreAccept || request.primaryTxnId() == null || !request.primaryTxnId().is(Txn.Kind.Write))
                return super.send(to, request, attempt, executor, callback);

            // A single attempt can contact several replicas.
            if (request instanceof CheckStatus && node.equals(id(2)) && to.equals(id(1)))
                refused.offer(System.nanoTime());
            executor.execute(() -> callback.onFailure(to, null));
            return null;
        }
    }

    @Test
    void catchUpRetriesWithDelayIfRefused() throws Throwable
    {
        Keys keys = keys(150);
        Range range = range(100, 200);
        Topology topology = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        BlockingQueue<Long> refused = new ArrayBlockingQueue<>(2);
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(3)
                                              .topology(topology)
                                              .messageSink((id, network) -> new RefusedMessageSink(id, network, refused))
                                              .build())
        {
            Node node = cluster.get(2);
            getUninterruptibly(node.commandStores().forEach("Test", keys.toParticipants(), 1, 1, safeStore -> {
                ((DefaultProgressLog) safeStore.progressLog()).setModeExclusive(safeStore, DefaultProgressLog.ModeFlag.CATCH_UP);
            }));

            cluster.get(1).coordinate(writeTxn(keys)).beginAsResult();
            Long first = refused.poll(10, TimeUnit.SECONDS);
            Assertions.assertNotNull(first, "No status request");
            Long retry = refused.poll(10, TimeUnit.SECONDS);
            Assertions.assertNotNull(retry, "No retry");
            Assertions.assertTrue(retry - first >= TimeUnit.MILLISECONDS.toNanos(500), "Retried without delay");
        }
    }
}
