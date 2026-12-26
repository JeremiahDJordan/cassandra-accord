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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.AsyncExecutor;
import accord.impl.mock.MockCluster;
import accord.impl.mock.Network;
import accord.impl.mock.SimpleMessageSink;
import accord.local.CommandStore;
import accord.local.Node;
import accord.messages.Callback;
import accord.messages.PreAccept;
import accord.messages.Request;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.topology.Topology;
import accord.utils.async.Cancellable;

import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.spinUntilSuccess;
import static accord.Utils.topology;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;

public class DefaultProgressLogTest
{
    private static class RefusedMessageSink extends SimpleMessageSink
    {
        private final AtomicInteger refused;

        private RefusedMessageSink(Node.Id node, Network network, AtomicInteger refused)
        {
            super(node, network);
            this.refused = refused;
        }

        @Override
        public Cancellable send(Node.Id to, Request request, int attempt, AsyncExecutor executor, Callback callback)
        {
            if (request instanceof PreAccept)
                return super.send(to, request, attempt, executor, callback);

            refused.incrementAndGet();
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
        AtomicInteger refused = new AtomicInteger();
        try (MockCluster cluster = MockCluster.builder()
                                              .nodes(3)
                                              .topology(topology)
                                              .messageSink((id, network) -> new RefusedMessageSink(id, network, refused))
                                              .build())
        {
            Node node = cluster.get(1);
            for (CommandStore store : node.commandStores().all())
                ((DefaultProgressLog) store.unsafeProgressLog()).setMode(DefaultProgressLog.ModeFlag.CATCH_UP);

            node.coordinate(writeTxn(keys));
            int before = refused.get();
            TimeUnit.SECONDS.sleep(5);
            int during = refused.get() - before;
            Assertions.assertTrue(during > 0 && during < 100, during + " requests");
        }
    }
}
