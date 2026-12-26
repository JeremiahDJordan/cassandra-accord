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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package accord.local;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import accord.api.MessageSink;
import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.ExecutionContext.Empty;
import accord.messages.GetMaxConflict;
import accord.messages.GetMaxConflict.GetMaxConflictOk;
import accord.messages.Reply;
import accord.messages.ReplyContext;
import accord.primitives.FullRangeRoute;
import accord.primitives.Ranges;
import accord.primitives.Timestamp;
import accord.topology.Topology;
import accord.utils.ThreadPoolScheduler;
import accord.utils.async.AsyncChainUtils;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topology;

public class RegainedRangesTest
{
    private static final Ranges RANGE = Ranges.of(IntKey.range(0, 100));
    private static final Timestamp CONFLICT = Timestamp.fromValues(1, 50, id(2));

    private Node node;

    // node 1 owns the range in the epochs 1 and 3
    @BeforeEach
    public void before()
    {
        MockCluster.Clock clock = new MockCluster.Clock(100);
        node = createNode(id(1), owners(1, 1, 2), Mockito.mock(MessageSink.class), clock,
                          new TestAgent(clock), new ShardDistributor.EvenSplit<>(1, ignore -> new IntKey.Splitter()));
        CommandStore first = node.commandStores().all()[0];
        AsyncChainUtils.awaitUninterruptibly(first.chain((Empty) () -> "Test", safeStore -> { first.updateMaxConflicts(RANGE, CONFLICT); }));
        node.commandStores().updateTopology(node, owners(2, 2, 3));
        node.commandStores().updateTopology(node, owners(3, 1, 2));
        Assertions.assertEquals(2, node.commandStores().all().length);
    }

    @AfterEach
    public void after()
    {
        ((ThreadPoolScheduler) node.scheduler()).stop();
        node.shutdown();
    }

    @Test
    public void maxConflictIsTheOneOfAllEpochs() throws Exception
    {
        Assertions.assertEquals(CONFLICT, maxConflict(1).get(1, TimeUnit.MINUTES).maxConflict);
    }

    @Test
    public void maxConflictIsRefusedIfAnOwnerIsDeleted() throws Exception
    {
        node.commandStores().removeCommandStoresBefore(2);
        Assertions.assertEquals(1, node.commandStores().all().length);
        Assertions.assertEquals(DeletedCommandStoresException.class, maxConflict(1).handle((ok, failure) -> failure.getClass()).get(1, TimeUnit.MINUTES));
        // the first owner isn't needed for the later epochs
        Assertions.assertEquals(Timestamp.NONE, maxConflict(2).get(1, TimeUnit.MINUTES).maxConflict);
    }

    private CompletableFuture<GetMaxConflictOk> maxConflict(long minEpoch)
    {
        CompletableFuture<GetMaxConflictOk> result = new CompletableFuture<>();
        FullRangeRoute route = (FullRangeRoute) RANGE.toRoute(RANGE.get(0).end());
        GetMaxConflict.SerializationSupport.create(route, 1, minEpoch, 3).process(node, id(2), new ReplyContext()
        {
            @Override
            public long expiresAt(TimeUnit units)
            {
                return 0;
            }

            @Override
            public void reply(Node.Id to, MessageSink sink, Reply success, Throwable failure)
            {
                if (failure != null) result.completeExceptionally(failure);
                else result.complete((GetMaxConflictOk) success);
            }
        });
        return result;
    }

    private static Topology owners(long epoch, int... ids)
    {
        return topology(epoch, shard(RANGE.get(0), idList(ids)));
    }
}
