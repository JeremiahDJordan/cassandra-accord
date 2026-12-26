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
import accord.primitives.Range;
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
    private static final Range KEPT = IntKey.range(0, 100);
    private static final Range REGAINED = IntKey.range(100, 300);
    private static final Timestamp CONFLICT = Timestamp.fromValues(1, 50, id(2));

    private Node node;

    // node 1 owns REGAINED in the epochs 1 and 3; each time it has two command stores for it
    @BeforeEach
    public void before()
    {
        MockCluster.Clock clock = new MockCluster.Clock(100);
        node = createNode(id(1), owners(1, 1, 2), Mockito.mock(MessageSink.class), clock,
                          new TestAgent(clock), new ShardDistributor.EvenSplit<>(2, ignore -> new IntKey.Splitter()));
        // 0-150 and 150-300
        updateMaxConflict(0, CONFLICT);
        updateMaxConflict(1, CONFLICT);
        node.commandStores().updateTopology(node, owners(2, 2, 3));
        node.commandStores().updateTopology(node, owners(3, 1, 2));
        Assertions.assertEquals(4, node.commandStores().all().length);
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
        // the coordinator of this one has a clock that is behind
        updateMaxConflict(2, Timestamp.fromValues(3, 20, id(2)));
        assertMaxConflict(3, 50);
        updateMaxConflict(2, Timestamp.fromValues(3, 70, id(2)));
        assertMaxConflict(3, 70);
    }

    @Test
    public void maxConflictIsRefusedIfAnOwnerIsDeleted() throws Exception
    {
        // the first store still owns KEPT
        node.commandStores().removeCommandStoresBefore(2);
        Assertions.assertEquals(3, node.commandStores().all().length);
        Assertions.assertEquals(DeletedCommandStoresException.class, maxConflict(REGAINED, 1).handle((ok, failure) -> failure.getClass()).get(1, TimeUnit.MINUTES));
        Assertions.assertEquals(CONFLICT, maxConflict(IntKey.range(100, 150), 1).get(1, TimeUnit.MINUTES).maxConflict);
        // the deleted store isn't needed for the later epochs
        Assertions.assertEquals(Timestamp.NONE, maxConflict(IntKey.range(150, 300), 2).get(1, TimeUnit.MINUTES).maxConflict);
    }

    private void assertMaxConflict(long epoch, long hlc) throws Exception
    {
        Timestamp maxConflict = maxConflict(REGAINED, 1).get(1, TimeUnit.MINUTES).maxConflict;
        Assertions.assertEquals(epoch, maxConflict.epoch());
        Assertions.assertEquals(hlc, maxConflict.hlc());
    }

    private void updateMaxConflict(int store, Timestamp conflict)
    {
        CommandStore commandStore = node.commandStores().all()[store];
        AsyncChainUtils.awaitUninterruptibly(commandStore.chain((Empty) () -> "Test", safeStore -> {
            commandStore.updateMaxConflicts(commandStore.unsafeGetRangesForEpoch().all(), conflict);
        }));
    }

    private CompletableFuture<GetMaxConflictOk> maxConflict(Range range, long minEpoch)
    {
        CompletableFuture<GetMaxConflictOk> result = new CompletableFuture<>();
        FullRangeRoute route = (FullRangeRoute) Ranges.of(range).toRoute(range.end());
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
        return topology(epoch, shard(KEPT, idList(1, 2)), shard(REGAINED, idList(ids)));
    }
}
