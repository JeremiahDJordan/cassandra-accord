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

package accord.local.durability;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.MessageSink;
import accord.api.ProgressLog.NoOpProgressLog;
import accord.api.Scheduler;
import accord.coordinate.CoordinationAdapter;
import accord.coordinate.Timeout;
import accord.impl.DefaultLocalListeners;
import accord.impl.DefaultRemoteListeners;
import accord.impl.DefaultTimeouts;
import accord.impl.InMemoryCommandStores;
import accord.impl.IntKey;
import accord.impl.SizeOfIntersectionSorter;
import accord.impl.TestAgent;
import accord.impl.basic.InMemoryJournal;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockStore;
import accord.impl.mock.MockTopologyService;
import accord.local.DurableBefore;
import accord.local.Node;
import accord.local.ShardDistributor;
import accord.local.UniqueTimeService.AtomicUniqueTime;
import accord.local.durability.DurabilityService.SyncLocal;
import accord.local.durability.DurabilityService.SyncReadable;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncChainUtils;
import accord.utils.async.AsyncChains;

import static accord.Utils.idList;
import static accord.Utils.shard;

public class ShardDurabilityTest
{
    private static final Node.Id ID1 = new Node.Id(1);
    private static final Range ALL = IntKey.range(0, 100);

    @Test
    public void testRequestDoesNotWaitForBackoffOfBackgroundSyncPoint()
    {
        RefusingAgent agent = new RefusingAgent();
        ShardDurability durability = createDurability(agent);

        // nothing is left to do for this one, so it only starts the first background sync point
        agent.refuse = 1;
        durability.request(timedOut("first"));
        Assertions.assertEquals(0, agent.refuse);
        Assertions.assertNull(requestedBy(durability));

        durability.request(request("live"));
        Assertions.assertEquals("live", requestedBy(durability));
    }

    @Test
    public void testWaitingRequestStartsWhenBackgroundSyncPointFails()
    {
        RefusingAgent agent = new RefusingAgent();
        ShardDurability durability = createDurability(agent);

        // the first background sync point goes before the request
        agent.refuse = 1;
        durability.request(request("live"));
        Assertions.assertEquals(0, agent.refuse);
        Assertions.assertEquals("live", requestedBy(durability));
    }

    private static class RefusingAgent extends TestAgent
    {
        int refuse;

        RefusingAgent()
        {
            super(new MockCluster.Clock(100));
        }

        @Override
        public AsyncChain<TxnId> awaitStaleId(Node node, TxnId staleId, boolean isRequested)
        {
            if (refuse == 0)
                return super.awaitStaleId(node, staleId, isRequested);

            --refuse;
            return AsyncChains.failure(Timeout.unsafeTimeout(staleId, null));
        }
    }

    private static ShardDurability createDurability(TestAgent agent)
    {
        Topology topology = new Topology(1, shard(ALL, idList(1, 2, 3)));
        ShardDurability durability = new ShardDurability(createNode(topology, agent));
        durability.updateTopology(topology);
        durability.start();
        return durability;
    }

    private static Object requestedBy(ShardDurability durability)
    {
        ShardDurability.ImmutableView view = durability.immutableView();
        Assertions.assertTrue(view.advance());
        return view.requestedBy();
    }

    private static DurabilityRequest timedOut(String requestedBy)
    {
        DurabilityRequest request = request(requestedBy);
        request.timeout();
        return request;
    }

    private static DurabilityRequest request(String requestedBy)
    {
        DurabilityLevel level = new DurabilityLevel(SyncLocal.KnownToSelf, SyncRemote.NoRemote, SyncReadable.UnknownReadable, null);
        return new DurabilityRequest(requestedBy, null, TxnId.NONE, Ranges.of(IntKey.range(10, 20)), level, 0, Long.MAX_VALUE);
    }

    private static Node createNode(Topology topology, TestAgent agent)
    {
        MockCluster.Clock clock = new MockCluster.Clock(100);
        RandomSource random = new DefaultRandom();
        MockStore store = new MockStore();
        Node node = new Node(ID1, new MessageSink.NoOpSink(), new MockTopologyService(ignore -> null, topology),
                             clock, new AtomicUniqueTime(clock),
                             () -> store,
                             new ShardDistributor.EvenSplit(1, ignore -> new IntKey.Splitter()),
                             agent, random.fork(), Scheduler.NEVER_RUN_SCHEDULED,
                             SizeOfIntersectionSorter.SUPPLIER, DefaultRemoteListeners::new,
                             time -> new DefaultTimeouts(time, Runnable::run),
                             ignore -> ignore2 -> new NoOpProgressLog(),
                             DefaultLocalListeners.Factory::new,
                             InMemoryCommandStores.Synchronized::new,
                             new CoordinationAdapter.DefaultFactory(),
                             DurableBefore.NOOP_PERSISTER,
                             new InMemoryJournal(ID1, random.fork()));
        AsyncChainUtils.awaitUninterruptibly(node.unsafeStart().chain());
        node.topology().reportTopology(topology);
        return node;
    }
}
