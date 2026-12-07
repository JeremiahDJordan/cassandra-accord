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
import accord.utils.async.AsyncChainUtils;

import static accord.Utils.idList;
import static accord.Utils.shard;

public class ShardDurabilityTest
{
    private static final Node.Id ID1 = new Node.Id(1);
    private static final Range ALL = IntKey.range(0, 100);
    private static final Range LOW = IntKey.range(0, 50);
    private static final Range HIGH = IntKey.range(50, 100);

    @Test
    public void testSchedulerOfReturningShardKeepsRunning()
    {
        Topology whole = new Topology(1, shard(ALL, idList(1, 2, 3)));
        Node node = createNode(whole);
        ShardDurability durability = new ShardDurability(node);
        durability.updateTopology(whole);
        durability.updateTopology(new Topology(2, shard(LOW, idList(1, 2, 3)), shard(HIGH, idList(1, 2, 3))));
        durability.updateTopology(new Topology(3, shard(ALL, idList(1, 2, 3))));

        ShardDurability.ImmutableView view = durability.immutableView();
        boolean found = false;
        while (view.advance())
        {
            if (!view.shard().range.equals(ALL))
                continue;
            found = true;
            Assertions.assertFalse(view.stopping(), "scheduler for " + ALL + " is stopping");
        }
        Assertions.assertTrue(found);
    }

    @Test
    public void testAdhocRequestAfterSchedulerStopped()
    {
        Topology topology = new Topology(1, shard(ALL, idList(1, 2, 3)));
        Node node = createNode(topology);
        ShardDurability durability = new ShardDurability(node);
        durability.start();

        // a finished request leaves a stopped adhoc scheduler registered: Scheduler.NEVER_RUN_SCHEDULED never runs its removal
        durability.request(timedOut("first"));
        ShardDurability.ImmutableView view = durability.immutableView();
        Assertions.assertTrue(view.advance());
        Assertions.assertTrue(view.stopped(), "adhoc scheduler did not stop after its only request finished");

        durability.request(request("live"));
        view = durability.immutableView();
        boolean found = false;
        while (view.advance())
            found |= !view.stopped() && "live".equals(view.requestedBy());
        Assertions.assertTrue(found, "live request was not scheduled");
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

    private static Node createNode(Topology topology)
    {
        MockCluster.Clock clock = new MockCluster.Clock(100);
        RandomSource random = new DefaultRandom();
        MockStore store = new MockStore();
        Node node = new Node(ID1, new MessageSink.NoOpSink(), new MockTopologyService(ignore -> null, topology),
                             clock, new AtomicUniqueTime(clock),
                             () -> store,
                             new ShardDistributor.EvenSplit(1, ignore -> new IntKey.Splitter()),
                             new TestAgent(clock), random.fork(), Scheduler.NEVER_RUN_SCHEDULED,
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
