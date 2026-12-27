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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.utils.async.AsyncResult;

import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.impl.IntKey.range;
import static accord.local.durability.DurabilityService.SyncLocal.NoLocal;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static accord.local.durability.DurabilityService.SyncRemote.Quorum;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;

public class ShardDurabilityTest
{
    @Test
    void requestForUnknownEpochGoesOnOnceItIsKnown() throws Throwable
    {
        Range range = range(0, 100);
        Topology topology1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        Topology topology2 = topology(2, shard(range, idList(1, 2, 3), idSet(1, 2, 3)));
        try (MockCluster cluster = MockCluster.builder().nodes(3).topology(topology1).setFetchTopology(epoch -> topology2)
                                              .agent(time -> new TestAgent(time)
                                              {
                                                  @Override
                                                  public long retrySyncPointDelay(Node node, int attempt, TimeUnit units)
                                                  {
                                                      return units.convert(100, TimeUnit.MILLISECONDS);
                                                  }
                                              }).build())
        {
            Node node = cluster.get(1);
            Ranges ranges = Ranges.single(range);
            // it only starts at once if no other sync point is under way
            List<AsyncResult<?>> requests = new ArrayList<>();
            for (int i = 0; i < 20; i++)
            {
                requests.add(node.durability().sync("Test " + i, ExclusiveSyncPoint, TxnId.minForEpoch(2), ranges, NoLocal, Quorum, UnknownReadable, 1, TimeUnit.MINUTES));
                Thread.sleep(50);
            }
            cluster.nodes(1, 2, 3).forEach(n -> n.topology().reportTopology(topology2));
            for (AsyncResult<?> request : requests)
                getUninterruptibly(request, 30, TimeUnit.SECONDS);
        }
    }
}
