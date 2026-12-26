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

import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.primitives.Ranges;
import accord.primitives.TxnId;
import accord.utils.async.AsyncResult;

import static accord.local.durability.DurabilityService.SyncLocal.NoLocal;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static accord.local.durability.DurabilityService.SyncRemote.All;
import static accord.primitives.Routable.Domain.Range;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DurabilityServiceTest
{
    @Test
    void syncPointOfAnotherNodeSatisfiesRequest() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).replication(3).build())
        {
            // it doesn't get an answer to its own sync points
            Node node = cluster.get(1);
            cluster.networkFilter.isolate(node.id());
            Ranges ranges = node.topology().current().ranges();
            TxnId required = node.nextTxnIdWithDefaultFlags(ranges, ExclusiveSyncPoint, Range);
            TxnId later = node.nextTxnIdWithDefaultFlags(ranges, ExclusiveSyncPoint, Range);
            AsyncResult<DurabilityResults> request = node.durability().sync("Test", ExclusiveSyncPoint, required, ranges, NoLocal, All, UnknownReadable, 1, TimeUnit.HOURS);

            getUninterruptibly(node.markDurable(ranges, later, TxnId.NONE), 10, TimeUnit.SECONDS);
            assertFalse(request.isDone());

            getUninterruptibly(node.markDurable(ranges, later, later), 10, TimeUnit.SECONDS);
            assertTrue(getUninterruptibly(request, 10, TimeUnit.SECONDS).ranges().containsAll(ranges));
        }
    }
}
