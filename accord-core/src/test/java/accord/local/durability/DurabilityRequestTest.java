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

import java.util.List;
import java.util.NavigableMap;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.impl.IntKey;
import accord.local.Node;
import accord.local.durability.DurabilityResults.ByIdEntry;
import accord.local.durability.DurabilityService.SyncLocal;
import accord.local.durability.DurabilityService.SyncReadable;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.utils.SortedArrays.SortedArrayList;
import accord.utils.async.AsyncChainUtils;

import static accord.Utils.id;
import static accord.Utils.idList;

public class DurabilityRequestTest
{
    private static final Ranges FIRST = Ranges.of(IntKey.range(0, 100));
    private static final Ranges SECOND = Ranges.of(IntKey.range(100, 200));

    @Test
    public void rangesKeepTheirOwnSyncPoint() throws Exception
    {
        DurabilityLevel level = new DurabilityLevel(SyncLocal.NoLocal, SyncRemote.Quorum, SyncReadable.UnknownReadable, null);
        DurabilityRequest request = new DurabilityRequest("test", null, TxnId.NONE, FIRST.with(SECOND), level, 0, 0);

        // the sync point of the second range has the higher id, but is reported first
        Assertions.assertFalse(request.report(new DurabilityResult(txnId(2), SECOND, level, idList(1, 3), idList(1, 3), null), 1));
        Assertions.assertTrue(request.report(new DurabilityResult(txnId(1), FIRST, level, idList(1, 2), idList(1, 2), null), 2));
        request.reportSuccess();

        NavigableMap<TxnId, List<ByIdEntry>> results = AsyncChainUtils.getUninterruptibly(request.result, 1, TimeUnit.SECONDS).byTxnId();
        Assertions.assertEquals(2, results.size());
        Assertions.assertEquals(1, results.get(txnId(1)).size());
        assertEntry(FIRST, idList(1, 2), results.get(txnId(1)).get(0));
        Assertions.assertEquals(1, results.get(txnId(2)).size());
        assertEntry(SECOND, idList(1, 3), results.get(txnId(2)).get(0));
    }

    @Test
    public void partsOfSyncPointKeepTheirOwnReplicas() throws Exception
    {
        DurabilityLevel level = new DurabilityLevel(SyncLocal.NoLocal, SyncRemote.Quorum, SyncReadable.UnknownReadable, null);
        DurabilityRequest request = new DurabilityRequest("test", null, TxnId.NONE, FIRST.with(SECOND), level, 0, 0);

        Assertions.assertFalse(request.report(new DurabilityResult(txnId(1), FIRST, level, idList(1, 2), idList(2), null), 1));
        Assertions.assertTrue(request.report(new DurabilityResult(txnId(1), SECOND, level, idList(1, 3), idList(3), null), 2));
        request.reportSuccess();

        DurabilityResults results = AsyncChainUtils.getUninterruptibly(request.result, 1, TimeUnit.SECONDS);
        Assertions.assertTrue(results.rangesByTxnId().get(txnId(1)).containsAll(FIRST.with(SECOND)));
        List<ByIdEntry> entries = results.byTxnId().get(txnId(1));
        Assertions.assertEquals(2, entries.size());
        assertEntry(FIRST, idList(2), entries.get(0));
        assertEntry(SECOND, idList(3), entries.get(1));
    }

    private static void assertEntry(Ranges ranges, SortedArrayList<Node.Id> readable, ByIdEntry entry)
    {
        Assertions.assertEquals(ranges, entry.ranges);
        Assertions.assertEquals(readable, entry.readable);
    }

    private static TxnId txnId(long hlc)
    {
        return new TxnId(1, hlc, 0, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, id(1));
    }
}
