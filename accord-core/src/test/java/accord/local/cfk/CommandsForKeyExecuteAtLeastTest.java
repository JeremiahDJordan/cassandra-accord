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

package accord.local.cfk;

import org.junit.jupiter.api.Test;

import accord.local.Command;
import accord.local.Node;
import accord.local.RedundantBefore.QuickBounds;
import accord.local.cfk.CommandsForKeyUnreadyTest.Harness;
import accord.primitives.Deps;
import accord.primitives.Routable;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;

import static accord.local.cfk.CommandsForKeyUnreadyTest.KEY;
import static accord.local.cfk.CommandsForKeyUnreadyTest.deps;
import static accord.local.cfk.CommandsForKeyUnreadyTest.rangeSyncPoint;
import static accord.local.cfk.CommandsForKeyUnreadyTest.txnId;
import static accord.local.cfk.UpdateUnmanagedMode.REGISTER;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class CommandsForKeyExecuteAtLeastTest
{
    /**
     * A sync point before the UNREADY bound executes at least after the applied writes before the bound that start
     * before it, but not after those that start after it.
     */
    @Test
    public void testUnreadyCountsOnlyEarlierWrites()
    {
        testUnreadyCountsOnlyEarlierWrites(deps(txnId(40, Txn.Kind.Write)));
    }

    /**
     * The dependency from before the UNREADY bound isn't known here.
     */
    @Test
    public void testUnreadyCountsOnlyEarlierWritesWithMissingDependency()
    {
        testUnreadyCountsOnlyEarlierWrites(deps(txnId(3, Txn.Kind.Write), txnId(40, Txn.Kind.Write)));
    }

    private static void testUnreadyCountsOnlyEarlierWrites(Deps deps)
    {
        Harness harness = new Harness(TxnId.NONE);
        CommandsForKey cfk = new CommandsForKey(KEY);
        cfk = applied(harness, cfk, 5, 45);
        cfk = applied(harness, cfk, 20, 50);
        cfk = harness.withBoundsAtLeast(cfk, rangeSyncPoint(30));
        cfk = applied(harness, cfk, 40, 40);
        assertEquals(timestamp(45), executeAtLeast(harness, cfk, rangeSyncPoint(10), deps));
    }

    /**
     * Only a dependency that starts after the sync point stands for the earlier write, for example because the others have pruned it.
     */
    @Test
    public void testCountsAppliedWriteBeforeLaterDependency()
    {
        Harness harness = new Harness(TxnId.NONE);
        CommandsForKey cfk = new CommandsForKey(KEY);
        cfk = harness.withBoundsAtLeast(cfk, rangeSyncPoint(10));
        cfk = applied(harness, cfk, 20, 50);
        cfk = applied(harness, cfk, 60, 60);
        assertEquals(timestamp(50), executeAtLeast(harness, cfk, rangeSyncPoint(30), deps(txnId(5, Txn.Kind.Write), txnId(60, Txn.Kind.Write))));
    }

    /**
     * A write before the UNREADY bound that this store hasn't applied is covered by the bootstrap.
     */
    @Test
    public void testUnreadyIgnoresWriteThatIsNotApplied()
    {
        Harness harness = new Harness(TxnId.NONE);
        CommandsForKey cfk = new CommandsForKey(KEY);
        cfk = applied(harness, cfk, 5, 50);
        TxnId notApplied = txnId(10, Txn.Kind.Write);
        cfk = harness.update(cfk, harness.stable(notApplied, timestamp(60), Deps.NONE));
        cfk = harness.withBoundsAtLeast(cfk, rangeSyncPoint(30));
        cfk = applied(harness, cfk, 35, 35);
        assertEquals(timestamp(50), executeAtLeast(harness, cfk, rangeSyncPoint(40), deps(txnId(3, Txn.Kind.Write), txnId(35, Txn.Kind.Write))));
    }

    /**
     * The last dependency is from an epoch in which the store no longer owns the key.
     */
    @Test
    public void testLostRangeWithLaterDependency()
    {
        Harness harness = new Harness(TxnId.NONE);
        CommandsForKey cfk = new CommandsForKey(KEY);
        cfk = cfk.withBoundsAtLeast(new QuickBounds(0, 2, rangeSyncPoint(10), TxnId.NONE, TxnId.NONE, TxnId.NONE), true).cfk();
        cfk = applied(harness, cfk, 15, 15);
        TxnId write = txnId(20, Txn.Kind.Write);
        cfk = harness.update(cfk, harness.applied(write, Timestamp.fromValues(2, 50, new Node.Id(1)), Deps.NONE));
        TxnId later = new TxnId(2, 40, 0, Txn.Kind.Write, Routable.Domain.Key, new Node.Id(1));
        assertEquals(later, executeAtLeast(harness, cfk, rangeSyncPoint(30), deps(txnId(5, Txn.Kind.Write), txnId(15, Txn.Kind.Write), later)));
    }

    private static CommandsForKey applied(Harness harness, CommandsForKey cfk, int id, int executeAt)
    {
        TxnId txnId = txnId(id, Txn.Kind.Write);
        return harness.update(cfk, harness.applied(txnId, id == executeAt ? txnId : timestamp(executeAt), Deps.NONE));
    }

    private static Timestamp timestamp(int hlc)
    {
        return Timestamp.fromValues(1, hlc, new Node.Id(1));
    }

    private static Timestamp executeAtLeast(Harness harness, CommandsForKey cfk, TxnId syncPoint, Deps deps)
    {
        Command command = harness.stable(syncPoint, syncPoint, deps);
        harness.canon.byId.put(syncPoint, command);
        harness.safeCfk.set(cfk);
        CommandsForKeyTest.TestSafeCommand safeCommand = new CommandsForKeyTest.TestSafeCommand(syncPoint, harness.canon, command);
        cfk.registerUnmanaged(harness.safeStore, safeCommand, REGISTER);
        return safeCommand.current().asCommitted().waitingOn.executeAtLeast();
    }
}
