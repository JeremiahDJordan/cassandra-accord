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
import accord.local.cfk.CommandsForKeyUnreadyTest.Harness;
import accord.primitives.Deps;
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
        TxnId earlierWrite = txnId(5, Txn.Kind.Write);
        Timestamp earlierWriteExecuteAt = Timestamp.fromValues(1, 45, new Node.Id(1));
        TxnId syncPoint = rangeSyncPoint(10);
        TxnId laterWrite = txnId(20, Txn.Kind.Write);
        TxnId readyAt = rangeSyncPoint(30);
        TxnId dependency = txnId(40, Txn.Kind.Write);

        Harness harness = new Harness(TxnId.NONE);
        CommandsForKey cfk = new CommandsForKey(KEY);
        cfk = harness.update(cfk, harness.applied(earlierWrite, earlierWriteExecuteAt, Deps.NONE));
        cfk = harness.update(cfk, harness.applied(laterWrite, Timestamp.fromValues(1, 50, new Node.Id(1)), Deps.NONE));
        cfk = harness.withBoundsAtLeast(cfk, readyAt);
        cfk = harness.update(cfk, harness.applied(dependency, dependency, Deps.NONE));

        Command command = harness.stable(syncPoint, syncPoint, deps(dependency));
        harness.canon.byId.put(syncPoint, command);
        harness.safeCfk.set(cfk);
        CommandsForKeyTest.TestSafeCommand safeCommand = new CommandsForKeyTest.TestSafeCommand(syncPoint, harness.canon, command);
        cfk.registerUnmanaged(harness.safeStore, safeCommand, REGISTER);
        assertEquals(earlierWriteExecuteAt, safeCommand.current().asCommitted().waitingOn.executeAtLeast());
    }
}
