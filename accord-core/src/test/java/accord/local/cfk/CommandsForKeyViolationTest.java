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

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import accord.api.ViolationHandler;
import accord.api.ViolationHandler.ViolationHandlerHolder;
import accord.local.cfk.CommandsForKeyUnreadyTest.Harness;
import accord.primitives.Participants;
import accord.primitives.Timestamp;
import accord.primitives.Txn.Kind;
import accord.primitives.TxnId;

import static accord.local.cfk.CommandsForKeyUnreadyTest.KEY;
import static accord.local.cfk.CommandsForKeyUnreadyTest.deps;
import static accord.local.cfk.CommandsForKeyUnreadyTest.txnId;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class CommandsForKeyViolationTest
{
    /**
     * The first transaction after the one that arrives late is a read, which doesn't have to witness it. The write after it does.
     */
    @Test
    public void reportsWriteBehindRead()
    {
        TxnId late = txnId(10, Kind.Read), read = txnId(20, Kind.Read), write = txnId(30, Kind.Write);
        List<TxnId> notWitnessed = new ArrayList<>(), appliedBefore = new ArrayList<>();
        ViolationHandler prev = ViolationHandlerHolder.get();
        ViolationHandlerHolder.set(() -> new ViolationHandler()
        {
            @Override
            public void onDependencyViolation(Participants<?> participants, TxnId txnId, Timestamp executeAt, TxnId by, Timestamp byExecuteAt)
            {
                notWitnessed.add(txnId);
                appliedBefore.add(by);
            }
        });
        try
        {
            Harness harness = new Harness(TxnId.NONE);
            CommandsForKey cfk = harness.update(new CommandsForKey(KEY), harness.applied(read, read, deps()));
            cfk = harness.update(cfk, harness.applied(write, write, deps(read)));
            harness.update(cfk, harness.applied(late, late, deps()));
        }
        finally
        {
            ViolationHandlerHolder.set(() -> prev);
        }
        assertEquals(List.of(late), notWitnessed);
        assertEquals(List.of(write), appliedBefore);
    }
}
