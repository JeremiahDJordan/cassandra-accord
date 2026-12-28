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

package accord.messages;

import javax.annotation.Nullable;

import accord.api.Data;
import accord.api.LocalListeners.Registered;
import accord.local.Command;
import accord.local.LogFaultException;
import accord.local.Node;
import accord.local.SafeCommand;
import accord.local.SafeCommandStore;
import accord.primitives.Participants;
import accord.primitives.Ranges;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.topology.Topologies;
import accord.utils.Invariants;
import accord.utils.async.Cancellable;

import static accord.messages.MessageType.StandardMessage.WAIT_UNTIL_APPLIED_REQ;
import static accord.primitives.SaveStatus.Applied;
import static accord.primitives.SaveStatus.Vestigial;

/**
 * Wait until the transaction has been applied locally
 */
public class WaitUntilApplied extends ReadData
{
    public static class SerializerSupport
    {
        public static WaitUntilApplied create(TxnId txnId, Participants<?> scope, long minEpoch, long executeAtEpoch)
        {
            return new WaitUntilApplied(txnId, scope, minEpoch, null, executeAtEpoch);
        }
    }

    private static final ExecuteOn EXECUTE_ON = new ExecuteOn(Applied, Vestigial);
    private final long minEpoch;
    private long retryInLaterEpoch;

    public WaitUntilApplied(Node.Id to, Topologies topologies, TxnId txnId, Participants<?> scope, long executeAtEpoch)
    {
        this(to, topologies, txnId, scope, null, executeAtEpoch);
    }

    public WaitUntilApplied(Node.Id to, Topologies topologies, TxnId txnId, Participants<?> scope, @Nullable Timestamp executeAt, long executeAtEpoch)
    {
        super(to, topologies, txnId, scope, null, executeAt, executeAtEpoch);
        this.minEpoch = topologies.oldestEpoch();
        Invariants.require(minEpoch <= executeAtEpoch);
    }

    protected WaitUntilApplied(TxnId txnId, Participants<?> scope, long minEpoch, @Nullable Timestamp executeAt, long executeAtEpoch)
    {
        super(txnId, scope, null, executeAt, executeAtEpoch);
        this.minEpoch = minEpoch;
    }

    @Override
    public long minEpoch()
    {
        return minEpoch;
    }

    @Override
    protected ExecuteOn executeOn()
    {
        return EXECUTE_ON;
    }

    @Override
    public ReadType kind()
    {
        return ReadType.waitUntilApplied;
    }

    // we haven't applied, so must not reply as if we only couldn't read, also for ranges we have lost by executeAtEpoch;
    // but not for those lost before our own epoch, as we may refuse them until they retire, which needs our answer
    @Override
    protected CommitOrReadNack refuseInternal(SafeCommandStore safeStore)
    {
        long fromEpoch = (executeAt == null ? txnId : executeAt).epoch();
        if (safeStore.ranges().allBetween(fromEpoch, executeAtEpoch).intersects(scope))
            throw new LogFaultException(toString());
        return null;
    }

    @Override
    public boolean notify(SafeCommandStore safeStore, SafeCommand safeCommand)
    {
        if (!isPending() || actionFor(safeCommand.current()) != StoreAction.EXECUTE)
            return super.notify(safeStore, safeCommand);

        read(safeStore, safeCommand.current());
        // the task that applies the command can still fail, and then we have to be notified again
        return true;
    }

    @Override
    protected void read(SafeCommandStore safeStore, Command command)
    {
        long retryInLaterEpoch = ReadEphemeralTxnData.retryInLaterEpoch(executeAtEpoch, safeStore, command);
        int storeId = safeStore.commandStore().id();
        Ranges unavailable = unavailable(safeStore, command, executeAtEpoch);
        safeStore.afterSuccess(() -> onApplied(storeId, unavailable, retryInLaterEpoch));
    }

    private void onApplied(int storeId, Ranges unavailable, long retryInLaterEpoch)
    {
        Registered cancelSelf;
        Cancellable clear;
        synchronized (this)
        {
            // the request can have ended meanwhile, or have been notified more than once
            if (!isPending() || !waitingOn.contains(storeId))
                return;

            if (retryInLaterEpoch > this.retryInLaterEpoch)
                this.retryInLaterEpoch = retryInLaterEpoch;
            cancelSelf = listeners.remove(storeId);
            clear = onOneSuccessInternal(storeId, unavailable);
        }
        if (cancelSelf != null)
            cancelSelf.cancel();
        cleanup(clear);
    }

    @Override
    protected void reply(Ranges unavailable, Data data, long uniqueHlc)
    {
        if (data != null) data.validateReply(txnId, executeAt, uniqueHlc);
        ReadReply reply = retryInLaterEpoch > 0 ? new ReadOkWithFutureEpoch(unavailable, data, retryInLaterEpoch)
                                                : new ReadOk(unavailable, data, uniqueHlc);
        reply(reply, null);
    }

    @Override
    public MessageType type()
    {
        return WAIT_UNTIL_APPLIED_REQ;
    }

    @Override
    public String toString()
    {
        return "WaitUntilApplied{" +
               "txnId:" + txnId +
               '}';
    }
}
