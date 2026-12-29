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

package accord.coordinate;

import java.util.function.BiConsumer;

import accord.api.RoutingKey;
import accord.coordinate.tracking.AbstractTracker;
import accord.coordinate.tracking.QuorumTracker;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.CheckStatus;
import accord.messages.CheckStatus.CheckStatusOk;
import accord.messages.CheckStatus.CheckStatusReply;
import accord.messages.CheckStatus.IncludeInfo;
import accord.primitives.Participants;
import accord.primitives.SaveStatus;
import accord.primitives.TxnId;
import accord.topology.Topologies;
import accord.utils.async.AsyncResult;
import accord.utils.async.AsyncResults;

import static accord.coordinate.tracking.RequestStatus.Failed;
import static accord.coordinate.tracking.RequestStatus.Success;
import static accord.topology.SelectShards.ALL;

/**
 * Find out if a quorum of the home shard has a transaction as invalidated. It can't be committed any more in this case.
 */
public class CheckInvalidated extends AbstractCoordination<Participants<?>, Boolean, CheckStatusReply, Void>
{
    private final QuorumTracker tracker;

    private CheckInvalidated(Node node, Topologies topologies, TxnId txnId, Participants<?> home, BiConsumer<? super Boolean, Throwable> callback)
    {
        super(node, node.someExclusiveExecutor(), txnId, home, topologies.nodes(), callback);
        this.tracker = new QuorumTracker(topologies);
    }

    public static AsyncResult<Boolean> checkInvalidated(Node node, TxnId txnId, RoutingKey homeKey)
    {
        AsyncResult.Settable<Boolean> result = AsyncResults.settable();
        try
        {
            Participants<?> home = Participants.singleton(txnId.domain(), homeKey);
            Topologies topologies = node.topology().active().forEpoch(home, txnId.epoch(), ALL);
            // the replicas that are left may not have seen a decision
            if (topologies.current().shards().get(0).hasLostQuorum())
                result.setSuccess(false);
            else
                new CheckInvalidated(node, topologies, txnId, home, result.settingCallback()).start();
        }
        catch (Throwable t)
        {
            result.tryFailure(t);
        }
        return result;
    }

    @Override
    void start()
    {
        super.start();
        contact((to, nodeStatus) -> new CheckStatus(txnId, scope, txnId.epoch(), IncludeInfo.No, null));
    }

    @Override
    public void onSuccessInternal(Id from, int fromIndex, CheckStatusReply reply)
    {
        if (!reply.isOk() || ((CheckStatusOk) reply).maxSaveStatus != SaveStatus.Invalidated)
            onFailureInternal(from, fromIndex, null);
        else if (tracker.recordSuccess(from) == Success)
            finishWithSuccess(true);
    }

    @Override
    public void onFailureInternal(Id from, int fromIndex, Throwable failure)
    {
        if (tracker.recordFailure(from) == Failed)
            finishWithSuccess(false);
    }

    // too many replicas are known to be down
    @Override
    void finishOnExaustion()
    {
        finishWithSuccess(false);
    }

    @Override
    public AbstractTracker<?> tracker()
    {
        return tracker;
    }

    @Override
    public CoordinationKind kind()
    {
        return CoordinationKind.Other;
    }
}
