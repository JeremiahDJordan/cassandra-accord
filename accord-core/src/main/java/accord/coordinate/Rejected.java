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

import javax.annotation.Nullable;

import accord.api.Agent;
import accord.api.RoutingKey;
import accord.primitives.TxnId;
import accord.utils.Invariants;

/**
 * Thrown when a transaction has been invalidated
 */
public class Rejected extends Invalidated
{
    private final boolean isOverloaded;
    private volatile boolean isInvalidated;

    public static Rejected rejected(Agent agent, TxnId txnId, @Nullable RoutingKey homeKey)
    {
        agent.coordinatorEvents().onRejected(txnId);
        return new Rejected(txnId, homeKey, false);
    }

    public static Rejected overloaded(Agent agent, TxnId txnId, @Nullable RoutingKey homeKey)
    {
        agent.coordinatorEvents().onRejected(txnId);
        return new Rejected(txnId, homeKey, true);
    }

    private Rejected(TxnId txnId, @Nullable RoutingKey homeKey, boolean isOverloaded)
    {
        super(txnId, homeKey);
        this.isOverloaded = isOverloaded;
    }

    private Rejected(TxnId txnId, @Nullable RoutingKey homeKey, Rejected cause)
    {
        super(txnId, homeKey, cause);
        this.isOverloaded = cause.isOverloaded;
        this.isInvalidated = cause.isInvalidated;
    }

    void setInvalidated()
    {
        isInvalidated = true;
    }

    /**
     * Whether a quorum has accepted the invalidation. The transaction can't take effect any more then, and can be
     * coordinated again with a new id
     */
    public boolean isInvalidated()
    {
        return isInvalidated;
    }

    /**
     * True if the replicas asked for the rejection because too many earlier transactions had not applied (see {@link Agent#softReject}),
     * or because they got the transaction too late (see {@link Agent#rejectPreAccept}). Unless it {@link #isInvalidated()}, a recovery
     * can still execute the transaction
     */
    public boolean isOverloaded()
    {
        return isOverloaded;
    }

    @Override
    public Rejected rethrowable()
    {
        Invariants.require(this.getClass() == Rejected.class);
        return new Rejected(txnId(), homeKey(), this);
    }
}
