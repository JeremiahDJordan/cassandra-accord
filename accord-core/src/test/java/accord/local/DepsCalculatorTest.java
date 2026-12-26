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

package accord.local;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

import accord.api.Agent;
import accord.impl.IntKey;
import accord.impl.TestAgent;
import accord.local.CommandSummaries.SummaryStatus;
import accord.local.DepsCalculator.SynchronousDepsCalculator;
import accord.primitives.Routable.Domain;
import accord.primitives.RoutingKeys;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import org.mockito.Mockito;

import static accord.coordinate.ExecuteFlag.READY_TO_EXECUTE;
import static accord.local.CommandSummaries.SummaryStatus.APPLIED;
import static accord.local.CommandSummaries.SummaryStatus.NOT_DIRECTLY_WITNESSED;
import static accord.local.CommandSummaries.SummaryStatus.PREACCEPTED;
import static accord.local.CommandSummaries.SummaryStatus.STABLE;
import static accord.primitives.Status.Durability.NotDurable;
import static accord.primitives.Timestamp.Flag.SOFT_REJECT;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class DepsCalculatorTest
{
    private static final Agent REJECT_ANY_BACKLOG = new TestAgent()
    {
        @Override
        public boolean softReject(long unappliedCount, long maxUnappliedAge, long cumulativeUnappliedAge)
        {
            return unappliedCount > 0;
        }
    };

    @Test
    public void testSoftReject()
    {
        test(PREACCEPTED, true, false);
        test(STABLE, true, false);
        test(APPLIED, false, true);
    }

    /**
     * We may never apply a transaction that we only know from the dependencies of others, so it is no backlog, but it isn't known to be applied either.
     */
    @Test
    public void testNoSoftRejectForTransitiveDependencies()
    {
        test(NOT_DIRECTLY_WITNESSED, false, false);
    }

    @Test
    public void testSoftRejectLimitsLeaveOutTransitiveDependencies()
    {
        List<Long> limits = new ArrayList<>();
        Agent agent = new TestAgent()
        {
            @Override
            public boolean softReject(long unappliedCount, long maxUnappliedAge, long cumulativeUnappliedAge)
            {
                limits.addAll(Arrays.asList(unappliedCount, maxUnappliedAge, cumulativeUnappliedAge));
                return false;
            }
        };
        Node node = Mockito.mock(Node.class);
        Mockito.when(node.agent()).thenReturn(agent);
        IntKey.Routing key = IntKey.routing(1);
        TxnId txnId = txnId(100);
        try (SynchronousDepsCalculator calculator = new SynchronousDepsCalculator(txnId, txnId, RoutingKeys.of(key)))
        {
            calculator.visit(txnId, null, NOT_DIRECTLY_WITNESSED, NotDurable, key, txnId(1));
            calculator.visit(txnId, null, PREACCEPTED, NotDurable, key, txnId(90));
            calculator.visit(txnId, null, STABLE, NotDurable, key, txnId(95));
            calculator.executeAt(txnId, node);
        }
        assertEquals(Arrays.asList(2L, 10L, 15L), limits);
    }

    private static void test(SummaryStatus status, boolean softReject, boolean readyToExecute)
    {
        Node node = Mockito.mock(Node.class);
        Mockito.when(node.agent()).thenReturn(REJECT_ANY_BACKLOG);
        IntKey.Routing key = IntKey.routing(1);
        TxnId txnId = txnId(2);
        try (SynchronousDepsCalculator calculator = new SynchronousDepsCalculator(txnId, txnId, RoutingKeys.of(key)))
        {
            calculator.visit(txnId, null, status, NotDurable, key, txnId(1));
            assertEquals(softReject, calculator.executeAt(txnId, node).is(SOFT_REJECT));
            assertEquals(readyToExecute, calculator.executeFlags().contains(READY_TO_EXECUTE));
        }
    }

    private static TxnId txnId(long hlc)
    {
        return new TxnId(1, hlc, 0, Txn.Kind.Write, Domain.Key, new Node.Id(1));
    }
}
