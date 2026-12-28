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

package accord.impl.progresslog;

import org.junit.jupiter.api.Test;

import accord.api.ProgressLog.BlockedUntil;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.CommandStore;
import accord.local.Node;
import accord.primitives.SaveStatus;
import accord.topology.TopologyManager;

import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DefaultProgressLogTest
{
    @Test
    public void testTimersAnHourApart()
    {
        MockCluster.Clock clock = new MockCluster.Clock(1);
        Node node = mock(Node.class);
        CommandStore store = mock(CommandStore.class);
        TopologyManager topology = mock(TopologyManager.class);
        when(topology.epoch()).thenReturn(1L);
        when(node.topology()).thenReturn(topology);
        when(node.recentElapsed(MICROSECONDS)).thenAnswer(ignore -> MILLISECONDS.toMicros(clock.now()));
        TestAgent agent = new TestAgent.RethrowAgent(clock);
        when(node.agent()).thenReturn(agent);
        when(store.agent()).thenReturn(agent);

        DefaultProgressLog log = new DefaultProgressLog(node, store);
        log.unsafeStart();
        TxnState state = log.ensure(clock.idForNode(1, 1));
        state.waiting().setBlockedUntil(null, log, BlockedUntil.CanApply);
        clock.increment(HOURS.toMillis(1));
        state.home().set(null, log, HomePhase.Undecided, Progress.Queued);
        log.accept(null);

        state.waiting().record(log, SaveStatus.Applied);
        assertFalse(log.isWaitingStateActive(state.txnId));
        assertEquals(1, log.pendingHome());
    }
}
