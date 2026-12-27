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

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import accord.api.Scheduler;
import accord.local.Node;
import accord.messages.GetDurableBefore;
import accord.messages.SetGloballyDurable;

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.impl.IntKey.range;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class GlobalDurabilityTest
{
    @Test
    void failedLaunchRefundsReservedPermits()
    {
        Node node = mock(Node.class);
        Scheduler scheduler = mock(Scheduler.class);
        when(node.id()).thenReturn(id(1));
        when(node.scheduler()).thenReturn(scheduler);
        ArgumentCaptor<Runnable> sync = ArgumentCaptor.forClass(Runnable.class);
        when(scheduler.selfRecurring(sync.capture(), anyLong(), any())).thenReturn(Scheduler.CANCELLED);

        GlobalDurability durability = new GlobalDurability(node);
        durability.setMaxConcurrency(2);
        durability.updateTopology(topology(shard(range(0, 100), idList(1, 2))));
        durability.setSelectSendTo(t -> id(2));
        durability.setSelectReadFrom(t -> id(2));
        when(node.send(eq(id(2)), any(SetGloballyDurable.class), any(), any(), any()))
        .thenThrow(new IllegalStateException("injected launch failure"))
        .thenReturn(null);

        durability.start();
        sync.getValue().run();
        sync.getValue().run();
        verify(node, times(2)).send(eq(id(2)), any(SetGloballyDurable.class), any(), any(), any());
        verify(node).send(eq(id(2)), any(GetDurableBefore.class), any(), any(), any());
    }
}
