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

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;

import accord.Utils;
import accord.api.Data;
import accord.api.MessageSink.ReplySink;
import accord.api.ProtocolModifiers;
import accord.api.Query;
import accord.api.Read;
import accord.api.Result.PersistableResult;
import accord.api.RoutingKey;
import accord.api.Update;
import accord.api.Write;
import accord.coordinate.ExecuteFlag.ExecuteFlags;
import accord.impl.IntKey;
import accord.impl.TopologyFactory;
import accord.impl.mock.MockCluster;
import accord.local.CheckedCommands;
import accord.local.Command;
import accord.local.CommandStore;
import accord.local.ExecutionContext;
import accord.local.Node;
import accord.local.SafeCommand;
import accord.local.StoreParticipants;
import accord.primitives.Ballot;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.PartialDeps;
import accord.primitives.PartialTxn;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Route;
import accord.primitives.SaveStatus;
import accord.primitives.Seekables;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.primitives.Unseekables;
import accord.primitives.Writes;
import accord.topology.Topologies;
import accord.topology.Topology;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncResults;
import org.assertj.core.api.Assertions;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.coordinate.ExecuteFlag.HAS_UNIQUE_HLC;
import static accord.primitives.Routable.Domain.Key;
import static accord.utils.Invariants.illegalState;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.mockito.ArgumentMatchers.any;

class ReadDataTest
{
    private static final Node.Id ID1 = id(1);
    private static final Node.Id ID2 = id(2);
    private static final Node.Id ID3 = id(3);
    private static final List<Node.Id> IDS = List.of(ID1, ID2, ID3);
    private static final Range RANGE = IntKey.range(0, 100);
    private static final Ranges RANGES = Ranges.single(RANGE);
    private static final Topology TOPOLOGY = TopologyFactory.toTopology(IDS, 3, RANGE);
    private static final Topologies TOPOLOGIES = Utils.topologies(TOPOLOGY);

    private void test(Consumer<State> fn)
    {
        ReplySink sink = Mockito.mock(ReplySink.class);
        Node node = createNode(ID1, TOPOLOGY, sink, new MockCluster.Clock(100));

        Keys keys = Keys.of(IntKey.key(1), IntKey.key(43));
        TxnId txnId = node.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Key);

        AsyncResults.SettableResult<Data> readResult = new AsyncResults.SettableResult<>();

        Set<Object> readKeys = new HashSet<>();
        Read read = mockRead(keys, readResult, readKeys);
        Query query = Mockito.mock(Query.class);
        Update update = Mockito.mock(Update.class);
        Mockito.when(update.intersecting(any())).thenReturn(update);
        Mockito.doReturn(keys).when(update).keys(); // Writes applies the keys of our own Update

        Txn txn = new Txn.InMemory(keys, read, query, update);
        PartialTxn partialTxn = txn.intersecting(RANGES, true);

        fn.accept(new State(node, sink, txnId, partialTxn, readResult, readKeys));
    }

    private Read mockRead(Keys keys, AsyncResults.SettableResult<Data> readResult, Set<Object> readKeys)
    {
        Read read = Mockito.mock(Read.class);
        Mockito.when(read.intersecting(any())).thenAnswer(i -> mockRead(keys.overlapping((Unseekables) i.getArgument(0)), readResult, readKeys));
        Mockito.when(read.merge(any())).thenReturn(read);
        Mockito.when(read.keys()).thenReturn((Seekables)keys);
        Mockito.when(read.read(any(), any(), any())).thenAnswer(new Answer<AsyncChain<Data>>()
        {
            private final boolean called = false;
            @Override
            public AsyncChain<Data> answer(InvocationOnMock call) throws Throwable
            {
                readKeys.add(call.getArgument(1));
                if (called) throw illegalState("Multiple calls");
                return readResult.chain();
            }
        });
        return read;
    }

    @Test
    public void readyToExecuteObsoleteFromTracker()
    {
        // status=ReadyToExecute, so read will happen right away; obsolete marked by ObsoleteTracker
        test(state -> {
            state.readyToExecute();

            ReplyContext replyContext = state.process();
            Mockito.verifyNoInteractions(state.sink);

            state.apply();
            state.readResult.setSuccess(Mockito.mock(Data.class));
            Mockito.verify(replyContext).reply(Mockito.eq(state.node.id()), Mockito.eq(state.sink), Mockito.eq(ReadData.CommitOrReadNack.Redundant), Mockito.isNull());
        });
    }

    @Test
    public void commitObsoleteFromTracker()
    {
        // status=Commit, will listen waiting for ReadyToExecute; obsolete marked by status listener
        test(state -> {
            state.forEach(store -> check(store.chain(ExecutionContext.unsequenced(state.txnId, "Test"), safe -> {
                CheckedCommands.preaccept(safe, state.txnId, state.partialTxn, state.route);
                CheckedCommands.accept(safe, state.txnId, Ballot.ZERO, state.partialRoute, state.executeAt, state.deps);

                SafeCommand safeCommand = safe.ifInitialised(state.txnId);
                StoreParticipants participants = StoreParticipants.execute(safe, state.route, state.txnId, state.txnId.epoch());
                PartialTxn txn = state.partialTxn.intersecting(participants.owns(), true);
                safeCommand.stable(safe, participants, Ballot.ZERO, state.executeAt, txn, state.deps, Command.WaitingOn.empty(state.txnId.domain()));
            })));

            ReplyContext replyContext = state.process();

            state.apply();
            state.readResult.setSuccess(Mockito.mock(Data.class));

            Mockito.verify(replyContext).reply(Mockito.eq(state.node.id()), Mockito.eq(state.sink), Mockito.eq(ReadData.CommitOrReadNack.Redundant), Mockito.isNull());
        });
    }

    @Test
    public void mapReduceMarksObsolete()
    {
        // status=Commit, will listen waiting for ReadyToExecute; obsolete marked by status listener
        test(state -> {
            List<CommandStore> stores = stores(state);
            // this test is a bit implementation specific... so if implementations change this may need an update
            // since mapReduceConsume walks the store in id order, by making sure the stores involved in this test
            // are in the "right" order, can make sure to hit a very specific edge case
            Collections.sort(stores, Comparator.comparingInt(CommandStore::id));
            CommandStore store = stores.get(0);

            // ack doesn't get called due to waitingOnCount not being -1, can only happen once
            // the process command completes
            state.readResult.setSuccess(Mockito.mock(Data.class));
            state.readyToExecute(store);

            store = stores.get(1);
            check(store.chain(ExecutionContext.unsequenced(state.txnId, "Test"), safeStore -> {
                StoreParticipants participants = StoreParticipants.notAccept(safeStore, state.route, state.txnId);
                SafeCommand safeCommand = safeStore.get(state.txnId, participants);
                Command prev = safeCommand.current();
                safeCommand.commitInvalidated(safeStore);
            }));

            ReplyContext replyContext = state.process();

            Mockito.verify(replyContext).reply(Mockito.eq(state.node.id()), Mockito.eq(state.sink), Mockito.eq(ReadData.CommitOrReadNack.Redundant), Mockito.isNull());
        });
    }

    @Test
    public void mapReduceAllStageMarksObsolete()
    {
        test(state -> {
            List<CommandStore> stores = stores(state);
            stores.forEach(store -> check(store.chain(ExecutionContext.unsequenced(state.txnId, "Test"), safeStore -> {
                StoreParticipants participants = StoreParticipants.notAccept(safeStore, state.route, state.txnId);
                SafeCommand command = safeStore.get(state.txnId, participants);
                command.commitInvalidated(safeStore);
            })));
            ReplyContext replyContext = state.process();

            Mockito.verify(replyContext).reply(Mockito.eq(state.node.id()), Mockito.eq(state.sink), Mockito.eq(ReadData.CommitOrReadNack.Redundant), Mockito.isNull());
        });
    }

    /**
     * The ranges become unavailable while they are read, so their data must not be in the reply
     */
    @Test
    public void rangesBecomeUnavailableDuringRead()
    {
        test(state -> {
            state.readyToExecute();
            ReplyContext replyContext = state.process();
            state.forEach(store -> check(store.chain(ExecutionContext.unsequenced(state.txnId, "Test"), safeStore -> {
                safeStore.markUnsafeToRead(RANGES);
            })));

            Data data = Mockito.mock(Data.class);
            Mockito.when(data.merge(any())).thenReturn(data);
            Mockito.when(data.without(any())).thenAnswer(i -> ((Ranges) i.getArgument(0)).isEmpty() ? data : null);
            Mockito.when(data.validateReply(any(), any(), Mockito.anyLong())).thenReturn(true);
            state.readResult.setSuccess(data);

            ArgumentCaptor<Reply> reply = ArgumentCaptor.forClass(Reply.class);
            Mockito.verify(replyContext).reply(Mockito.eq(state.node.id()), Mockito.eq(state.sink), reply.capture(), Mockito.isNull());
            ReadData.ReadOk ok = (ReadData.ReadOk) reply.getValue();
            Assertions.assertThat(ok.unavailable.containsAll(state.keys.toParticipants())).isTrue();
            Assertions.assertThat(ok.data).isNull();
        });
    }

    /**
     * The read has no listener, and its data has a later timestamp than the transaction. This is fine unless the
     * transaction, or one after it, may have been applied.
     */
    @Test
    public void laterTimestampWithoutListener()
    {
        testLaterTimestamp(state -> {}, true);
        testLaterTimestamp(State::apply, false);
    }

    private void testLaterTimestamp(Consumer<State> duringRead, boolean expectOk)
    {
        boolean detectsFutureReads = ProtocolModifiers.dataStoreDetectsFutureReads();
        setDataStoreDetectsFutureReads(true);
        try
        {
            test(state -> {
                state.readyToExecute();
                ReplyContext replyContext = state.process(ExecuteFlags.get(HAS_UNIQUE_HLC));
                duringRead.accept(state);

                Data data = Mockito.mock(Data.class);
                Mockito.when(data.merge(any())).thenReturn(data);
                Mockito.when(data.validateReply(any(), any(), Mockito.anyLong())).thenReturn(false);
                state.readResult.setSuccess(data);

                ArgumentCaptor<Reply> reply = ArgumentCaptor.forClass(Reply.class);
                Mockito.verify(replyContext).reply(Mockito.eq(state.node.id()), Mockito.eq(state.sink), reply.capture(), Mockito.isNull());
                if (expectOk) Assertions.assertThat(((ReadData.ReadOk) reply.getValue()).data).isSameAs(data);
                else Assertions.assertThat(reply.getValue()).isEqualTo(ReadData.CommitOrReadNack.Redundant);
            });
        }
        finally
        {
            setDataStoreDetectsFutureReads(detectsFutureReads);
        }
    }

    private static void setDataStoreDetectsFutureReads(boolean value)
    {
        try
        {
            Field field = ProtocolModifiers.class.getDeclaredField("dataStoreDetectsFutureReads");
            field.setAccessible(true);
            field.set(null, value);
        }
        catch (ReflectiveOperationException e)
        {
            throw new AssertionError(e);
        }
    }

    @Test
    public void readsOwnTxnIfMessageHasNoneOfIt()
    {
        test(state -> {
            state.readyToExecute();
            assertReadsAllKeys(state, state.partialTxn.intersecting(Ranges.EMPTY, true));
        });
    }

    @Test
    public void readsOwnTxnIfMessageHasOneOfItsKeys()
    {
        test(state -> {
            state.readyToExecute();
            assertReadsAllKeys(state, state.partialTxn.intersecting(Ranges.single(IntKey.range(42, 43)), true));
        });
    }

    @Test
    public void appliedWriteIsRedundantIfMessageHasNoneOfIt()
    {
        test(state -> {
            state.readyToExecute();
            state.apply();
            ReplyContext replyContext = stableThenRead(state, state.partialTxn.intersecting(Ranges.EMPTY, true));
            Mockito.verify(replyContext).reply(Mockito.eq(state.node.id()), Mockito.eq(state.sink), Mockito.eq(ReadData.CommitOrReadNack.Redundant), Mockito.isNull());
        });
    }

    private static ReplyContext stableThenRead(State state, PartialTxn sent)
    {
        ReplyContext replyContext = Mockito.mock(ReplyContext.class);
        StableThenRead read = StableThenRead.SerializerSupport.create(state.txnId, state.partialRoute, Commit.Kind.StableFastPath, state.txnId.epoch(), state.executeAt, sent, state.deps, state.route);
        read.process(state.node, state.node.id(), replyContext);
        return replyContext;
    }

    private static void assertReadsAllKeys(State state, PartialTxn sent)
    {
        ReplyContext replyContext = stableThenRead(state, sent);
        Data data = Mockito.mock(Data.class);
        Mockito.when(data.merge(any())).thenReturn(data);
        Mockito.when(data.validateReply(any(), any(), Mockito.anyLong())).thenReturn(true);
        state.readResult.setSuccess(data);

        Assertions.assertThat(state.readKeys).containsExactlyInAnyOrderElementsOf(state.keys);
        Mockito.verify(replyContext).reply(Mockito.eq(state.node.id()), Mockito.eq(state.sink), any(ReadData.ReadOk.class), Mockito.isNull());
    }

    private static List<CommandStore> stores(State state)
    {
        List<CommandStore> stores = new ArrayList<>(2);
        state.forEach(stores::add);
        Assertions.assertThat(stores).hasSize(2);
        // block duplicate stores
        Map<Integer, Long> counts = stores.stream().map(CommandStore::id).collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
        for (Map.Entry<Integer, Long> e : counts.entrySet())
        {
            if (e.getValue() == 1) continue;
            throw new AssertionError("Duplicate command store detected with id: " + e.getKey());
        }
        return stores;
    }

    private static void check(AsyncChain<Void> execute)
    {
        try
        {
            getUninterruptibly(execute);
        }
        catch (ExecutionException e)
        {
            throw new AssertionError(e.getCause());
        }
    }

    private static class State
    {
        private final Node node;
        private final ReplySink sink;
        private final TxnId txnId;
        private final PartialTxn partialTxn;
        private final Keys keys;
        private final RoutingKey key;
        private final FullRoute<?> route;
        private final Route<?> partialRoute;
        private final Timestamp executeAt;
        private final PartialDeps deps;
        private final AsyncResults.SettableResult<Data> readResult;
        private final Set<Object> readKeys;

        State(Node node, ReplySink sink, TxnId txnId, PartialTxn partialTxn, AsyncResults.SettableResult<Data> readResult, Set<Object> readKeys)
        {
            this.node = node;
            this.sink = sink;
            this.txnId = txnId;
            this.partialTxn = partialTxn;
            this.keys = (Keys) partialTxn.keys();
            this.key = keys.get(0).toUnseekable();
            this.route = keys.toRoute(key.toUnseekable());
            this.partialRoute = route.overlapping(RANGES);
            this.executeAt = txnId;
            this.deps = PartialDeps.builder(partialRoute, true).build();
            this.readResult = readResult;
            this.readKeys = readKeys;
        }

        void readyToExecute(CommandStore store)
        {
            check(store.chain(ExecutionContext.unsequenced(txnId, "Test"), safe -> {
                CheckedCommands.preaccept(safe, txnId, partialTxn, route);
                CheckedCommands.accept(safe, txnId, Ballot.ZERO, partialRoute, executeAt, deps);
                CheckedCommands.commit(safe, SaveStatus.Stable, Ballot.ZERO, txnId, route, partialTxn, executeAt, deps);
            }));
        }

        void readyToExecute()
        {
            forEach(this::readyToExecute);
        }

        private void forEach(Consumer<CommandStore> fn)
        {
            keys.toParticipants().stream().map(node.commandStores()::unsafeForKey).distinct().forEach(fn);
        }

        AsyncResults.SettableResult<Void> apply()
        {
            AsyncResults.SettableResult<Void> writeResult = new AsyncResults.SettableResult<>();
            Write write = Mockito.mock(Write.class);
            Mockito.when(write.apply(any(), any(), any(), any(), any())).thenAnswer(mock -> writeResult.chain());
            Writes writes = new Writes(txnId, executeAt, keys, write);

            forEach(store -> check(store.chain(ExecutionContext.unsequenced(txnId, "Test"), safe -> {
                CheckedCommands.apply(safe, txnId, route, executeAt, deps, partialTxn, writes, Mockito.mock(PersistableResult.class));
            })));
            return writeResult;
        }

        ReplyContext process()
        {
            return process(ExecuteFlags.none());
        }

        ReplyContext process(ExecuteFlags flags)
        {
            ReplyContext replyContext = Mockito.mock(ReplyContext.class);
            ReadData readData = new ReadTxnData(node.id(), TOPOLOGIES, txnId, keys.toParticipants(), null, null, txnId.epoch(), flags);
            readData.process(node, node.id(), replyContext);
            return replyContext;
        }
    }
}