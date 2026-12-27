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

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Test;

import accord.api.Agent;
import accord.api.DataStore;
import accord.api.Journal;
import accord.api.LocalListeners;
import accord.api.ProgressLog;
import accord.api.ProgressLog.NoOpProgressLog;
import accord.api.Scheduler;
import accord.coordinate.CoordinationAdapter;
import accord.impl.DefaultLocalListeners;
import accord.impl.DefaultRemoteListeners;
import accord.impl.DefaultTimeouts;
import accord.impl.InMemoryCommandStore;
import accord.impl.InMemorySafeCommand;
import accord.impl.InMemorySafeCommandsForKey;
import accord.impl.IntKey;
import accord.impl.SizeOfIntersectionSorter;
import accord.impl.TestAgent;
import accord.impl.TopologyFactory;
import accord.impl.basic.InMemoryJournal;
import accord.impl.mock.MockCluster;
import accord.impl.mock.MockStore;
import accord.impl.mock.MockTopologyService;
import accord.local.Node.Id;
import accord.local.RedundantStatus.SomeStatus;
import accord.local.UniqueTimeService.AtomicUniqueTime;
import accord.primitives.Ballot;
import accord.primitives.Deps;
import accord.primitives.FullRangeRoute;
import accord.primitives.Range;
import accord.primitives.RangeDeps;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.RoutableKey;
import accord.primitives.SaveStatus;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.utils.DefaultRandom;
import accord.utils.ImmutableBitSet;
import accord.utils.LargeBitSet;
import accord.utils.RandomSource;
import accord.utils.async.AsyncChainUtils;
import org.assertj.core.api.Assertions;

import static accord.Utils.id;
import static accord.Utils.writeTxn;
import static accord.local.RedundantStatus.SomeStatus.GC_BEFORE_AND_LOCALLY_DURABLE;
import static accord.local.RedundantStatus.SomeStatus.LOCALLY_APPLIED_ONLY;
import static accord.local.RedundantStatus.SomeStatus.LOCALLY_WITNESSED_ONLY;
import static accord.local.RedundantStatus.SomeStatus.LOG_INCOMPLETE_ONLY;
import static accord.local.RedundantStatus.SomeStatus.LOG_UNAVAILABLE_ONLY;
import static accord.local.RedundantStatus.SomeStatus.SHARD_APPLIED_ONLY;
import static accord.local.RedundantStatus.SomeStatus.UNREADY_ONLY;
import static accord.primitives.Status.Durability.NotDurable;
import static accord.primitives.Timestamp.Flag.SHARD_BOUND;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * This file was authored by LLM
 * 
 * A {@link Command.WaitingOn} is filtered against {@link RedundantBefore} when it is <i>initialised</i> (at
 * Commit/Stable, see {@code Commands.initialiseWaitingOn}) and thereafter only when one of its dependencies notifies
 * us. A rebootstrap installs its UNREADY / LOG_INCOMPLETE / LOG_UNAVAILABLE bound only once its bound sync point is
 * durable - i.e. after that sync point has been stabilised locally with a {@code WaitingOn} computed under the old
 * bounds - so the bound arrives too late for the filter, and the dependencies it makes redundant must be cleared some
 * other way.
 * <p>
 * That matters because such a dependency may be a proposal whose agreement was abandoned (timed out, preempted,
 * invalidated): it will never apply anywhere, so no notification will ever arrive, and any local waiter stays
 * {@code PreApplied} for the life of the process - which is how a rebootstrap's bound sync point can fail to achieve
 * {@code MinorityQuorumAndWaitedForAll} indefinitely.
 * <p>
 * Advancing the bound is therefore required to re-filter the waiters it affects. The registrations we are about to
 * drop ({@code LocalListeners.clearBefore}) are precisely the index of who those waiters are - and, critically, that
 * work must not be abandoned by a {@link LogFaultException}: a fault forbids us from <i>concluding</i> anything from an
 * absent or undecided record, and must not additionally silence the only thing that will ever unblock a waiter on it.
 */
public class RedundantBoundWaiterTest
{
    private static final Id ID1 = id(1);
    private static final List<Id> IDS = Lists.newArrayList(ID1, id(2), id(3));
    private static final Range FULL_RANGE = IntKey.range(0, 100);
    private static final Ranges FULL_RANGES = Ranges.single(FULL_RANGE);
    private static final Topology TOPOLOGY = TopologyFactory.toTopology(IDS, 3, FULL_RANGE);
    private static final Ranges NO_LONGER_OWNED = Ranges.of(IntKey.range(50, 100));
    private static final FullRangeRoute ROUTE = FULL_RANGES.toRoute(IntKey.routing(50));

    /** the abandoned proposal: witnessed (so it is a dependency) but never decided */
    private static final TxnId DEP = syncPoint(1, 100, Txn.Kind.VisibilitySyncPoint);
    /** the rebootstrap's bound sync point, which took DEP as a dependency and is waiting for it locally */
    private static final TxnId WAITER = syncPoint(1, 200, Txn.Kind.ExclusiveSyncPoint);

    private static final RedundantBefore REBUILT_BOUND = RedundantBefore.create(Ranges.of(IntKey.range(0, 50)), WAITER, LOG_INCOMPLETE_ONLY);
    private static final RedundantBefore REBUILT_AND_APPLIED = RedundantBefore.merge(REBUILT_BOUND,
                                                                                     RedundantBefore.create(NO_LONGER_OWNED, Long.MIN_VALUE, 1, syncPoint(1, 150, Txn.Kind.ExclusiveSyncPoint), LOCALLY_APPLIED_ONLY));

    private static TxnId syncPoint(long epoch, long hlc, Txn.Kind kind)
    {
        return new TxnId(epoch, hlc, kind, Domain.Range, ID1);
    }

    @Test
    public void logIncompleteBoundUnblocksWaiterOnAbandonedDependency()
    {
        assertBoundUnblocksWaiter(LOG_INCOMPLETE_ONLY);
    }

    @Test
    public void logUnavailableBoundUnblocksWaiterOnAbandonedDependency()
    {
        assertBoundUnblocksWaiter(LOG_UNAVAILABLE_ONLY);
    }

    /**
     * A plain bootstrap (GAIN_OWNERSHIP/CATCHUP) throws no fault, but is equally stuck without a re-filter:
     * {@code Commands.listenerUpdate} ignores pre-commit statuses, so notifying the waiter about an undecided
     * dependency does nothing at all.
     */
    @Test
    public void unreadyBoundUnblocksWaiterOnAbandonedDependency()
    {
        assertBoundUnblocksWaiter(UNREADY_ONLY);
    }

    private void assertBoundUnblocksWaiter(SomeStatus status)
    {
        InMemoryCommandStore.Synchronized store = createStore();

        install(store, DEP, preAccepted(DEP));
        install(store, WAITER, stableWaitingOn(WAITER, DEP));

        // as Commands does for a dependency in LocalExecution.NotReady
        inStore(store, ExecutionContext.unsequenced(DEP, "Register"), safeStore -> {
            safeStore.registerListener(safeStore.unsafeTryGetNoCleanup(DEP), SaveStatus.Applied, WAITER);
        });
        assertTrue(isWaitingOnDep(store), "expected " + WAITER + " to be waiting on " + DEP);

        // rebootstrap: the bound is the sync point we are waiting on, so everything strictly before it - including the
        // abandoned dependency - is now unready, and (for the log faults) unusable
        inStore(store, ExecutionContext.unsequenced(WAITER, "Bound"), safeStore -> {
            safeStore.upsertRedundantBefore(RedundantBefore.create(FULL_RANGES, WAITER, status));
        });

        assertFalse(isWaitingOnDep(store),
                    "advancing the bound past " + DEP + " must clear it from " + WAITER + "'s WaitingOn; nothing else "
                    + "ever will, as it was never decided");
    }

    /**
     * Pins the reason {@code clearBefore} and the other internal bookkeeping loads must use
     * {@link SafeCommandStore#unsafeTryGetNoLogFault(TxnId)}: the FULL load of an undecided record below a log-fault
     * bound throws, so any bookkeeping that used it would be silently abandoned.
     */
    @Test
    public void bookkeepingLoadOfAFaultedRecordDoesNotThrow()
    {
        InMemoryCommandStore.Synchronized store = createStore();
        install(store, DEP, preAccepted(DEP));

        inStore(store, ExecutionContext.unsequenced(DEP, "Bound"), safeStore -> {
            safeStore.upsertRedundantBefore(RedundantBefore.create(FULL_RANGES, WAITER, LOG_INCOMPLETE_ONLY));
        });

        inStore(store, ExecutionContext.unsequenced(DEP, "Load"), safeStore -> {
            Assertions.assertThatThrownBy(() -> safeStore.unsafeTryGet(DEP))
                      .describedAs("a FULL load of an undecided record below a log-fault bound must refuse")
                      .isInstanceOf(LogFaultException.class);
            Assertions.assertThatCode(() -> safeStore.unsafeTryGetNoLogFault(DEP))
                      .describedAs("... but bookkeeping over the same record must not be abandoned")
                      .doesNotThrowAnyException();
        });
    }

    /**
     * A sync point after DEP was applied before the rebuild, so DEP was decided. The decision is lost, and must not be taken
     * for an invalidation.
     */
    @Test
    public void transactionIsNotInvalidatedIfDecisionIsLost()
    {
        RedundantBefore applied = RedundantBefore.create(FULL_RANGES, syncPoint(1, 150, Txn.Kind.ExclusiveSyncPoint), LOCALLY_APPLIED_ONLY);
        assertUndecidedBecomes(SaveStatus.PreAccepted, applied);
    }

    /**
     * Once all replicas have applied a later sync point the record isn't needed any more, but it doesn't tell what was decided.
     */
    @Test
    public void transactionIsNotTakenForDecidedIfDecisionIsLost()
    {
        RedundantBefore applied = RedundantBefore.create(FULL_RANGES, syncPoint(1, 150, Txn.Kind.ExclusiveSyncPoint), LOCALLY_APPLIED_ONLY);
        TxnId later = syncPoint(1, 300, Txn.Kind.ExclusiveSyncPoint).addFlag(SHARD_BOUND);
        for (SomeStatus durable : new SomeStatus[] { SHARD_APPLIED_ONLY, GC_BEFORE_AND_LOCALLY_DURABLE })
        {
            assertUndecidedBecomes(SaveStatus.Vestigial, RedundantBefore.create(FULL_RANGES, later, durable));
            assertUndecidedBecomes(SaveStatus.Vestigial, RedundantBefore.merge(applied, RedundantBefore.create(FULL_RANGES, later, durable)));
        }
    }

    private static void assertUndecidedBecomes(SaveStatus expect, RedundantBefore bounds)
    {
        for (SomeStatus fault : new SomeStatus[] { LOG_INCOMPLETE_ONLY, LOG_UNAVAILABLE_ONLY })
        {
            InMemoryCommandStore.Synchronized store = createStore();
            install(store, DEP, preAccepted(DEP));
            inStore(store, ExecutionContext.unsequenced(WAITER, "Bound"), safeStore -> {
                safeStore.upsertRedundantBefore(RedundantBefore.merge(bounds, RedundantBefore.create(FULL_RANGES, WAITER, fault)));
            });
            // as loaded from the journal, and then as found in memory
            Cleanup cleanup = Cleanup.shouldCleanup(Cleanup.Input.FULL_UNSAFE, preAccepted(DEP), store.unsafeGetRedundantBefore(), DurableBefore.EMPTY);
            assertEquals(expect, cleanup == Cleanup.NO ? SaveStatus.PreAccepted : cleanup.newStatus, bounds + " " + fault);
            inStore(store, ExecutionContext.unsequenced(DEP, "Load"), safeStore -> safeStore.unsafeTryGetNoLogFault(DEP));
            assertEquals(expect, store.commandIfPresent(DEP).value().saveStatus(), bounds + " " + fault);
        }
    }

    /**
     * The dependency covers a range that was rebuilt, and one that is no longer owned. The latter still has to be waited for.
     */
    @Test
    public void waitingTransactionsAreTriedIfDependencyIsFaulty()
    {
        InMemoryCommandStore.Synchronized store = restarted(RedundantBefore.merge(REBUILT_BOUND, RedundantBefore.create(NO_LONGER_OWNED, Long.MIN_VALUE, 1, WAITER, LOCALLY_WITNESSED_ONLY)));
        assertTrue(store.tryToExecuteListeningTxns(false).isSuccess());
        assertTrue(isWaitingOnDep(store));
    }

    /**
     * As above, but a later sync point has been applied for the range that is no longer owned.
     */
    @Test
    public void dependencyThatIsPartlyRebuiltAndPartlyAppliedIsRemoved()
    {
        InMemoryCommandStore.Synchronized store = restarted(REBUILT_AND_APPLIED);
        assertTrue(store.tryToExecuteListeningTxns(false).isSuccess());
        assertFalse(isWaitingOnDep(store));
    }

    /**
     * The dependency is known, but not what it is routed to, so nothing can be concluded from this either.
     */
    @Test
    public void waitingTransactionsAreTriedIfFaultyDependencyHasNoFullRoute()
    {
        InMemoryCommandStore.Synchronized store = restarted(REBUILT_AND_APPLIED);
        StoreParticipants participants = StoreParticipants.create(null, FULL_RANGES, null, null, FULL_RANGES, FULL_RANGES);
        install(store, DEP, Command.NotDefined.notDefined(DEP, SaveStatus.NotDefined, NotDurable, participants, Ballot.ZERO));
        inStore(store, ExecutionContext.unsequenced(DEP, "Register"), safeStore -> {
            safeStore.registerListener(safeStore.unsafeTryGetNoCleanup(DEP), SaveStatus.Applied, WAITER);
        });
        assertTrue(store.tryToExecuteListeningTxns(false).isSuccess());
        assertFalse(isWaitingOnDep(store));
    }

    @Test
    public void waitingTransactionsAreTriedIfDependencyFailsToLoad()
    {
        TxnId invalidated = syncPoint(1, 90, Txn.Kind.ExclusiveSyncPoint), waiter = syncPoint(1, 250, Txn.Kind.ExclusiveSyncPoint);
        InMemoryCommandStore.Synchronized store = restarted(RedundantBefore.create(FULL_RANGES, DEP, LOCALLY_WITNESSED_ONLY));
        ((Uncached) store).failsToLoad = DEP;
        install(store, invalidated, Command.Truncated.invalidated(invalidated, StoreParticipants.all(ROUTE, SaveStatus.Invalidated)));
        install(store, waiter, stableWaitingOn(waiter, invalidated));
        listenTo(store, waiter);

        assertTrue(store.tryToExecuteListeningTxns(false).isSuccess());
        assertTrue(isWaitingOnDep(store));
        assertFalse(isWaitingOn(store, waiter, invalidated));
    }

    private static InMemoryCommandStore.Synchronized restarted(RedundantBefore redundantBefore)
    {
        InMemoryCommandStore.Synchronized store = createStore(Uncached::new);
        install(store, DEP, preAccepted(DEP));
        install(store, WAITER, stableWaitingOn(WAITER, DEP));
        store.execute(() -> ((CommandStore) store).unsafeSetRedundantBefore(redundantBefore));
        listenTo(store, WAITER);
        return store;
    }

    private static void listenTo(InMemoryCommandStore.Synchronized store, TxnId txnId)
    {
        inStore(store, ExecutionContext.unsequenced(txnId, "Register"), safeStore -> {
            safeStore.registerListener(safeStore.unsafeTryGetNoCleanup(txnId), SaveStatus.Applied, syncPoint(1, 300, Txn.Kind.ExclusiveSyncPoint));
        });
    }

    // -------- plumbing --------

    /** Loads each dependency on its own, as a store does that has just been started */
    private static class Uncached extends InMemoryCommandStore.Synchronized
    {
        TxnId failsToLoad;

        Uncached(int id, NodeCommandStoreService node, Agent agent, DataStore store, ProgressLog.Factory progressLogFactory,
                 LocalListeners.Factory listenersFactory, CommandStores.RangesForEpoch rangesForEpoch, Journal journal)
        {
            super(id, node, agent, store, progressLogFactory, listenersFactory, rangesForEpoch, journal);
        }

        @Override
        protected InMemorySafeStore createSafeStore(ExecutionContext context, CommandsForRangeLoad load, Map<TxnId, InMemorySafeCommand> commands,
                                                    Map<RoutableKey, InMemorySafeCommandsForKey> commandsForKey)
        {
            return new InMemorySafeStore(this, context, load, commands, commandsForKey)
            {
                @Override
                protected InMemorySafeCommand getInternal(TxnId txnId)
                {
                    InMemorySafeCommand command = super.getInternal(txnId);
                    if (command != null && txnId.equals(failsToLoad))
                        throw new IllegalStateException("Failed to load " + txnId);
                    return command;
                }

                @Override
                protected InMemorySafeCommand ifLoadedInternal(TxnId txnId)
                {
                    return null;
                }
            };
        }
    }

    private static boolean isWaitingOnDep(InMemoryCommandStore.Synchronized store)
    {
        return isWaitingOn(store, WAITER, DEP);
    }

    private static boolean isWaitingOn(InMemoryCommandStore.Synchronized store, TxnId waiter, TxnId dep)
    {
        Command command = store.commandIfPresent(waiter).value();
        if (command.hasBeen(accord.primitives.Status.Applied))
            return false;
        return command.asCommitted().waitingOn().isWaitingOn(dep);
    }

    private static void install(InMemoryCommandStore.Synchronized store, TxnId txnId, Command command)
    {
        store.execute(() -> store.command(txnId).value(command));
    }

    private static void inStore(InMemoryCommandStore.Synchronized store, ExecutionContext context, Consumer<SafeCommandStore> consumer)
    {
        store.execute(() -> {
            SafeCommandStore safeStore = store.beginOperation(context, null);
            try { consumer.accept(safeStore); }
            finally { store.completeOperation(safeStore); }
        });
    }

    /** an undecided record: witnessed, so it is reported as a dependency, but its agreement was abandoned */
    private static Command preAccepted(TxnId txnId)
    {
        return new CommandBuilder(txnId)
               .durability(NotDurable)
               .participants(StoreParticipants.all(ROUTE, SaveStatus.PreAccepted))
               .promised(Ballot.ZERO)
               .acceptedOrCommitted(Ballot.ZERO)
               .partialTxn(writeTxn(FULL_RANGES).slice(FULL_RANGES, true))
               .executeAt(txnId)
               .build(SaveStatus.PreAccepted);
    }

    /** a stable sync point whose WaitingOn still holds {@code dep}, as a bound sync point's does */
    private static Command stableWaitingOn(TxnId txnId, TxnId dep)
    {
        return new CommandBuilder(txnId)
               .durability(NotDurable)
               .participants(StoreParticipants.all(ROUTE, SaveStatus.Stable))
               .promised(Ballot.ZERO)
               .acceptedOrCommitted(Ballot.ZERO)
               .partialTxn(writeTxn(FULL_RANGES).slice(FULL_RANGES, true))
               .partialDeps(Deps.builder(true).add(FULL_RANGE, dep).build().intersecting(ROUTE))
               .executeAt(txnId)
               .waitingOn(waitingOnCommand(dep))
               .build(SaveStatus.Stable);
    }

    private static Command.WaitingOn waitingOnCommand(TxnId dep)
    {
        RangeDeps.BuilderByRange builder = RangeDeps.builderByRange();
        builder.add(FULL_RANGE, dep);
        RangeDeps directRangeDeps = builder.build();
        LargeBitSet bits = new LargeBitSet(directRangeDeps.txnIdCount());
        bits.setRange(0, directRangeDeps.txnIdCount());
        return new Command.WaitingOn(accord.primitives.RoutingKeys.EMPTY, directRangeDeps,
                                     new ImmutableBitSet(bits), new ImmutableBitSet(directRangeDeps.txnIdCount()));
    }

    private static InMemoryCommandStore.Synchronized createStore()
    {
        return createStore(InMemoryCommandStore.Synchronized::new);
    }

    private static InMemoryCommandStore.Synchronized createStore(CommandStore.Factory factory)
    {
        MockCluster.Clock clock = new MockCluster.Clock(100);
        Agent agent = new TestAgent(clock);
        RandomSource random = new DefaultRandom();
        MockStore data = new MockStore();
        Node node = new Node(ID1, null, new MockTopologyService(ignore -> null, TOPOLOGY),
                             clock, new AtomicUniqueTime(clock),
                             () -> data,
                             new ShardDistributor.EvenSplit(1, ignore -> new IntKey.Splitter()),
                             agent, random.fork(), Scheduler.NEVER_RUN_SCHEDULED,
                             SizeOfIntersectionSorter.SUPPLIER, DefaultRemoteListeners::new,
                             time -> new DefaultTimeouts(time, Runnable::run),
                             ignore -> ignore2 -> new NoOpProgressLog(),
                             DefaultLocalListeners.Factory::new,
                             (node0, agent0, store, random0, journal, distributor, progressLogs, listeners) ->
                                 new CommandStores(node0, agent0, store, random0, journal, distributor, progressLogs, listeners, factory) {},
                             new CoordinationAdapter.DefaultFactory(),
                             DurableBefore.NOOP_PERSISTER,
                             new InMemoryJournal(ID1, random.fork()));
        AsyncChainUtils.awaitUninterruptibly(node.unsafeStart().chain());
        return (InMemoryCommandStore.Synchronized) node.unsafeByIndex(0);
    }
}
