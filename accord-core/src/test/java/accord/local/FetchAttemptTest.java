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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.DataStore;
import accord.impl.IntKey;
import accord.primitives.Ranges;
import accord.primitives.Timestamp;
import accord.utils.async.AsyncResult;
import accord.utils.async.AsyncResults;

public class FetchAttemptTest
{
    private static final Ranges FIRST = Ranges.of(IntKey.range(0, 100));
    private static final Ranges SECOND = Ranges.of(IntKey.range(100, 200));
    private static final Ranges THIRD = Ranges.of(IntKey.range(200, 300));

    @Test
    public void completesIfInvalidatedRangeIsFetchedLate()
    {
        TestAttempt attempt = new TestAttempt();
        attempt.invalidate(SECOND);
        attempt.fetched(SECOND);
        attempt.fetched(FIRST);
        attempt.accept(null, null);
        Assertions.assertNull(attempt.missing);

        attempt.marking.get(FIRST).setSuccess(null);
        Assertions.assertEquals(Ranges.EMPTY, attempt.missing);
        // the store doesn't own the range any more
        Assertions.assertFalse(attempt.marking.containsKey(SECOND));
    }

    @Test
    public void completesIfFetchedRangeIsInvalidated()
    {
        TestAttempt attempt = new TestAttempt();
        attempt.fetched(FIRST);
        attempt.fetched(SECOND);
        attempt.accept(null, null);
        attempt.invalidate(SECOND);
        attempt.marking.get(SECOND).setSuccess(null);
        Assertions.assertNull(attempt.missing);

        attempt.marking.get(FIRST).setSuccess(null);
        Assertions.assertEquals(Ranges.EMPTY, attempt.missing);
    }

    @Test
    public void completesIfFetchedRangeCannotBeMarked()
    {
        TestAttempt attempt = new TestAttempt();
        attempt.fetched(FIRST);
        attempt.fetched(SECOND);
        attempt.accept(null, null);
        attempt.marking.get(FIRST).setSuccess(null);
        Assertions.assertNull(attempt.missing);

        attempt.marking.get(SECOND).setFailure(new RuntimeException());
        Assertions.assertEquals(Ranges.EMPTY, attempt.missing);
        Assertions.assertEquals(SECOND, attempt.failed);
    }

    @Test
    public void onlyRangesThatCannotBeMarkedFail()
    {
        TestAttempt attempt = new TestAttempt();
        DataStore.StartingRangeFetch starting = attempt.starting(FIRST.with(SECOND));
        attempt.fetched(SECOND);
        starting.started(Timestamp.NONE);
        attempt.marking.get(SECOND).setFailure(new RuntimeException());
        Assertions.assertEquals(SECOND, attempt.failed);
    }

    @Test
    public void completesIfOnlyRangesThatWereNotFetchedAreLeft()
    {
        TestAttempt attempt = new TestAttempt();
        DataStore.StartingRangeFetch starting = attempt.starting(FIRST);
        attempt.fetched(FIRST);
        attempt.accept(null, new RuntimeException());
        Assertions.assertNull(attempt.missing);

        attempt.invalidate(FIRST);
        Assertions.assertEquals(SECOND, attempt.missing);
        starting.cancel();
        Assertions.assertEquals(1, attempt.completed);
    }

    @Test
    public void rangesAreMarkedOnce()
    {
        TestAttempt attempt = new TestAttempt();
        DataStore.StartingRangeFetch starting = attempt.starting(FIRST);
        attempt.fetched(FIRST);
        starting.started(Timestamp.NONE);
        attempt.fetched(FIRST);
        Assertions.assertEquals(List.of(FIRST), attempt.marked);

        // a fetch that starts later has to mark the range again
        starting = attempt.starting(FIRST);
        starting.started(Timestamp.NONE);
        Assertions.assertEquals(List.of(FIRST, FIRST), attempt.marked);
    }

    @Test
    public void rangesCanBeInvalidatedWhileMarkingOrCompleting()
    {
        for (boolean immediately : new boolean[]{ true, false })
        {
            // the command store can be waiting for the monitor of the attempt while we wait for the command store or the bootstrap
            TestAttempt attempt = new TestAttempt()
            {
                @Override
                protected AsyncResult<Void> markSafeToRead(Ranges ranges, Timestamp safeToReadAt)
                {
                    invalidateOnAnotherThread(this);
                    AsyncResult<Void> result = super.markSafeToRead(ranges, safeToReadAt);
                    return immediately ? AsyncResults.success(null) : result;
                }

                @Override
                protected void markUnsafeToRead(Ranges ranges)
                {
                    invalidateOnAnotherThread(this);
                    super.markUnsafeToRead(ranges);
                }

                @Override
                protected void complete(Ranges missing)
                {
                    invalidateOnAnotherThread(this);
                    super.complete(missing);
                }
            };
            attempt.fetched(FIRST.with(SECOND));
            if (!immediately)
                attempt.marking.get(FIRST.with(SECOND)).setSuccess(null);
            attempt.accept(null, null);
            Assertions.assertEquals(Ranges.EMPTY, attempt.missing);
        }
    }

    private static void invalidateOnAnotherThread(FetchAttempt attempt)
    {
        CountDownLatch invalidated = new CountDownLatch(1);
        new Thread(() -> {
            attempt.invalidate(THIRD);
            invalidated.countDown();
        }).start();
        Assertions.assertTrue(Uninterruptibles.awaitUninterruptibly(invalidated, 10, TimeUnit.SECONDS));
    }

    @Test
    public void startsAfterRangeIsInvalidated()
    {
        TestAttempt attempt = new TestAttempt();
        attempt.unsafeToRead = Ranges.EMPTY;
        attempt.invalidate(SECOND);
        attempt.starting(FIRST.with(SECOND)).started(Timestamp.NONE);
        Assertions.assertEquals(FIRST, attempt.unsafeToRead);
    }

    private static class TestAttempt extends FetchAttempt
    {
        final Map<Ranges, AsyncResults.SettableResult<Void>> marking = new HashMap<>();
        final List<Ranges> marked = new ArrayList<>();
        int completed;
        Ranges unsafeToRead = Ranges.EMPTY, failed = Ranges.EMPTY, missing;

        TestAttempt()
        {
            super(FIRST.with(SECOND), 0);
            starting(FIRST).started(Timestamp.NONE);
            starting(SECOND).started(Timestamp.NONE);
        }

        @Override
        protected AsyncResult<Void> markSafeToRead(Ranges ranges, Timestamp safeToReadAt)
        {
            AsyncResults.SettableResult<Void> result = new AsyncResults.SettableResult<>();
            marking.put(ranges, result);
            marked.add(ranges);
            return result;
        }

        @Override
        protected void markUnsafeToRead(Ranges ranges)
        {
            unsafeToRead = unsafeToRead.with(ranges);
        }

        @Override
        protected void onNewFailure(Throwable failure, Ranges newlyFailed)
        {
            failed = failed.with(newlyFailed);
        }

        @Override
        protected void complete(Ranges missing)
        {
            this.missing = missing;
            ++completed;
        }
    }
}
