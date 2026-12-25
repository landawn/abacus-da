/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.Throwables;

class AsyncCassandraExecutorBaseTest {

    // ---- list ----

    @SuppressWarnings("unchecked")
    @Test
    void listDeliversMutableListWhenToListHookReturnsImmutableEmptyOne() throws Exception {
        final CassandraExecutorBase<String, Iterable<String>, Object, Object, Object> sync = mock(CassandraExecutorBase.class);
        final Iterable<String> noRows = mock(Iterable.class);
        final Iterable<String> someRows = mock(Iterable.class);
        final List<Object> nonEmpty = new ArrayList<>(List.of("a"));
        when(sync.toList(Object.class, noRows)).thenReturn(Collections.emptyList());
        when(sync.toList(Object.class, someRows)).thenReturn(nonEmpty);

        final List<Object> empty = new QueryAsync(sync, noRows).list(Object.class, "SELECT * FROM t").get();

        assertAll(() -> assertDoesNotThrow(() -> empty.add("x")), () -> assertEquals(List.of("x"), empty),
                () -> assertSame(nonEmpty, new QueryAsync(sync, someRows).list(Object.class, "SELECT * FROM t").get()));
    }

    // ---- stream ----

    @SuppressWarnings("unchecked")
    @Test
    void statementStreamsAreMappedLazilyAndReuseOneCursorAcrossFutureReads() throws Exception {
        final CassandraExecutorBase<String, Iterable<String>, Object, Object, Object> sync = mock(CassandraExecutorBase.class);
        final Iterable<String> rows = mock(Iterable.class);
        when(rows.iterator()).thenReturn(List.of("7", "8").iterator());
        final AtomicInteger conversions = new AtomicInteger();
        when(sync.createRowMapper(Long.class)).thenReturn(value -> {
            conversions.incrementAndGet();
            return Long.valueOf(value);
        });
        final Object statement = new Object();
        final StatementAsync async = new StatementAsync(sync, rows, statement);
        assertSame(sync, async.sync());
        final var future = async.stream(Long.class, statement);
        try (var stream = future.get()) {
            assertSame(stream, future.get());
            assertEquals(0, conversions.get());
            assertEquals(List.of(7L, 8L), stream.toList());
            assertEquals(2, conversions.get());
        }
        verify(rows).iterator();
        verify(sync).createRowMapper(Long.class);
    }

    @SuppressWarnings("unchecked")
    @Test
    void cursorCreationFailuresAreReplayedWithoutConsumingTheResultAgain() {
        final CassandraExecutorBase<String, Iterable<String>, Object, Object, Object> sync = mock(CassandraExecutorBase.class);
        final Iterable<String> rows = mock(Iterable.class);
        final IllegalStateException failure = new IllegalStateException("cursor unavailable");
        when(rows.iterator()).thenThrow(failure);
        final Object statement = new Object();
        final StatementAsync async = new StatementAsync(sync, rows, statement);
        final var future = async.stream(Long.class, statement);
        assertSame(failure, assertThrows(ExecutionException.class, future::get).getCause());
        assertSame(failure, assertThrows(ExecutionException.class, future::get).getCause());
        verify(rows).iterator();
    }

    @SuppressWarnings("unchecked")
    @Test
    void repeatedGetOfStreamFutureReturnsSameSingleUseStream() throws Exception {
        final CassandraExecutorBase<String, Iterable<String>, Object, Object, Object> sync = mock(CassandraExecutorBase.class);
        final Iterable<String> rows = mock(Iterable.class);
        when(rows.iterator()).thenReturn(List.of("7", "8").iterator());
        when(sync.createRowMapper(Long.class)).thenReturn(Long::valueOf);
        final Object statement = new Object();
        final var future = new StatementAsync(sync, rows, statement).stream(Long.class, statement);

        final var first = future.get();
        assertEquals(List.of(7L, 8L), first.toList());

        final var second = future.get();
        assertAll(() -> assertSame(first, second), () -> assertThrows(IllegalStateException.class, second::toList), () -> verify(rows).iterator());
    }

    // ---- findFirst ----

    @Test
    void findFirstUsesReadRowWithoutCallingCreateRowMapper() throws Exception {
        final CassandraExecutor sync = mock(CassandraExecutor.class);
        final CqlSession session = mock(CqlSession.class);
        final AsyncResultSet ars = mock(AsyncResultSet.class);
        final Row row = mock(Row.class);
        final BoundStatement bound = mock(BoundStatement.class);

        when(sync.session()).thenReturn(session);
        when(sync.prepareStatement("SELECT name FROM t WHERE id = ?", 1)).thenReturn(bound);
        when(session.executeAsync(bound)).thenReturn(CompletableFuture.completedFuture(ars));
        when(ars.currentPage()).thenReturn(List.of(row));
        when(ars.hasMorePages()).thenReturn(false);
        when(sync.readRow(String.class, row)).thenReturn("Ada");

        final AsyncCassandraExecutor async = new AsyncCassandraExecutor(sync);
        assertEquals("Ada", async.findFirst(String.class, "SELECT name FROM t WHERE id = ?", 1).get().orElseThrow());
        verify(sync).readRow(String.class, row);
        verify(sync, never()).createRowMapper(String.class);
    }

    // ---- memoize ----

    @Test
    void memoizedFunctionWaitingThreadIsInterruptible() throws Exception {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final Throwables.Function<String, String, Exception> memoized = AsyncCassandraExecutorBase.memoize(input -> {
            entered.countDown();
            try {
                release.await(10, TimeUnit.SECONDS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return input;
        });

        final Thread owner = new Thread(() -> {
            try {
                memoized.apply("x");
            } catch (final Exception ignored) {
                // ignored in test background owner
            }
        });
        owner.start();
        assertTrue(entered.await(5, TimeUnit.SECONDS));

        final AtomicReference<Throwable> waiterFailure = new AtomicReference<>();
        final Thread waiter = new Thread(() -> {
            try {
                memoized.apply("x");
            } catch (final Throwable t) {
                waiterFailure.set(t);
            }
        });
        waiter.start();
        // Wait for waiter to block in waitFor.get(), then interrupt it.
        Thread.sleep(50);
        waiter.interrupt();
        waiter.join(5_000);
        release.countDown();
        owner.join(5_000);

        assertFalse(waiter.isAlive());
        assertInstanceOf(InterruptedException.class, waiterFailure.get());
    }

    @Test
    void memoizedFunctionSneakyThrowsDirectThrowableAndSharesCompletionAcrossWaiters() throws Exception {
        final Throwable customThrowable = new Throwable("direct-throwable");
        final Throwables.Function<String, String, Exception> throwingMemo = AsyncCassandraExecutorBase.memoize(input -> {
            throw sneaky(customThrowable);
        });
        final Throwable thrown = assertThrows(Throwable.class, () -> throwingMemo.apply("a"));
        assertSame(customThrowable, thrown);
        // Replay on second invocation hits the cached failure branch directly.
        assertSame(customThrowable, assertThrows(Throwable.class, () -> throwingMemo.apply("a")));

        final CountDownLatch ownerEntered = new CountDownLatch(1);
        final CountDownLatch releaseOwner = new CountDownLatch(1);
        final AtomicInteger calls = new AtomicInteger();
        final Throwables.Function<String, String, Exception> sharedMemo = AsyncCassandraExecutorBase.memoize(input -> {
            calls.incrementAndGet();
            ownerEntered.countDown();
            releaseOwner.await(10, TimeUnit.SECONDS);
            return "done-" + input;
        });

        final AtomicReference<String> ownerResult = new AtomicReference<>();
        final AtomicReference<String> waiter1Result = new AtomicReference<>();
        final AtomicReference<String> waiter2Result = new AtomicReference<>();

        final Thread owner = new Thread(() -> {
            try {
                ownerResult.set(sharedMemo.apply("v"));
            } catch (final Exception ignored) {
                // ignored
            }
        });
        owner.start();
        assertTrue(ownerEntered.await(5, TimeUnit.SECONDS));

        final Thread waiter1 = new Thread(() -> {
            try {
                waiter1Result.set(sharedMemo.apply("v"));
            } catch (final Exception ignored) {
                // ignored
            }
        });
        final Thread waiter2 = new Thread(() -> {
            try {
                waiter2Result.set(sharedMemo.apply("v"));
            } catch (final Exception ignored) {
                // ignored
            }
        });
        waiter1.start();
        waiter2.start();
        // Give both waiters a moment to queue on the shared completion future.
        Thread.sleep(50);
        releaseOwner.countDown();

        owner.join(5_000);
        waiter1.join(5_000);
        waiter2.join(5_000);

        assertAll(() -> assertEquals(1, calls.get()), () -> assertEquals("done-v", ownerResult.get()), () -> assertEquals("done-v", waiter1Result.get()),
                () -> assertEquals("done-v", waiter2Result.get()));
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> RuntimeException sneaky(final Throwable t) throws E {
        throw (E) t;
    }

    // ---- Helpers & fixtures ----

    private static final class QueryAsync extends AsyncCassandraExecutorBase<String, Iterable<String>, Object, Object, Object> {
        private final Iterable<String> rows;

        private QueryAsync(final CassandraExecutorBase<String, Iterable<String>, Object, Object, Object> sync, final Iterable<String> rows) {
            super(sync);
            this.rows = rows;
        }

        @Override
        public ContinuableFuture<Iterable<String>> execute(final String query, final Object... parameters) {
            return ContinuableFuture.completed(rows);
        }

        @Override
        public ContinuableFuture<Iterable<String>> execute(final Object statement) {
            throw new UnsupportedOperationException("Only positional-parameter queries are configured by this fixture");
        }

        @Override
        public ContinuableFuture<Iterable<String>> execute(final String query) {
            throw new UnsupportedOperationException("Only positional-parameter queries are configured by this fixture");
        }

        @Override
        public ContinuableFuture<Iterable<String>> execute(final String query, final Map<String, Object> parameters) {
            throw new UnsupportedOperationException("Only positional-parameter queries are configured by this fixture");
        }
    }

    private static final class StatementAsync extends AsyncCassandraExecutorBase<String, Iterable<String>, Object, Object, Object> {
        private final Iterable<String> rows;
        private final Object statement;

        private StatementAsync(final CassandraExecutorBase<String, Iterable<String>, Object, Object, Object> sync, final Iterable<String> rows,
                final Object statement) {
            super(sync);
            this.rows = rows;
            this.statement = statement;
        }

        @Override
        public ContinuableFuture<Iterable<String>> execute(final Object statement) {
            assertSame(this.statement, statement);
            return ContinuableFuture.completed(rows);
        }

        @Override
        public ContinuableFuture<Iterable<String>> execute(final String query) {
            throw new UnsupportedOperationException("Only statement execution is configured by this fixture");
        }

        @Override
        public ContinuableFuture<Iterable<String>> execute(final String query, final Object... parameters) {
            throw new UnsupportedOperationException("Only statement execution is configured by this fixture");
        }

        @Override
        public ContinuableFuture<Iterable<String>> execute(final String query, final Map<String, Object> parameters) {
            throw new UnsupportedOperationException("Only statement execution is configured by this fixture");
        }
    }
}
