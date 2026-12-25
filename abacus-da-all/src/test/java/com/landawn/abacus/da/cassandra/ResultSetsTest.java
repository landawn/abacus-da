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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.ExecutionInfo;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.internal.core.util.concurrent.BlockingOperation;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.exception.UncheckedInterruptedException;

class ResultSetsTest {

    // ---- rowIterator: hasNext, next, driver-thread guard, interrupts & page fetch failures ----

    @Test
    void nextOnAnEmptyPageThrowsNoSuchElementException() {
        final AsyncResultSet page = mock(AsyncResultSet.class);
        when(page.currentPage()).thenReturn(List.of());
        when(page.hasMorePages()).thenReturn(false);
        when(page.getExecutionInfo()).thenReturn(mock(ExecutionInfo.class));

        final ResultSet result = ResultSets.wrap(page);
        final Iterator<Row> rows = result.iterator();

        assertFalse(rows.hasNext());
        final NoSuchElementException exception = assertThrows(NoSuchElementException.class, rows::next);
        assertNull(exception.getMessage());
        verify(page, never()).fetchNextPage();
    }

    @Test
    void fetchingAnotherPageFailsBeforeBlockingADriverThread() throws InterruptedException {
        final AsyncResultSet first = mock(AsyncResultSet.class);
        final AsyncResultSet second = mock(AsyncResultSet.class);
        when(first.currentPage()).thenReturn(List.of());
        when(first.hasMorePages()).thenReturn(true);
        when(first.fetchNextPage()).thenReturn(CompletableFuture.completedFuture(second));
        when(second.currentPage()).thenReturn(List.of());

        final ResultSet result = ResultSets.wrap(first);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread driverThread = new BlockingOperation.SafeThreadFactory().newThread(() -> {
            try {
                result.iterator().hasNext();
            } catch (final Throwable e) {
                failure.set(e);
            }
        });

        driverThread.start();
        driverThread.join(10_000);

        assertFalse(driverThread.isAlive());
        assertInstanceOf(IllegalStateException.class, failure.get());
        verify(first, never()).fetchNextPage();
    }

    @Test
    void interruptedWaitThrowsUncheckedInterruptedExceptionAndKeepsTheFlag() {
        final ResultSet resultSet = failingSecondPage(new CompletableFuture<>());
        Thread.currentThread().interrupt();

        try {
            assertThrows(UncheckedInterruptedException.class, () -> resultSet.iterator().hasNext());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void resumingAfterAnInterruptUsesThePageAlreadyRequested() {
        final AsyncResultSet first = mock(AsyncResultSet.class);
        final AsyncResultSet second = mock(AsyncResultSet.class);
        final ExecutionInfo firstInfo = mock(ExecutionInfo.class);
        final ExecutionInfo secondInfo = mock(ExecutionInfo.class);
        final Row row = mock(Row.class);
        final CompletableFuture<AsyncResultSet> pending = new CompletableFuture<>();
        when(first.currentPage()).thenReturn(List.of());
        when(first.getExecutionInfo()).thenReturn(firstInfo);
        when(first.hasMorePages()).thenReturn(true);
        when(first.fetchNextPage()).thenReturn(pending);
        when(second.currentPage()).thenReturn(List.of(row));
        when(second.getExecutionInfo()).thenReturn(secondInfo);

        final ResultSet result = ResultSets.wrap(first);
        Thread.currentThread().interrupt();

        try {
            assertThrows(UncheckedInterruptedException.class, result::one);
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }

        assertSame(firstInfo, result.getExecutionInfo());
        final List<ExecutionInfo> beforeResume = result.getExecutionInfos();
        pending.complete(second);
        assertEquals(List.of(row), result.all());
        assertSame(secondInfo, result.getExecutionInfo());
        assertEquals(List.of(firstInfo, secondInfo), result.getExecutionInfos());
        assertEquals(List.of(firstInfo), beforeResume);
        verify(first).fetchNextPage();
    }

    @Test
    void laterPageErrorIsRethrownAsIsAndCheckedCauseIsWrapped() {
        final AssertionError error = new AssertionError("page failed");
        final OutOfMemoryError oom = new OutOfMemoryError("page failed");
        final IllegalStateException runtime = new IllegalStateException("page failed");
        final IOException checked = new IOException("page failed");

        assertAll(() -> assertSame(error, assertThrows(AssertionError.class, () -> ResultSets.wrap(pageThenFailure(error)).all())), () -> {
            final Iterator<Row> iter = ResultSets.wrap(pageThenFailure(oom)).iterator();
            iter.next(); // the first page's row is still delivered
            assertSame(oom, assertThrows(OutOfMemoryError.class, iter::hasNext));
        }, () -> assertSame(runtime, assertThrows(IllegalStateException.class, () -> ResultSets.wrap(pageThenFailure(runtime)).all())),
                () -> assertSame(checked, assertThrows(UncheckedIOException.class, () -> ResultSets.wrap(pageThenFailure(checked)).all()).getCause()));
    }

    @Test
    void nextPageFailureCausesAreUnwrappedOnEmptyFirstPage() {
        final DriverTimeoutException timeout = new DriverTimeoutException("slow");
        final IOException checked = new IOException("checked");
        final CompletableFuture<AsyncResultSet> cancelled = new CompletableFuture<>();
        cancelled.cancel(false);

        assertAll(
                () -> assertSame(timeout,
                        assertThrows(DriverTimeoutException.class, () -> failingSecondPage(CompletableFuture.failedFuture(timeout)).iterator().hasNext())),
                () -> assertSame(checked,
                        assertThrows(RuntimeException.class, () -> failingSecondPage(CompletableFuture.failedFuture(checked)).all()).getCause()),
                () -> assertThrows(CancellationException.class, () -> failingSecondPage(cancelled).one()));
    }

    @Test
    void clampsNegativeRemainingAndRejectsNullNextPage() {
        final AsyncResultSet firstPage = mock(AsyncResultSet.class);
        when(firstPage.remaining()).thenReturn(-5);
        when(firstPage.currentPage()).thenReturn(List.of());
        when(firstPage.hasMorePages()).thenReturn(true);
        when(firstPage.fetchNextPage()).thenReturn(CompletableFuture.completedFuture(null));

        final ResultSet wrapped = ResultSets.wrap(firstPage);
        assertEquals(0, wrapped.getAvailableWithoutFetching());
        final IllegalStateException ex = assertThrows(IllegalStateException.class, () -> wrapped.iterator().hasNext());
        assertTrue(ex.getMessage().contains("null"));
    }

    // ---- wasApplied, all ----

    @Test
    void appliedStatusTracksTheCurrentPageWithoutFetchingAhead() {
        final AsyncResultSet first = mock(AsyncResultSet.class);
        final AsyncResultSet second = mock(AsyncResultSet.class);
        final Row row = mock(Row.class);
        when(first.currentPage()).thenReturn(List.of());
        when(first.wasApplied()).thenReturn(true);
        when(first.hasMorePages()).thenReturn(true);
        when(first.fetchNextPage()).thenReturn(CompletableFuture.completedFuture(second));
        when(second.currentPage()).thenReturn(List.of(row));
        when(second.wasApplied()).thenReturn(false);

        final ResultSet result = ResultSets.wrap(first);
        assertTrue(result.wasApplied());
        verify(first, never()).fetchNextPage();
        assertSame(row, result.iterator().next());
        assertFalse(result.wasApplied());
        assertFalse(result.iterator().hasNext());
        verify(first).fetchNextPage();
    }

    @Test
    void allDrainsEveryPageIntoMutableListAndToleratesNegativeRemainingCount() {
        final AsyncResultSet first = mock(AsyncResultSet.class);
        final AsyncResultSet second = mock(AsyncResultSet.class);
        final AsyncResultSet empty = mock(AsyncResultSet.class);
        final Row r1 = mock(Row.class);
        final Row r2 = mock(Row.class);
        final Row r3 = mock(Row.class);
        when(first.currentPage()).thenReturn(List.of(r1));
        when(first.remaining()).thenReturn(-1);
        when(first.hasMorePages()).thenReturn(true);
        when(first.fetchNextPage()).thenReturn(CompletableFuture.completedFuture(second));
        when(second.currentPage()).thenReturn(List.of(r2, r3));
        when(empty.currentPage()).thenReturn(List.of());

        final List<Row> rows = ResultSets.wrap(first).all();
        final List<Row> none = ResultSets.wrap(empty).all();

        assertAll(() -> assertEquals(List.of(r1, r2, r3), rows), () -> assertTrue(rows.add(r1)), () -> assertTrue(none.isEmpty()),
                () -> assertTrue(none.add(r1)));
    }

    // ---- Helpers ----

    private static AsyncResultSet pageThenFailure(final Throwable failure) {
        final AsyncResultSet first = mock(AsyncResultSet.class);
        when(first.currentPage()).thenReturn(List.of(mock(Row.class)));
        when(first.hasMorePages()).thenReturn(true);
        final CompletableFuture<AsyncResultSet> failed = new CompletableFuture<>();
        failed.completeExceptionally(failure);
        when(first.fetchNextPage()).thenReturn(failed);
        return first;
    }

    private static ResultSet failingSecondPage(final CompletableFuture<AsyncResultSet> next) {
        final AsyncResultSet first = mock(AsyncResultSet.class);
        when(first.currentPage()).thenReturn(List.of());
        when(first.hasMorePages()).thenReturn(true);
        when(first.fetchNextPage()).thenReturn(next);
        return ResultSets.wrap(first);
    }
}
