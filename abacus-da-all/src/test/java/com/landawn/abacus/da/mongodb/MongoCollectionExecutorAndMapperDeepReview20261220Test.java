/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.TimeZone;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.annotation.Beta;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u.Optional;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.EstimatedDocumentCountOptions;
import com.mongodb.client.model.Filters;

/**
 * Deterministic unit tests for the 2026-12-20 deep-review fixes in {@link MongoCollectionExecutor},
 * {@link MongoCollectionMapper}, and {@link AsyncMongoCollectionExecutor}.
 */
public class MongoCollectionExecutorAndMapperDeepReview20261220Test extends MongoCollectionExecutorTestSupport {

    public static class LongMap extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    public void testReadDatasetSingleColumnFastPathWrapsUnconvertibleValuesAsIllegalArgumentException() {
        final Bson filter = Filters.empty();

        stubFindRows(List.of(new Document("_id", 1).append("payload", "not-binary")));
        final IllegalArgumentException binEx = assertThrows(IllegalArgumentException.class, () -> executor.query(List.of("payload"), filter, Binary.class));
        assertTrue(binEx.getMessage().contains("Binary"), binEx.getMessage());

        stubFindRows(List.of(new Document("_id", 1).append("tz", "Not/A_Real_Zone")));
        final IllegalArgumentException tzEx = assertThrows(IllegalArgumentException.class, () -> executor.query(List.of("tz"), filter, TimeZone.class));
        assertTrue(tzEx.getMessage().contains("Not/A_Real_Zone") || tzEx.getMessage().contains("tz"), tzEx.getMessage());
    }

    @Test
    public void testReadDatasetDottedColumnsConvertsBoundMapSubclassValues() {
        final Bson filter = Filters.empty();
        stubFindRows(List.of(new Document("meta", new Document("count", "42")), new Document("meta", new Document("count", 9))));

        final Dataset ds = executor.query(List.of("meta.count"), filter, LongMap.class);
        assertEquals(List.of("meta.count"), ds.columnNames());
        assertEquals(42L, (Long) ds.get(0, 0));
        assertEquals(9L, (Long) ds.get(1, 0));
    }

    @Test
    public void testZeroCountUsesEmptyResultFilterAndExistsUsesIsolatedLimitOne() {
        final Bson filter = Filters.eq("status", "active");
        stubFindRows(List.of());

        assertTrue(executor.list(filter, 0, 0, Document.class).isEmpty());
        verify(mockCollection).find(same(MongoCollectionSupport.EMPTY_RESULT_FILTER));

        when(mockCollection.countDocuments(eq(filter), any(CountOptions.class))).thenAnswer(inv -> {
            final CountOptions options = inv.getArgument(1);
            assertEquals(1, options.getLimit());
            assertEquals(0, options.getSkip());
            options.skip(1); // A decorator changing one request must not affect the next one.
            return 1L;
        });
        assertTrue(executor.exists(filter));
        assertTrue(executor.exists(filter));
    }

    @Test
    public void testSingleFieldScalarProjectionConvertsMissingAndNullForPrimitiveTypesWhileDatasetKeepsNull() {
        final Bson filter = Filters.empty();
        final List<Document> rows = List.of(new Document("_id", 1).append("age", 5), new Document("_id", 2), new Document("_id", 3).append("age", null));

        stubFindRows(rows);
        assertEquals(List.of(5, 0, 0), executor.list(List.of("age"), filter, int.class));

        stubFindRows(rows);
        assertEquals(List.of(5, 0, 0), executor.stream(List.of("age"), filter, int.class).toList());

        when(mockFindIterable.first()).thenReturn(new Document("_id", 2));
        assertEquals(Optional.of(0), executor.findFirst(List.of("age"), filter, int.class));
        assertFalse(executor.findFirst(List.of("age"), filter, String.class).isPresent());

        stubFindRows(List.of(new Document("_id", 1).append("name", "a"), new Document("_id", 2)));
        assertEquals(Arrays.asList("a", null), executor.list(List.of("name"), filter, String.class));

        // Dataset single-column path preserves null cells for missing fields.
        stubFindRows(List.of(new Document("_id", 1).append("v", "x"), new Document("_id", 2)));
        final Dataset ds = executor.query(List.of("v"), filter, Holder.class);
        assertEquals("x", ((Holder<?>) ds.get(0, 0)).value());
        assertNull(ds.get(1, 0));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSyncMapperNewDelegations() {
        final MongoCollectionExecutor mockExec = mock(MongoCollectionExecutor.class);
        final MongoCollectionMapper<TestEntity> mapper = new MongoCollectionMapper<>(mockExec, TestEntity.class);
        final Stream<TestEntity> expectedStream = Stream.empty();
        final EstimatedDocumentCountOptions options = new EstimatedDocumentCountOptions();
        final ChangeStreamIterable<TestEntity> expectedWatch = mock(ChangeStreamIterable.class);
        final List<Bson> pipeline = List.of(new Document("$match", new Document()));

        when(mockExec.stream(TestEntity.class)).thenReturn(expectedStream);
        when(mockExec.estimatedDocumentCount()).thenReturn(12L);
        when(mockExec.estimatedDocumentCount(options)).thenReturn(34L);
        when(mockExec.watch(TestEntity.class)).thenReturn(expectedWatch);
        when(mockExec.watch(pipeline, TestEntity.class)).thenReturn(expectedWatch);

        assertSame(expectedStream, mapper.stream());
        assertEquals(12L, mapper.estimatedDocumentCount());
        assertEquals(34L, mapper.estimatedDocumentCount(options));
        assertSame(expectedWatch, mapper.watch());
        assertSame(expectedWatch, mapper.watch(pipeline));

        verify(mockExec).stream(TestEntity.class);
        verify(mockExec).estimatedDocumentCount();
        verify(mockExec).estimatedDocumentCount(options);
        verify(mockExec).watch(TestEntity.class);
        verify(mockExec).watch(pipeline, TestEntity.class);
    }

    @Test
    public void testThreeArgQueryForDateExistsOnSyncMapperAndAsyncApis() throws Exception {
        // @Beta has CLASS retention, so verify the 3-arg overload signatures exist consistently across sync, mapper, and async.
        assertNotNull(MongoCollectionExecutor.class.getMethod("queryForDate", String.class, Bson.class, Class.class));
        assertNotNull(MongoCollectionMapper.class.getMethod("queryForDate", String.class, Bson.class, Class.class));
        assertNotNull(AsyncMongoCollectionExecutor.class.getMethod("queryForDate", String.class, Bson.class, Class.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testAsyncPaginatedOverloadsRejectNegativeOffsetAndCountEagerlyBeforeRowTypeAndSubmission() {
        final MongoCollectionExecutor mockSync = mock(MongoCollectionExecutor.class);
        final AsyncExecutor mockAsync = mock(AsyncExecutor.class);
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(mockSync, mockAsync);
        final Bson filter = Filters.empty();
        final Collection<String> props = List.of("name");
        final Bson projection = new Document("name", 1);
        final Bson sort = new Document("name", 1);

        final List<Executable> negativeOffsetCalls = List.of(() -> async.list(filter, -1, 10, null), () -> async.list(props, filter, -1, 10, null),
                () -> async.list(props, filter, sort, -1, 10, null), () -> async.list(projection, filter, sort, -1, 10, null),
                () -> async.query(filter, -1, 10, null), () -> async.query(props, filter, -1, 10, null), () -> async.query(props, filter, sort, -1, 10, null),
                () -> async.query(projection, filter, sort, -1, 10, null), () -> async.stream(filter, -1, 10, null),
                () -> async.stream(props, filter, -1, 10, null), () -> async.stream(props, filter, sort, -1, 10, null),
                () -> async.stream(projection, filter, sort, -1, 10, null));

        for (final Executable call : negativeOffsetCalls) {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, call);
            assertTrue(ex.getMessage().contains("offset"), ex.getMessage());
        }

        final List<Executable> negativeCountCalls = List.of(() -> async.list(filter, 0, -1, null), () -> async.list(props, filter, 0, -1, null),
                () -> async.list(props, filter, sort, 0, -1, null), () -> async.list(projection, filter, sort, 0, -1, null),
                () -> async.query(filter, 0, -1, null), () -> async.query(props, filter, 0, -1, null), () -> async.query(props, filter, sort, 0, -1, null),
                () -> async.query(projection, filter, sort, 0, -1, null), () -> async.stream(filter, 0, -1, null),
                () -> async.stream(props, filter, 0, -1, null), () -> async.stream(props, filter, sort, 0, -1, null),
                () -> async.stream(projection, filter, sort, 0, -1, null));

        for (final Executable call : negativeCountCalls) {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, call);
            assertTrue(ex.getMessage().contains("count"), ex.getMessage());
        }

        verify(mockAsync, never()).execute(any(Callable.class));
        verifyNoInteractions(mockSync);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testAsyncExecuteStreamRejectsNullBackingExecutorBeforeSubmission() {
        final MongoCollectionExecutor mockSync = mock(MongoCollectionExecutor.class);
        final AsyncExecutor mockAsync = mock(AsyncExecutor.class);
        when(mockAsync.getExecutor()).thenReturn(null);
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(mockSync, mockAsync);

        final IllegalStateException ex = assertThrows(IllegalStateException.class, async::stream);
        assertTrue(ex.getMessage().contains("null Executor"), ex.getMessage());
        verify(mockAsync, never()).execute(any(Callable.class));
        verifyNoInteractions(mockSync);
    }

    @Test
    public void testCloseOnCancelFutureAbortUnreturnedClosesCompletedAndLateStreams() throws Exception {
        final Class<?> futureClass = Class.forName(AsyncMongoCollectionExecutor.class.getName() + "$CloseOnCancelFuture");
        final Constructor<?> ctor = futureClass.getDeclaredConstructor();
        ctor.setAccessible(true);
        final Method setDelegate = futureClass.getDeclaredMethod("setDelegate", Future.class);
        setDelegate.setAccessible(true);
        final Method onResult = futureClass.getDeclaredMethod("onResult", Stream.class);
        onResult.setAccessible(true);
        final Method abortUnreturned = futureClass.getDeclaredMethod("abortUnreturned");
        abortUnreturned.setAccessible(true);

        // Case 1: stream already completed inline before abortUnreturned() runs.
        final AtomicInteger completedCloses = new AtomicInteger();
        final Stream<Document> completedStream = Stream.<Document> empty().onClose(completedCloses::incrementAndGet);
        final Object completedFuture = ctor.newInstance();
        setDelegate.invoke(completedFuture, CompletableFuture.completedFuture(completedStream));
        onResult.invoke(completedFuture, completedStream);
        abortUnreturned.invoke(completedFuture);
        assertEquals(1, completedCloses.get());

        // Case 2: task still in-flight when abortUnreturned() runs, then publishes stream late.
        final AtomicInteger lateCloses = new AtomicInteger();
        final Stream<Document> lateStream = Stream.<Document> empty().onClose(lateCloses::incrementAndGet);
        final CompletableFuture<Stream<Document>> inFlightDelegate = new CompletableFuture<>();
        final Object inFlightFuture = ctor.newInstance();
        setDelegate.invoke(inFlightFuture, inFlightDelegate);
        abortUnreturned.invoke(inFlightFuture);
        assertTrue(inFlightDelegate.isCancelled());
        assertEquals(0, lateCloses.get());

        onResult.invoke(inFlightFuture, lateStream);
        assertEquals(1, lateCloses.get());
    }
}
