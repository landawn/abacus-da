package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;

import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;

/**
 * Pins the {@link AsyncMongoCollectionExecutor} twins of the synchronous executor's typed {@code groupBy} /
 * {@code groupByAndCount} overloads and of {@code stream()} / {@code stream(Class)}: each delegates to the same-named sync
 * overload with the same arguments, rejects the same null arguments before any task is submitted, and leaves the
 * delegated validation (path syntax, count-column collision) to complete the returned future exceptionally.
 */
public class AsyncMongoCollectionExecutorFix11Test {

    private static final List<String> FIELDS = Arrays.asList("year", "month");

    private final MongoCollectionExecutor sync = mock(MongoCollectionExecutor.class);

    private final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(sync, new AsyncExecutor(Runnable::run));

    @Test
    public void testTypedGroupByDelegatesArgumentsAndResult() throws Exception {
        final Stream<String> expected = Stream.of("a", "b");
        when(sync.groupBy("status", String.class)).thenReturn(expected);

        assertSame(expected, async.groupBy("status", String.class).get());

        verify(sync).groupBy("status", String.class);
        verifyNoMoreInteractions(sync);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testTypedGroupByFieldsDelegatesArgumentsAndResult() throws Exception {
        final Stream<Map> expected = Stream.of(List.<Map> of(Map.of("year", 2024)));
        when(sync.groupBy(FIELDS, Map.class)).thenReturn(expected);

        assertSame(expected, async.groupBy(FIELDS, Map.class).get());

        verify(sync).groupBy(FIELDS, Map.class);
        verifyNoMoreInteractions(sync);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testTypedGroupByAndCountDelegatesArgumentsAndResult() throws Exception {
        final Stream<Map> expected = Stream.of(List.<Map> of(Map.of("status", "a", "count", 2)));
        when(sync.groupByAndCount("status", Map.class)).thenReturn(expected);

        assertSame(expected, async.groupByAndCount("status", Map.class).get());

        verify(sync).groupByAndCount("status", Map.class);
        verifyNoMoreInteractions(sync);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testTypedGroupByAndCountFieldsDelegatesArgumentsAndResult() throws Exception {
        final Stream<Map> expected = Stream.of(List.<Map> of(Map.of("year", 2024, "month", 1, "count", 3)));
        when(sync.groupByAndCount(FIELDS, Map.class)).thenReturn(expected);

        assertSame(expected, async.groupByAndCount(FIELDS, Map.class).get());

        verify(sync).groupByAndCount(FIELDS, Map.class);
        verifyNoMoreInteractions(sync);
    }

    @Test
    public void testStreamAllDelegatesAndReturnsResult() throws Exception {
        final Stream<Document> expected = Stream.of(List.of(new Document("a", 1)));
        when(sync.stream()).thenReturn(expected);

        assertSame(expected, async.stream().get());

        verify(sync).stream();
        verifyNoMoreInteractions(sync);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testTypedStreamAllDelegatesArgumentsAndResult() throws Exception {
        final Stream<Map> expected = Stream.of(List.<Map> of(Map.of("a", 1)));
        when(sync.stream(Map.class)).thenReturn(expected);

        assertSame(expected, async.stream(Map.class).get());

        verify(sync).stream(Map.class);
        verifyNoMoreInteractions(sync);
    }

    /**
     * A null or empty field name, a null field-name collection and a null row type are rejected on the calling thread,
     * before any task reaches the executor, as by the Document-returning siblings.
     */
    @Test
    public void testNullArgumentsAreRejectedBeforeSubmission() {
        final AtomicReference<Runnable> submitted = new AtomicReference<>();
        final AsyncMongoCollectionExecutor capturing = new AsyncMongoCollectionExecutor(sync, new AsyncExecutor(submitted::set));

        final Executable[] calls = { () -> capturing.groupBy((String) null, String.class), () -> capturing.groupBy("", String.class),
                () -> capturing.groupBy("status", null), () -> capturing.groupBy((Collection<String>) null, String.class),
                () -> capturing.groupBy(List.of(), String.class), () -> capturing.groupBy(FIELDS, null),
                () -> capturing.groupByAndCount((String) null, Map.class), () -> capturing.groupByAndCount("", Map.class),
                () -> capturing.groupByAndCount("status", null), () -> capturing.groupByAndCount((Collection<String>) null, Map.class),
                () -> capturing.groupByAndCount(List.of(), Map.class), () -> capturing.groupByAndCount(FIELDS, null),
                () -> capturing.stream((Class<Map>) null) };

        assertAll(Arrays.stream(calls).map(call -> () -> assertThrows(IllegalArgumentException.class, call)));
        assertNull(submitted.get());
        verifyNoInteractions(sync);
    }

    /** {@code stream()} has no argument to check: the task is submitted and runs the sync no-argument overload. */
    @Test
    public void testStreamAllSubmitsTask() throws Exception {
        final AtomicReference<Runnable> submitted = new AtomicReference<>();
        final AsyncMongoCollectionExecutor capturing = new AsyncMongoCollectionExecutor(sync, new AsyncExecutor(submitted::set));
        final Stream<Document> expected = Stream.of(List.of(new Document("a", 1)));
        when(sync.stream()).thenReturn(expected);

        final var future = capturing.stream();
        submitted.get().run();

        assertSame(expected, future.get());
        verify(sync).stream();
    }

    /** End to end over a real sync executor and a mocked collection: the typed rows come back converted. */
    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testTypedGroupingAndStreamConvertRowsThroughRealExecutor() throws Exception {
        final MongoCollection<Document> coll = mock(MongoCollection.class);
        final AggregateIterable<Document> keys = mock(AggregateIterable.class);
        final AggregateIterable<Document> counts = mock(AggregateIterable.class);
        final FindIterable<Document> all = mock(FindIterable.class);
        MongoIterableStubs.stubRows(keys, List.of(new Document("_id", "a"), new Document("_id", "b")));
        MongoIterableStubs.stubRows(counts, List.of(new Document("status", "a").append("count", 2)));
        MongoIterableStubs.stubRows(all, List.of(new Document("_id", 1).append("name", "x")));
        when(coll.find()).thenReturn(all);

        final AsyncMongoCollectionExecutor real = new AsyncMongoCollectionExecutor(new MongoCollectionExecutor(coll, new AsyncExecutor(Runnable::run)),
                new AsyncExecutor(Runnable::run));

        when(coll.aggregate(anyList(), eq(Document.class))).thenReturn(keys);
        final List<String> statuses = real.groupBy("status", String.class).get().toList();
        final List<String> singleFieldStatuses = real.groupBy(List.of("status"), String.class).get().toList();

        when(coll.aggregate(anyList(), eq(Document.class))).thenReturn(counts);
        final List<Map> statusCounts = real.groupByAndCount("status", Map.class).get().toList();
        final List<Map> fieldsCounts = real.groupByAndCount(List.of("status"), Map.class).get().toList();

        final List<Document> docs = real.stream().get().toList();
        final List<Map> maps = real.stream(Map.class).get().toList();

        assertAll(() -> assertEquals(List.of("a", "b"), statuses), () -> assertEquals(List.of("a", "b"), singleFieldStatuses),
                () -> assertEquals(List.of(Map.of("status", "a", "count", 2)), statusCounts),
                () -> assertEquals(List.of(Map.of("status", "a", "count", 2)), fieldsCounts),
                () -> assertEquals(List.of(new Document("_id", 1).append("name", "x")), docs),
                () -> assertEquals(List.of(Map.of("_id", 1, "name", "x")), maps));
    }

    /**
     * Path syntax and the count-column collision are checked by the delegated sync operation, so they complete the
     * returned future exceptionally instead of throwing on the calling thread.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testDelegatedValidationCompletesFutureExceptionally() {
        final MongoCollection<Document> coll = mock(MongoCollection.class);
        final AsyncMongoCollectionExecutor real = new AsyncMongoCollectionExecutor(new MongoCollectionExecutor(coll, new AsyncExecutor(Runnable::run)),
                new AsyncExecutor(Runnable::run));

        final Executable[] calls = { () -> real.groupBy("a..b", String.class).get(), () -> real.groupBy("$status", Map.class).get(),
                () -> real.groupBy(Arrays.asList("a", "a.b"), Map.class).get(), () -> real.groupByAndCount("count", Map.class).get(),
                () -> real.groupByAndCount("count.x", Map.class).get(), () -> real.groupByAndCount(List.of("year", "count"), Map.class).get() };

        assertAll(Arrays.stream(calls).map(call -> () -> {
            final ExecutionException e = assertThrows(ExecutionException.class, call);
            assertTrue(e.getCause() instanceof IllegalArgumentException, String.valueOf(e.getCause()));
        }));
        verifyNoInteractions(coll);
    }
}
