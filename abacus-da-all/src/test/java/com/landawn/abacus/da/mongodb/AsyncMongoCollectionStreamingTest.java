package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.MongoNamespace;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.model.Filters;

public class AsyncMongoCollectionStreamingTest extends AsyncMongoCollectionExecutorTestSupport {

    private static final List<String> FIELDS = Arrays.asList("year", "month");

    // ---- stream ----

    @Test
    public void testStreamAllDelegatesAndReturnsResult() throws Exception {
        final Stream<Document> expected = Stream.of(List.of(new Document("a", 1)));
        when(mockCollExecutor.stream()).thenReturn(expected);

        assertSame(expected, asyncExecutor.stream().get());

        verify(mockCollExecutor).stream();
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testStreamAllSubmitsTask() throws Exception {
        final AtomicReference<Runnable> submitted = new AtomicReference<>();
        final AsyncMongoCollectionExecutor capturing = new AsyncMongoCollectionExecutor(mockCollExecutor, new AsyncExecutor(submitted::set));
        final Stream<Document> expected = Stream.of(List.of(new Document("a", 1)));
        when(mockCollExecutor.stream()).thenReturn(expected);

        final var future = capturing.stream();
        submitted.get().run();

        assertSame(expected, future.get());
        verify(mockCollExecutor).stream();
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testTypedStreamAllDelegatesArgumentsAndResult() throws Exception {
        final Stream<Map> expected = Stream.of(List.<Map> of(Map.of("a", 1)));
        when(mockCollExecutor.stream(Map.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.stream(Map.class).get());

        verify(mockCollExecutor).stream(Map.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testStreamFilterDelegatesArgumentsAndResult() throws Exception {
        final Document filter = new Document("status", "active");
        final var expected = Stream.of(List.of(new Document("value", 7)));
        when(mockCollExecutor.stream(filter)).thenReturn(expected);

        assertSame(expected, asyncExecutor.stream(filter).get());

        verify(mockCollExecutor).stream(filter);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testStreamFilterRowTypeDelegatesArgumentsAndResult() throws Exception {
        final Document filter = new Document("status", "active");
        final var expected = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(filter, TestEntity.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.stream(filter, TestEntity.class).get());

        verify(mockCollExecutor).stream(filter, TestEntity.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testStreamFilterOffsetCountRowTypeDelegatesArgumentsAndResult() throws Exception {
        final Document filter = new Document("status", "active");
        final var expected = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(filter, 0, 10, TestEntity.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.stream(filter, 0, 10, TestEntity.class).get());

        verify(mockCollExecutor).stream(filter, 0, 10, TestEntity.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testStreamWithSelectFilterRowTypeDelegatesArgumentsAndResult() throws Exception {
        final List<String> select = Arrays.asList("id");
        final Document filter = new Document("k", "v");
        final Stream<TestEntity> expected = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(select, filter, TestEntity.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.stream(select, filter, TestEntity.class).get());

        verify(mockCollExecutor).stream(select, filter, TestEntity.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testStreamWithSelectFilterOffsetCountRowTypeDelegatesArgumentsAndResult() throws Exception {
        final List<String> select = Arrays.asList("id");
        final Document filter = new Document("k", "v");
        final Stream<TestEntity> expected = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(select, filter, 0, 5, TestEntity.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.stream(select, filter, 0, 5, TestEntity.class).get());

        verify(mockCollExecutor).stream(select, filter, 0, 5, TestEntity.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testStreamWithSelectFilterSortRowTypeDelegatesArgumentsAndResult() throws Exception {
        final List<String> select = Arrays.asList("id");
        final Document filter = new Document("k", "v");
        final Document sort = new Document("k", 1);
        final Stream<TestEntity> expected = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(select, filter, sort, TestEntity.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.stream(select, filter, sort, TestEntity.class).get());

        verify(mockCollExecutor).stream(select, filter, sort, TestEntity.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testStreamWithSelectFilterSortOffsetCountRowTypeDelegatesArgumentsAndResult() throws Exception {
        final List<String> select = Arrays.asList("id");
        final Document filter = new Document("k", "v");
        final Document sort = new Document("k", 1);
        final Stream<TestEntity> expected = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(select, filter, sort, 0, 5, TestEntity.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.stream(select, filter, sort, 0, 5, TestEntity.class).get());

        verify(mockCollExecutor).stream(select, filter, sort, 0, 5, TestEntity.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testStreamWithProjFilterSortRowTypeDelegatesArgumentsAndResult() throws Exception {
        final Document proj = new Document("k", 1);
        final Document filter = new Document("k", "v");
        final Document sort = new Document("k", 1);
        final Stream<TestEntity> expected = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(proj, filter, sort, TestEntity.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.stream(proj, filter, sort, TestEntity.class).get());

        verify(mockCollExecutor).stream(proj, filter, sort, TestEntity.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testStreamWithProjFilterSortOffsetCountRowTypeDelegatesArgumentsAndResult() throws Exception {
        final Document proj = new Document("k", 1);
        final Document filter = new Document("k", "v");
        final Document sort = new Document("k", 1);
        final Stream<TestEntity> expected = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(proj, filter, sort, 0, 5, TestEntity.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.stream(proj, filter, sort, 0, 5, TestEntity.class).get());

        verify(mockCollExecutor).stream(proj, filter, sort, 0, 5, TestEntity.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testStreamDoesNotReadSelectPropNamesAfterDelivery() throws Exception {
        final MongoCollection<Document> coll = mock(MongoCollection.class);
        final FindIterable<Document> find = mock(FindIterable.class);
        when(coll.find(any(Bson.class))).thenReturn(find);
        when(find.projection(any())).thenReturn(find);
        when(find.sort(any())).thenReturn(find);
        when(find.skip(anyInt())).thenReturn(find);
        when(find.limit(anyInt())).thenReturn(find);
        MongoIterableStubs.stubRows(find,
                Arrays.asList(new Document("_id", 1).append("x", 10).append("y", "a"), new Document("_id", 2).append("x", 20).append("y", "b")));

        final AsyncMongoCollectionExecutor async = new MongoCollectionExecutor(coll, directExecutor).async();
        final List<String> selectPropNames = new ArrayList<>(List.of("x"));

        try (Stream<Integer> stream = async.stream(selectPropNames, Filters.eq("k", 1), null, Integer.class).get()) {
            selectPropNames.set(0, "y");
            selectPropNames.add("x");

            assertEquals(Arrays.asList(10, 20), stream.toList());
        }
    }

    // ---- watch ----

    @SuppressWarnings("unchecked")
    @Test
    public void testWatchDelegatesArgumentsAndResult() throws Exception {
        final ChangeStreamIterable<Document> expected = mock(ChangeStreamIterable.class);
        when(mockCollExecutor.watch()).thenReturn(expected);

        assertSame(expected, asyncExecutor.watch().get());

        verify(mockCollExecutor).watch();
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testWatchRowTypeDelegatesArgumentsAndResult() throws Exception {
        final ChangeStreamIterable<TestEntity> expected = mock(ChangeStreamIterable.class);
        when(mockCollExecutor.watch(TestEntity.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.watch(TestEntity.class).get());

        verify(mockCollExecutor).watch(TestEntity.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testWatchPipelineDelegatesArgumentsAndResult() throws Exception {
        final List<Document> pipeline = Arrays.asList(new Document());
        final ChangeStreamIterable<Document> expected = mock(ChangeStreamIterable.class);
        when(mockCollExecutor.watch(pipeline)).thenReturn(expected);

        assertSame(expected, asyncExecutor.watch(pipeline).get());

        verify(mockCollExecutor).watch(pipeline);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testWatchPipelineRowTypeDelegatesArgumentsAndResult() throws Exception {
        final List<Document> pipeline = Arrays.asList(new Document());
        final ChangeStreamIterable<TestEntity> expected = mock(ChangeStreamIterable.class);
        when(mockCollExecutor.watch(pipeline, TestEntity.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.watch(pipeline, TestEntity.class).get());

        verify(mockCollExecutor).watch(pipeline, TestEntity.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    // ---- distinct, aggregate, groupBy, groupByAndCount, mapReduce ----

    @Test
    public void testDistinctDelegatesArgumentsAndResult() throws Exception {
        final Stream<String> expected = Stream.of("a", "b");
        when(mockCollExecutor.distinct("f", String.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.distinct("f", String.class).get());

        verify(mockCollExecutor).distinct("f", String.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testDistinctWithFilterDelegatesArgumentsAndResult() throws Exception {
        final Document filter = new Document("status", "active");
        final var expected = Stream.of("north");
        when(mockCollExecutor.distinct("f", filter, String.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.distinct("f", filter, String.class).get());

        verify(mockCollExecutor).distinct("f", filter, String.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testAggregateDelegatesArgumentsAndResult() throws Exception {
        final List<Document> pipeline = Arrays.asList(new Document());
        final var expected = Stream.of(List.of(new Document("value", 7)));
        when(mockCollExecutor.aggregate(pipeline)).thenReturn(expected);

        assertSame(expected, asyncExecutor.aggregate(pipeline).get());

        verify(mockCollExecutor).aggregate(pipeline);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testAggregateRowTypeDelegatesArgumentsAndResult() throws Exception {
        final List<Document> pipeline = Arrays.asList(new Document());
        final var expected = Stream.of(new TestEntity());
        when(mockCollExecutor.aggregate(pipeline, TestEntity.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.aggregate(pipeline, TestEntity.class).get());

        verify(mockCollExecutor).aggregate(pipeline, TestEntity.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testGroupByDelegatesArgumentsAndResult() throws Exception {
        final var expected = Stream.of(List.of(new Document("value", 7)));
        when(mockCollExecutor.groupBy("f")).thenReturn(expected);

        assertSame(expected, asyncExecutor.groupBy("f").get());

        verify(mockCollExecutor).groupBy("f");
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testTypedGroupByDelegatesArgumentsAndResult() throws Exception {
        final Stream<String> expected = Stream.of("a", "b");
        when(mockCollExecutor.groupBy("status", String.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.groupBy("status", String.class).get());

        verify(mockCollExecutor).groupBy("status", String.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testGroupByFieldsDelegatesArgumentsAndResult() throws Exception {
        final List<String> fs = Arrays.asList("a", "b");
        final var expected = Stream.of(List.of(new Document("value", 7)));
        when(mockCollExecutor.groupBy(fs)).thenReturn(expected);

        assertSame(expected, asyncExecutor.groupBy(fs).get());

        verify(mockCollExecutor).groupBy(fs);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testTypedGroupByFieldsDelegatesArgumentsAndResult() throws Exception {
        final Stream<Map> expected = Stream.of(List.<Map> of(Map.of("year", 2024)));
        when(mockCollExecutor.groupBy(FIELDS, Map.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.groupBy(FIELDS, Map.class).get());

        verify(mockCollExecutor).groupBy(FIELDS, Map.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testGroupByAndCountDelegatesArgumentsAndResult() throws Exception {
        final var expected = Stream.of(List.of(new Document("value", 7)));
        when(mockCollExecutor.groupByAndCount("f")).thenReturn(expected);

        assertSame(expected, asyncExecutor.groupByAndCount("f").get());

        verify(mockCollExecutor).groupByAndCount("f");
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testTypedGroupByAndCountDelegatesArgumentsAndResult() throws Exception {
        final Stream<Map> expected = Stream.of(List.<Map> of(Map.of("status", "a", "count", 2)));
        when(mockCollExecutor.groupByAndCount("status", Map.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.groupByAndCount("status", Map.class).get());

        verify(mockCollExecutor).groupByAndCount("status", Map.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testGroupByAndCountFieldsDelegatesArgumentsAndResult() throws Exception {
        final List<String> fs = Arrays.asList("a", "b");
        final var expected = Stream.of(List.of(new Document("value", 7)));
        when(mockCollExecutor.groupByAndCount(fs)).thenReturn(expected);

        assertSame(expected, asyncExecutor.groupByAndCount(fs).get());

        verify(mockCollExecutor).groupByAndCount(fs);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testTypedGroupByAndCountFieldsDelegatesArgumentsAndResult() throws Exception {
        final Stream<Map> expected = Stream.of(List.<Map> of(Map.of("year", 2024, "month", 1, "count", 3)));
        when(mockCollExecutor.groupByAndCount(FIELDS, Map.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.groupByAndCount(FIELDS, Map.class).get());

        verify(mockCollExecutor).groupByAndCount(FIELDS, Map.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @Test
    public void testTypedStreamAndGroupingRejectNullArgumentsBeforeSubmission() {
        final AtomicReference<Runnable> submitted = new AtomicReference<>();
        final AsyncMongoCollectionExecutor capturing = new AsyncMongoCollectionExecutor(mockCollExecutor, new AsyncExecutor(submitted::set));

        final Executable[] calls = { () -> capturing.groupBy((String) null, String.class), () -> capturing.groupBy("", String.class),
                () -> capturing.groupBy("status", null), () -> capturing.groupBy((Collection<String>) null, String.class),
                () -> capturing.groupBy(List.of(), String.class), () -> capturing.groupBy(FIELDS, null),
                () -> capturing.groupByAndCount((String) null, Map.class), () -> capturing.groupByAndCount("", Map.class),
                () -> capturing.groupByAndCount("status", null), () -> capturing.groupByAndCount((Collection<String>) null, Map.class),
                () -> capturing.groupByAndCount(List.of(), Map.class), () -> capturing.groupByAndCount(FIELDS, null),
                () -> capturing.stream((Class<Map>) null) };

        assertAll(Arrays.stream(calls).map(call -> () -> assertThrows(IllegalArgumentException.class, call)));
        assertNull(submitted.get());
        verifyNoInteractions(mockCollExecutor);
    }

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

        final AsyncMongoCollectionExecutor real = new AsyncMongoCollectionExecutor(new MongoCollectionExecutor(coll, directExecutor), directExecutor);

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

    @Test
    @SuppressWarnings("unchecked")
    public void testDelegatedGroupingValidationCompletesFutureExceptionally() {
        final MongoCollection<Document> coll = mock(MongoCollection.class);
        final AsyncMongoCollectionExecutor real = new AsyncMongoCollectionExecutor(new MongoCollectionExecutor(coll, directExecutor), directExecutor);

        final Executable[] calls = { () -> real.groupBy("a..b", String.class).get(), () -> real.groupBy("$status", Map.class).get(),
                () -> real.groupBy(Arrays.asList("a", "a.b"), Map.class).get(), () -> real.groupByAndCount("count", Map.class).get(),
                () -> real.groupByAndCount("count.x", Map.class).get(), () -> real.groupByAndCount(List.of("year", "count"), Map.class).get() };

        assertAll(Arrays.stream(calls).map(call -> () -> {
            final ExecutionException e = assertThrows(ExecutionException.class, call);
            assertTrue(e.getCause() instanceof IllegalArgumentException, String.valueOf(e.getCause()));
        }));
        verifyNoInteractions(coll);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSingleFieldGroupRejectsMalformedPathThroughFuture() {
        final MongoCollection<Document> coll = mock(MongoCollection.class);
        final AsyncMongoCollectionExecutor async = new MongoCollectionExecutor(coll, directExecutor).async();

        for (final String name : List.of("address..city", ".city", "address.", "_id.")) {
            for (final ContinuableFuture<Stream<Document>> future : List.of(async.groupBy(name), async.groupByAndCount(name))) {
                final ExecutionException e = assertThrows(ExecutionException.class, future::get, name);
                assertInstanceOf(IllegalArgumentException.class, e.getCause(), name);
            }
        }

        assertThrows(IllegalArgumentException.class, () -> async.groupBy(""));
        assertThrows(IllegalArgumentException.class, () -> async.groupByAndCount((String) null));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGroupByDottedFieldsUnderOneParentConvertTheNestedDocument() throws Exception {
        final MongoCollection<Document> coll = mock(MongoCollection.class);
        final AggregateIterable<Document> aggregate = mock(AggregateIterable.class);
        when(coll.aggregate(anyList(), eq(Document.class))).thenReturn(aggregate);
        when(coll.aggregate(anyList())).thenReturn(aggregate);
        MongoIterableStubs.stubRows(aggregate, List.of(new Document("a", new Document("b", 1).append("c", 2))));

        final List<String> groups = new MongoCollectionExecutor(coll, directExecutor).async().groupBy(List.of("a.b", "a.c"), String.class).get().toList();
        assertEquals(1, groups.size(), groups.toString());
        assertEquals(new Document("b", 1).append("c", 2), Document.parse(groups.get(0)));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testMapReduceDelegatesArgumentsAndResult() throws Exception {
        final var expected = Stream.of(List.of(new Document("value", 7)));
        when(mockCollExecutor.mapReduce("m", "r")).thenReturn(expected);

        assertSame(expected, asyncExecutor.mapReduce("m", "r").get());

        verify(mockCollExecutor).mapReduce("m", "r");
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testMapReduceRowTypeDelegatesArgumentsAndResult() throws Exception {
        final var expected = Stream.of(new TestEntity());
        when(mockCollExecutor.mapReduce("m", "r", TestEntity.class)).thenReturn(expected);

        assertSame(expected, asyncExecutor.mapReduce("m", "r", TestEntity.class).get());

        verify(mockCollExecutor).mapReduce("m", "r", TestEntity.class);
        verifyNoMoreInteractions(mockCollExecutor);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testMapReduceFutureGetWithTimeoutReturnsTheStream() throws Exception {
        final Stream<Document> rows = Stream.empty();
        when(mockCollExecutor.mapReduce("function() { emit(this._id, 1); }", "function(key, values) { return 1; }", Document.class)).thenReturn(rows);

        final ContinuableFuture<Stream<Document>> future = asyncExecutor.mapReduce("function() { emit(this._id, 1); }", "function(key, values) { return 1; }",
                Document.class);

        assertEquals(0L, future.get(1, TimeUnit.SECONDS).count());
    }

    // ---- Stream cancellation, CloseOnCancelFuture, and executor failure contracts ----

    @Test
    public void testStreamingMethodInventoryIncludesAllCancellationSensitiveOverloads() {
        assertEquals(25, streamingMethods().size(), streamingMethods()::toString);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("streamingMethods")
    @SuppressWarnings("unchecked")
    public void testDirectExecutionDelegatesEveryStreamingOverloadAndLeavesCompletedStreamOpen(final Method method) throws Exception {
        final Stream<Document> expected = mock(Stream.class);
        final AtomicInteger invocationCount = new AtomicInteger();
        final AtomicReference<Method> delegatedMethod = new AtomicReference<>();
        final AtomicReference<Object[]> delegatedArguments = new AtomicReference<>();
        final MongoCollectionExecutor sync = mock(MongoCollectionExecutor.class, invocation -> {
            invocationCount.incrementAndGet();
            delegatedMethod.set(invocation.getMethod());
            delegatedArguments.set(invocation.getArguments());
            return expected;
        });
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(sync, new AsyncExecutor(Runnable::run));
        final Object[] arguments = argumentsFor(method);

        final ContinuableFuture<?> future = (ContinuableFuture<?>) method.invoke(async, arguments);

        assertSame(expected, future.get());
        assertEquals(1, invocationCount.get());
        assertEquals(method.getName(), delegatedMethod.get().getName());
        assertArrayEquals(method.getParameterTypes(), delegatedMethod.get().getParameterTypes());
        assertSameArguments(arguments, delegatedArguments.get());

        final AtomicReference<Thread> callbackThread = new AtomicReference<>();
        future.thenRunAsync(() -> callbackThread.set(Thread.currentThread())).get();
        assertSame(Thread.currentThread(), callbackThread.get());
        assertFalse(future.cancel(false));
        verify(expected, never()).close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("streamingMethods")
    @SuppressWarnings("unchecked")
    public void testCancellationDuringEverySyncStreamCreationClosesLateResult(final Method method) throws Exception {
        final CountDownLatch syncCallStarted = new CountDownLatch(1);
        final CountDownLatch allowSyncCallToReturn = new CountDownLatch(1);
        final Stream<Document> expected = mock(Stream.class);
        final MongoCollectionExecutor sync = mock(MongoCollectionExecutor.class, invocation -> {
            syncCallStarted.countDown();

            if (!allowSyncCallToReturn.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Timed out waiting to release the synchronous stream call");
            }

            return expected;
        });
        final AtomicReference<Runnable> submitted = new AtomicReference<>();
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(sync, new AsyncExecutor(submitted::set));
        final ContinuableFuture<?> future = (ContinuableFuture<?>) method.invoke(async, argumentsFor(method));
        final Thread worker = new Thread(submitted.get(), "async-mongo-stream-cancellation-test");
        worker.setDaemon(true);

        try {
            worker.start();
            assertTrue(syncCallStarted.await(5, TimeUnit.SECONDS), "Synchronous stream call did not start");
            assertTrue(future.cancel(false));
            assertTrue(future.isCancelled());
        } finally {
            allowSyncCallToReturn.countDown();
        }

        worker.join(5000);
        assertFalse(worker.isAlive(), "Submitted stream task did not finish");
        assertThrows(CancellationException.class, future::get);
        verify(expected).close();
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    public void testCancellationAfterPublicationClosesUndeliveredStreamExactlyOnce(final boolean mayInterrupt) throws Exception {
        final Stream<Document> expected = mock(Stream.class);
        final Class<?> futureClass = Class.forName(AsyncMongoCollectionExecutor.class.getName() + "$CloseOnCancelFuture");
        final var constructor = futureClass.getDeclaredConstructor();
        constructor.setAccessible(true);
        final Future<Stream<Document>> future = (Future<Stream<Document>>) constructor.newInstance();
        final Method setDelegate = futureClass.getDeclaredMethod("setDelegate", Future.class);
        final Method onResult = futureClass.getDeclaredMethod("onResult", Stream.class);
        setDelegate.setAccessible(true);
        onResult.setAccessible(true);

        final FutureTask<Stream<Document>> delegate = new FutureTask<>(() -> expected);
        setDelegate.invoke(future, delegate);
        onResult.invoke(future, expected);
        assertFalse(future.isDone());
        verify(expected, never()).close();

        assertTrue(future.cancel(mayInterrupt));
        assertTrue(future.isCancelled());
        assertTrue(future.isDone());
        assertThrows(CancellationException.class, future::get);
        assertFalse(future.cancel(mayInterrupt));
        verify(expected).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testStreamOpenedByAnInlineSubmissionThatThenFailsIsClosed() {
        final Stream<Document> opened = mock(Stream.class);
        final MongoCollectionExecutor sync = mock(MongoCollectionExecutor.class, invocation -> opened);
        final RejectedExecutionException failure = new RejectedExecutionException("failed after running the task");
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(sync, new AsyncExecutor(command -> {
            command.run();
            throw failure;
        }));

        assertSame(failure, assertThrows(RejectedExecutionException.class, () -> async.stream(new Document())));
        verify(opened).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testStreamOpenedLateByATaskWhoseSubmissionFailedIsClosed() throws Exception {
        final CountDownLatch syncCallStarted = new CountDownLatch(1);
        final CountDownLatch allowSyncCallToReturn = new CountDownLatch(1);
        final Stream<Document> late = mock(Stream.class);
        final MongoCollectionExecutor sync = mock(MongoCollectionExecutor.class, invocation -> {
            syncCallStarted.countDown();
            assertTrue(allowSyncCallToReturn.await(5, TimeUnit.SECONDS));
            return late;
        });
        final RejectedExecutionException failure = new RejectedExecutionException("failed while the task was running");
        final AtomicReference<Thread> worker = new AtomicReference<>();
        final AtomicReference<Boolean> started = new AtomicReference<>();
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(sync, new AsyncExecutor(command -> {
            worker.set(new Thread(command, "async-mongo-failed-submission-test"));
            worker.get().setDaemon(true);
            worker.get().start();

            try {
                started.set(syncCallStarted.await(5, TimeUnit.SECONDS));
            } catch (final InterruptedException e) {
                throw new AssertionError(e);
            }

            throw failure;
        }));

        try {
            assertSame(failure, assertThrows(RejectedExecutionException.class, () -> async.stream(new Document())));
            assertEquals(Boolean.TRUE, started.get(), "Synchronous stream call did not start");
            verify(late, never()).close();
        } finally {
            allowSyncCallToReturn.countDown();
        }

        worker.get().join(5000);
        assertFalse(worker.get().isAlive(), "Submitted stream task did not finish");
        verify(late).close();
    }

    @Test
    public void testFailedSubmissionIsThrownByTheCallWhileAFailedOperationCompletesTheFuture() {
        final RejectedExecutionException refused = new RejectedExecutionException("queue is full");
        final AsyncMongoCollectionExecutor full = new AsyncMongoCollectionExecutor(mock(MongoCollectionExecutor.class), new AsyncExecutor(command -> {
            throw refused;
        }));

        assertSame(refused, assertThrows(RejectedExecutionException.class, full::count));
        assertSame(refused, assertThrows(RejectedExecutionException.class, full::stream));

        final IllegalStateException failure = new IllegalStateException("client is closed");
        final AsyncMongoCollectionExecutor failing = new AsyncMongoCollectionExecutor(mock(MongoCollectionExecutor.class, invocation -> {
            throw failure;
        }), new AsyncExecutor(Runnable::run));

        assertSame(failure, assertThrows(ExecutionException.class, failing.count()::get).getCause());
        assertSame(failure, assertThrows(ExecutionException.class, failing.stream()::get).getCause());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testExecuteStreamRejectsNullBackingExecutorBeforeSubmission() {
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

    @Test
    @SuppressWarnings("unchecked")
    public void testFailureWhileAttachingTheStreamClosesTheCursorEvenIfCancellationFails() {
        final MongoCollection<Document> coll = mock(MongoCollection.class);
        final FindIterable<Document> find = mock(FindIterable.class);
        final MongoCursor<Document> cursor = mock(MongoCursor.class);
        when(coll.find(any(Bson.class))).thenReturn(find);
        when(find.iterator()).thenReturn(cursor);

        final AsyncExecutor mockAsync = mock(AsyncExecutor.class);
        final ContinuableFuture<Stream<Document>> task = mock(ContinuableFuture.class);
        final IllegalStateException failure = new IllegalStateException("cannot observe submitted task");
        when(task.isDone()).thenThrow(failure);
        when(task.cancel(true)).thenThrow(new UnsupportedOperationException("cannot cancel"));
        when(mockAsync.getExecutor()).thenReturn(Runnable::run);
        when(mockAsync.execute(any(Callable.class))).thenAnswer(invocation -> {
            invocation.getArgument(0, Callable.class).call();
            return task;
        });

        final MongoCollectionExecutor exec = new MongoCollectionExecutor(coll, mockAsync);
        assertSame(failure, assertThrows(IllegalStateException.class, () -> exec.async().stream(new Document())));
        verify(task).cancel(true);
        verify(cursor).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFailingCloseDoesNotTurnSuccessfulCancellationIntoAnException() throws Exception {
        final Stream<Document> expected = mock(Stream.class);
        doThrow(new IllegalStateException("close failed")).when(expected).close();
        final Class<?> futureClass = Class.forName(AsyncMongoCollectionExecutor.class.getName() + "$CloseOnCancelFuture");
        final var constructor = futureClass.getDeclaredConstructor();
        constructor.setAccessible(true);
        final Future<Stream<Document>> future = (Future<Stream<Document>>) constructor.newInstance();
        final Method setDelegate = futureClass.getDeclaredMethod("setDelegate", Future.class);
        final Method onResult = futureClass.getDeclaredMethod("onResult", Stream.class);
        setDelegate.setAccessible(true);
        onResult.setAccessible(true);

        final FutureTask<Stream<Document>> delegate = new FutureTask<>(() -> expected);
        setDelegate.invoke(future, delegate);
        onResult.invoke(future, expected);

        assertTrue(future.cancel(false));
        assertTrue(future.isCancelled());
        verify(expected).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFailingCloseOfLateStreamDoesNotEscapeTheCancelledTask() throws Exception {
        final Stream<Document> expected = mock(Stream.class);
        doThrow(new IllegalStateException("close failed")).when(expected).close();
        final Class<?> futureClass = Class.forName(AsyncMongoCollectionExecutor.class.getName() + "$CloseOnCancelFuture");
        final var constructor = futureClass.getDeclaredConstructor();
        constructor.setAccessible(true);
        final Future<Stream<Document>> future = (Future<Stream<Document>>) constructor.newInstance();
        final Method setDelegate = futureClass.getDeclaredMethod("setDelegate", Future.class);
        final Method onResult = futureClass.getDeclaredMethod("onResult", Stream.class);
        setDelegate.setAccessible(true);
        onResult.setAccessible(true);

        final FutureTask<Stream<Document>> delegate = new FutureTask<>(() -> expected);
        setDelegate.invoke(future, delegate);
        assertTrue(future.cancel(false));

        assertDoesNotThrow(() -> onResult.invoke(future, expected));
        verify(expected).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLateNullStreamAfterCancelIsIgnored() throws Exception {
        final Class<?> futureClass = Class.forName(AsyncMongoCollectionExecutor.class.getName() + "$CloseOnCancelFuture");
        final var constructor = futureClass.getDeclaredConstructor();
        constructor.setAccessible(true);
        final Future<Stream<Document>> future = (Future<Stream<Document>>) constructor.newInstance();
        final Method setDelegate = futureClass.getDeclaredMethod("setDelegate", Future.class);
        final Method onResult = futureClass.getDeclaredMethod("onResult", Stream.class);
        setDelegate.setAccessible(true);
        onResult.setAccessible(true);

        final FutureTask<Stream<Document>> delegate = new FutureTask<>(() -> null);
        setDelegate.invoke(future, delegate);
        assertTrue(future.cancel(false));

        assertDoesNotThrow(() -> onResult.invoke(future, new Object[] { null }));
        assertTrue(future.isCancelled());
    }

    @Test
    public void testCancelWithInterruptClosesLateStreamWithInterruptClearedAndThenRestoresIt() throws Exception {
        final CountDownLatch syncCallStarted = new CountDownLatch(1);
        final CountDownLatch allowSyncCallToReturn = new CountDownLatch(1);
        final AtomicReference<Boolean> interruptedDuringClose = new AtomicReference<>();
        final AtomicReference<Boolean> interruptedAfterTask = new AtomicReference<>();
        final Stream<Document> late = Stream.of(List.of(new Document())).onClose(() -> interruptedDuringClose.set(Thread.currentThread().isInterrupted()));
        final MongoCollectionExecutor sync = mock(MongoCollectionExecutor.class, invocation -> {
            syncCallStarted.countDown();
            boolean interrupted = false;

            while (true) {
                try {
                    if (!allowSyncCallToReturn.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Timed out waiting to release the synchronous stream call");
                    }

                    break;
                } catch (final InterruptedException e) {
                    interrupted = true;
                }
            }

            if (interrupted) {
                Thread.currentThread().interrupt();
            }

            return late;
        });
        final AtomicReference<Runnable> submitted = new AtomicReference<>();
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(sync, new AsyncExecutor(submitted::set));
        final ContinuableFuture<Stream<Document>> future = async.stream(new Document());
        final Thread worker = new Thread(() -> {
            submitted.get().run();
            interruptedAfterTask.set(Thread.currentThread().isInterrupted());
        }, "async-mongo-stream-interrupt-test");
        worker.setDaemon(true);
        final boolean cancelled;

        try {
            worker.start();
            assertTrue(syncCallStarted.await(5, TimeUnit.SECONDS), "Synchronous stream call did not start");
            cancelled = future.cancel(true);
        } finally {
            allowSyncCallToReturn.countDown();
        }

        worker.join(5000);
        assertFalse(worker.isAlive(), "Submitted stream task did not finish");
        assertAll(() -> assertTrue(cancelled), () -> assertThrows(CancellationException.class, future::get),
                () -> assertEquals(Boolean.FALSE, interruptedDuringClose.get(), "late stream must be closed with the interrupt cleared"),
                () -> assertEquals(Boolean.TRUE, interruptedAfterTask.get(), "the cancellation interrupt must be restored after close"));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCancelFromInterruptedThreadClosesPublishedStreamWithInterruptClearedAndThenRestoresIt() throws Exception {
        final AtomicReference<Boolean> interruptedDuringClose = new AtomicReference<>();
        final Stream<Document> published = Stream.of(List.of(new Document())).onClose(() -> interruptedDuringClose.set(Thread.currentThread().isInterrupted()));
        final Class<?> futureClass = Class.forName(AsyncMongoCollectionExecutor.class.getName() + "$CloseOnCancelFuture");
        final var constructor = futureClass.getDeclaredConstructor();
        constructor.setAccessible(true);
        final Future<Stream<Document>> future = (Future<Stream<Document>>) constructor.newInstance();
        final Method setDelegate = futureClass.getDeclaredMethod("setDelegate", Future.class);
        final Method onResult = futureClass.getDeclaredMethod("onResult", Stream.class);
        setDelegate.setAccessible(true);
        onResult.setAccessible(true);
        setDelegate.invoke(future, new FutureTask<>(() -> published));
        onResult.invoke(future, published);

        final boolean cancelled;
        final boolean interruptedAfterCancel;

        Thread.currentThread().interrupt();

        try {
            cancelled = future.cancel(false);
        } finally {
            interruptedAfterCancel = Thread.interrupted();
        }

        assertAll(() -> assertTrue(cancelled), () -> assertEquals(Boolean.FALSE, interruptedDuringClose.get()),
                () -> assertTrue(interruptedAfterCancel, "the caller's interrupt status must be preserved"));
    }

    @Test
    public void testConfiguredExecutorShutdownFailsStreamCallBeforeTheQueryIsSubmitted() {
        final AsyncExecutor configured = new AsyncExecutor(Runnable::run);
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(mockCollExecutor, configured);
        configured.shutdown();

        assertThrows(IllegalStateException.class, () -> async.stream(new Document()));
        verifyNoInteractions(mockCollExecutor);
    }

    @Test
    public void testConfiguredExecutorRemainsUsableAfterSharedDefaultExecutorShutdown(@TempDir final Path tempDir) throws Exception {
        final Path output = tempDir.resolve("shared-executor-probe.txt");
        final Path arguments = tempDir.resolve("shared-executor-probe.args");
        final String executable = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        final String classPath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        Files.writeString(arguments, "-cp\n\"" + classPath.replace("\\", "\\\\") + "\"\n", Charset.forName(System.getProperty("native.encoding")));
        final Process process = new ProcessBuilder(executable, "-Xmx256m", "-XX:+UseSerialGC", "@" + arguments, SharedExecutorShutdownProbe.class.getName())
                .redirectErrorStream(true)
                .redirectOutput(output.toFile())
                .start();

        try {
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "Forked shared-executor probe timed out");
            assertEquals(0, process.exitValue(), () -> {
                try {
                    return Files.readString(output);
                } catch (final java.io.IOException e) {
                    return e.toString();
                }
            });
        } finally {
            process.destroyForcibly();
        }
    }

    // ---- Helpers and probe ----

    private static List<Method> streamingMethods() {
        return Arrays.stream(AsyncMongoCollectionExecutor.class.getDeclaredMethods())
                .filter(method -> Modifier.isPublic(method.getModifiers()))
                .filter(method -> {
                    if (!(method.getGenericReturnType() instanceof final ParameterizedType returnType) || returnType.getRawType() != ContinuableFuture.class) {
                        return false;
                    }

                    final Type resultType = returnType.getActualTypeArguments()[0];

                    if (resultType instanceof final Class<?> resultClass) {
                        return Stream.class.isAssignableFrom(resultClass);
                    }

                    return resultType instanceof final ParameterizedType parameterizedResult
                            && parameterizedResult.getRawType() instanceof final Class<?> resultClass && Stream.class.isAssignableFrom(resultClass);
                })
                .sorted(Comparator.comparing(Method::toGenericString))
                .toList();
    }

    private static Object[] argumentsFor(final Method method) {
        return Arrays.stream(method.getParameterTypes()).map(AsyncMongoCollectionStreamingTest::argumentFor).toArray();
    }

    private static Object argumentFor(final Class<?> parameterType) {
        if (parameterType == String.class) {
            return "field";
        } else if (parameterType == int.class) {
            return 0;
        } else if (parameterType == Class.class) {
            return Document.class;
        } else if (Bson.class.isAssignableFrom(parameterType)) {
            return new Document();
        } else if (List.class.isAssignableFrom(parameterType)) {
            return List.of(new Document());
        } else if (Collection.class.isAssignableFrom(parameterType)) {
            return List.of("field");
        }

        throw new AssertionError("Unhandled streaming parameter type: " + parameterType);
    }

    private static void assertSameArguments(final Object[] expected, final Object[] actual) {
        assertNotNull(actual);
        assertEquals(expected.length, actual.length);

        for (int i = 0; i < expected.length; i++) {
            assertSame(expected[i], actual[i], "Argument " + i);
        }
    }

    public static final class SharedExecutorShutdownProbe {
        public static void main(final String[] args) throws Exception {
            final AtomicInteger findCalls = new AtomicInteger();
            final MongoCollection<Document> collection = driverProxy(MongoCollection.class, findCalls);
            final AsyncMongoCollectionExecutor async = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run)).async();
            // Only the fork may shut down this process-wide pool. In 8.3.7 the default is resolved
            // lazily, so neither wrapping the Mongo future nor using its configured executor needs it.
            final Field sharedExecutor = Class.forName(N.class.getName() + "$Async").getDeclaredField("EXECUTOR");
            sharedExecutor.setAccessible(true);
            ((AsyncExecutor) sharedExecutor.get(null)).shutdown();
            assertThrows(IllegalStateException.class, () -> ContinuableFuture.run(() -> {
            }));

            final ContinuableFuture<Stream<Document>> future = async.stream(new Document());
            try (Stream<Document> stream = future.get(5, TimeUnit.SECONDS)) {
                assertSame(stream, future.thenCallAsync(result -> result).get(5, TimeUnit.SECONDS));
                assertEquals(1, findCalls.get());
            }
        }

        @SuppressWarnings("unchecked")
        private static <T> T driverProxy(final Class<T> type, final AtomicInteger findCalls) {
            return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (proxy, method, methodArgs) -> {
                switch (method.getName()) {
                    case "find" -> findCalls.incrementAndGet();
                    case "getNamespace" -> {
                        return new MongoNamespace("probe.c");
                    }
                    case "hashCode" -> {
                        return System.identityHashCode(proxy);
                    }
                    case "equals" -> {
                        return proxy == methodArgs[0];
                    }
                    case "toString" -> {
                        return type.getSimpleName() + " probe";
                    }
                    default -> {
                    }
                }

                final Class<?> returnType = method.getReturnType();

                return returnType.isInterface() ? driverProxy(returnType, findCalls) : returnType == boolean.class ? Boolean.FALSE : null;
            });
        }
    }
}
