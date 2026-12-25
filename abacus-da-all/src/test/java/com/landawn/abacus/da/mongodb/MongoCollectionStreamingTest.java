package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.bson.BsonDocument;
import org.bson.BsonRegularExpression;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.Answer;

import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.MongoNamespace;
import com.mongodb.ServerAddress;
import com.mongodb.ServerCursor;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.DistinctIterable;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MapReduceIterable;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.model.Projections;

public class MongoCollectionStreamingTest extends MongoCollectionExecutorTestSupport {

    // ---- stream ----

    @Test
    public void testStream() {
        when(mockCollection.find()).thenReturn(mockFindIterable);

        assertNotNull(executor.stream());
    }

    @Test
    public void testStreamWithDocumentClassCallsFindNoArgs() {
        when(mockCollection.find()).thenReturn(mockFindIterable);
        when(mockFindIterable.iterator()).thenReturn(mockCursor);

        final Stream<Document> s = executor.stream(Document.class);
        assertNotNull(s);
        s.close();
    }

    @Test
    public void testStreamWithNonDocumentClassUsesToEntityMapper() {
        when(mockCollection.find()).thenReturn(mockFindIterable);
        when(mockFindIterable.iterator()).thenReturn(mockCursor);
        when(mockCursor.hasNext()).thenReturn(false);

        final Stream<TestEntity> s = executor.stream(TestEntity.class);
        assertNotNull(s);
        s.close();
    }

    @Test
    public void testStreamWithObjectRowTypeReturnsRawDocuments() {
        final Document row = new Document("_id", new ObjectId()).append("a", 1).append("b", 2);
        when(mockCollection.find()).thenReturn(mockFindIterable);
        when(mockCursor.hasNext()).thenReturn(true, false);
        when(mockCursor.next()).thenReturn(row);

        try (Stream<Object> stream = executor.stream(Object.class)) {
            assertSame(row, stream.first().get());
        }
    }

    @Test
    public void testStreamRejectsNullRowTypeBeforeOpeningCursor() {
        assertThrows(IllegalArgumentException.class, () -> executor.stream((Class<Document>) null));
        verify(mockCollection, never()).find();
    }

    @Test
    public void testStreamWithFilter() {
        final Document filter = new Document("status", "active");
        when(mockFindIterable.iterator()).thenReturn(mockCursor);

        final Stream<Document> result = executor.stream(filter);
        assertNotNull(result);
        result.close();
    }

    @Test
    public void testStreamWithFilterAndRowType() {
        final Document filter = new Document("status", "active");
        when(mockFindIterable.iterator()).thenReturn(mockCursor);

        final Stream<Document> result = executor.stream(filter, Document.class);
        assertNotNull(result);
        result.close();
    }

    @Test
    public void testStreamWithFilterOffsetCountAndClass() {
        final Document filter = new Document("a", 1);
        when(mockFindIterable.iterator()).thenReturn(mockCursor);

        final Stream<Document> s = executor.stream(filter, 0, 10, Document.class);
        assertNotNull(s);
        s.close();
    }

    @Test
    public void testStreamWithFilterOffsetCountAndNonDocumentClass() {
        final Document filter = new Document("a", 1);
        when(mockFindIterable.iterator()).thenReturn(mockCursor);
        when(mockCursor.hasNext()).thenReturn(false);

        final Stream<TestEntity> s = executor.stream(filter, 0, 10, TestEntity.class);
        assertNotNull(s);
        s.close();
    }

    @Test
    public void testStreamWithSelectPropNamesAndFilter() {
        final Document filter = new Document("status", "active");
        when(mockFindIterable.iterator()).thenReturn(mockCursor);

        final Stream<Document> result = executor.stream(Arrays.asList("name"), filter, Document.class);
        assertNotNull(result);
        result.close();
    }

    @Test
    public void testStreamWithSelectFilterSortAndClass() {
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        when(mockFindIterable.iterator()).thenReturn(mockCursor);

        final Stream<Document> s = executor.stream(Arrays.asList("a"), filter, sort, Document.class);
        assertNotNull(s);
        s.close();
    }

    @Test
    public void testStreamWithSelectFilterSortOffsetCountAndClass() {
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        when(mockFindIterable.iterator()).thenReturn(mockCursor);

        final Stream<Document> s = executor.stream(Arrays.asList("a"), filter, sort, 0, 10, Document.class);
        assertNotNull(s);
        s.close();
    }

    @Test
    public void testStreamWithCollectionProjectionRejectsNullRowTypeBeforeOpeningCursor() {
        final Collection<String> selectPropNames = Collections.singletonList("name");
        final Document filter = new Document("status", "active");
        assertThrows(IllegalArgumentException.class, () -> executor.stream(selectPropNames, filter, (Bson) null, 0, 10, (Class<Document>) null));

        verify(mockCollection, never()).find(any(Bson.class));
        verify(mockCollection, never()).find();
    }

    @Test
    public void testStreamWithProjectionFilterSortAndClass() {
        final Bson projection = Projections.include("name");
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        when(mockFindIterable.iterator()).thenReturn(mockCursor);

        final Stream<Document> s = executor.stream(projection, filter, sort, Document.class);
        assertNotNull(s);
        s.close();
    }

    @Test
    public void testStreamWithProjectionFilterSortOffsetCountAndNonDocumentClass() {
        final Bson projection = Projections.include("name");
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        when(mockFindIterable.iterator()).thenReturn(mockCursor);
        when(mockCursor.hasNext()).thenReturn(false);

        final Stream<TestEntity> s = executor.stream(projection, filter, sort, 0, 10, TestEntity.class);
        assertNotNull(s);
        s.close();
    }

    @Test
    public void testStreamWithBsonProjectionRejectsNullRowTypeBeforeOpeningCursor() {
        final Bson projection = Projections.include("name");
        final Bson filter = new Document("status", "active");
        assertThrows(IllegalArgumentException.class, () -> executor.stream(projection, filter, (Bson) null, 0, 10, (Class<Document>) null));

        verify(mockCollection, never()).find(any(Bson.class));
        verify(mockCollection, never()).find();
    }

    @Test
    public void testSingleFieldStreamMapsNullDocumentToNull() {
        when(mockCollection.getNamespace()).thenReturn(new MongoNamespace("demo", "people"));
        when(mockCursor.hasNext()).thenReturn(true, false);
        when(mockCursor.next()).thenReturn(null);

        final List<String> names;
        try (Stream<String> rows = executor.stream(List.of("name"), new Document("id", "1"), null, String.class)) {
            names = rows.toList();
        }

        assertEquals(Collections.singletonList(null), names);
    }

    @Test
    public void testStreamRepeatedSingleFieldNameReadsThatFieldNotTheId() throws Exception {
        final ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
        final List<Document> rows = Arrays.asList(new Document("_id", id), new Document("_id", id).append("name", "x"));
        final List<String> names = Arrays.asList("name", "name");
        final Document filter = new Document();
        final List<String> expected = Arrays.asList(null, "x");
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(executor, new AsyncExecutor(Runnable::run));

        stubFindRows(rows);
        assertEquals(expected, executor.stream(names, filter, String.class).toList());
        stubFindRows(rows);
        assertEquals(expected, executor.stream(names, filter, 0, 10, String.class).toList());
        stubFindRows(rows);
        assertEquals(expected, executor.stream(names, filter, null, String.class).toList());
        stubFindRows(rows);
        assertEquals(expected, executor.stream(names, filter, null, 0, 10, String.class).toList());
        stubFindRows(rows);
        assertEquals(expected, async.stream(names, filter, String.class).get().toList());

        stubFindRows(rows);
        assertEquals(expected, executor.stream(List.of("name"), filter, String.class).toList());
        stubFindRows(rows);
        assertEquals(2, executor.stream(names, filter, Document.class).toList().size());
    }

    @Test
    public void testCloseHandlerClosesCursorOnceAndReleasesIt() throws Exception {
        final Method method = MongoCollectionExecutor.class.getDeclaredMethod("closeHandler", MongoCursor.class);
        method.setAccessible(true);

        final AtomicInteger closes = new AtomicInteger();
        MongoCursor<?> cursor = new CountingCursor(closes);
        final WeakReference<MongoCursor<?>> cursorRef = new WeakReference<>(cursor);
        final Runnable handler = (Runnable) method.invoke(null, cursor);
        cursor = null;

        handler.run();
        handler.run();
        handler.run();

        assertEquals(1, closes.get(), "the cursor is closed once");

        for (int i = 0; i < 50 && cursorRef.get() != null; i++) {
            System.gc();
            Thread.sleep(10);
        }

        assertNull(cursorRef.get(), "the run handler must not keep the closed cursor reachable");
        Reference.reachabilityFence(handler);
    }

    // ---- watch ----

    @SuppressWarnings("unchecked")
    @Test
    public void testWatch() {
        final ChangeStreamIterable<Document> changeStream = mock(ChangeStreamIterable.class);
        when(mockCollection.watch()).thenReturn(changeStream);

        assertSame(changeStream, executor.watch());
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testWatchWithRowType() {
        final ChangeStreamIterable<TestEntity> changeStream = mock(ChangeStreamIterable.class);
        when(mockCollection.watch(TestEntity.class)).thenReturn(changeStream);

        assertSame(changeStream, executor.watch(TestEntity.class));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testWatchWithPipeline() {
        final List<Document> pipeline = Arrays.asList(new Document("$match", new Document()));
        final ChangeStreamIterable<Document> changeStream = mock(ChangeStreamIterable.class);
        when(mockCollection.watch(pipeline)).thenReturn(changeStream);

        assertSame(changeStream, executor.watch(pipeline));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testWatchWithPipelineAndRowType() {
        final List<Document> pipeline = Arrays.asList(new Document("$match", new Document()));
        final ChangeStreamIterable<Document> changeStream = mock(ChangeStreamIterable.class);
        when(mockCollection.watch(pipeline, Document.class)).thenReturn(changeStream);

        assertSame(changeStream, executor.watch(pipeline, Document.class));
    }

    // ---- distinct, aggregate, groupBy, groupByAndCount, mapReduce ----

    @Test
    public void testDistinct() {
        when(mockCollection.distinct("category", String.class)).thenReturn(mock());

        assertNotNull(executor.distinct("category", String.class));
    }

    @Test
    public void testDistinctWithFilter() {
        final Document filter = new Document("active", true);
        when(mockCollection.distinct(eq("category"), eq(filter), eq(String.class))).thenReturn(mock());

        assertNotNull(executor.distinct("category", filter, String.class));
    }

    @Test
    public void testAggregate() {
        final List<Document> pipeline = Arrays.asList(new Document("$match", new Document("status", "active")));
        when(mockCollection.aggregate(pipeline, Document.class)).thenReturn(mock());

        assertNotNull(executor.aggregate(pipeline));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testAggregateDefaultDocumentRowTypePreservesRowContent() {
        final AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
        final MongoCursor<Document> cursor = mock(MongoCursor.class);
        final Document row = new Document("_id", "sales").append("count", 2).append("region", "east");

        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(aggregateIterable);
        when(aggregateIterable.iterator()).thenReturn(cursor);
        when(cursor.hasNext()).thenReturn(true, false);
        when(cursor.next()).thenReturn(row);

        final List<Document> pipeline = Arrays.asList(new Document("$group", new Document("_id", "$department").append("count", new Document("$sum", 1))));
        final List<Document> rows = executor.aggregate(pipeline).toList();

        assertEquals(1, rows.size());
        assertEquals(row, rows.get(0));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testAggregateWithDocumentAssignableRowTypeReturnsRawDocuments() {
        final AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
        final MongoCursor<Document> cursor = mock(MongoCursor.class);
        final Document row = new Document("_id", "sales").append("count", 2).append("region", "east");
        final List<Document> pipeline = Arrays.asList(new Document("$group", new Document("_id", "$department")));

        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(aggregateIterable);
        when(aggregateIterable.iterator()).thenReturn(cursor);
        when(cursor.hasNext()).thenReturn(true, false);
        when(cursor.next()).thenReturn(row);

        final List<Object> objects = executor.aggregate(pipeline, Object.class).toList();
        assertEquals(1, objects.size());
        assertSame(row, objects.get(0));

        when(cursor.hasNext()).thenReturn(true, false);
        assertSame(row, executor.aggregate(pipeline, Bson.class).toList().get(0));

        when(cursor.hasNext()).thenReturn(true, false);
        assertSame(row, executor.aggregate(pipeline, Document.class).toList().get(0));
    }

    @Test
    public void testAggregateWithNullRowTypeThrowsIAE() {
        final List<Document> pipeline = Arrays.asList(new Document("$match", new Document("status", "active")));

        assertThrows(IllegalArgumentException.class, () -> executor.aggregate(pipeline, (Class<Document>) null));
        verify(mockCollection, never()).aggregate(anyList(), eq(Document.class));
    }

    @Test
    public void testGroupBy() {
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mock());
        assertNotNull(executor.groupBy("category"));
    }

    @Test
    public void testGroupByWithMultipleFields() {
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mock());
        assertNotNull(executor.groupBy(Arrays.asList("category", "status")));
    }

    @Test
    public void testGroupByWithNullRowTypeThrowsIAE() {
        assertThrows(IllegalArgumentException.class, () -> executor.groupBy("category", (Class<Document>) null));
        verify(mockCollection, never()).aggregate(anyList(), eq(Document.class));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testGroupByDottedFieldIntoScalarTypeEmitsGroupKeys() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();

        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<? extends Bson> pipeline = invocation.getArgument(0);
            pipelines.add(pipeline);

            final boolean groupsByNM = "$n.m".equals(((Document) pipeline.get(0)).get("$group", Document.class).get("_id"));
            final Object key = groupsByNM ? (Object) 7 : "v1";
            final Document row = pipeline.size() == 1 ? new Document("_id", key)
                    : groupsByNM ? new Document("n", new Document("m", key)) : new Document("a", new Document("b", key));

            final AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
            final MongoCursor<Document> cursor = mock(MongoCursor.class);
            when(aggregateIterable.iterator()).thenReturn(cursor);
            when(cursor.hasNext()).thenReturn(true, false);
            when(cursor.next()).thenReturn(row);
            return aggregateIterable;
        });

        assertEquals(Arrays.asList("v1"), executor.groupBy("a.b", String.class).toList());
        assertEquals(1, pipelines.get(pipelines.size() - 1).size());

        assertEquals(Arrays.asList(7), executor.groupBy("n.m", Integer.class).toList());
        assertEquals(1, pipelines.get(pipelines.size() - 1).size());

        assertEquals(Arrays.asList(new Document("a", new Document("b", "v1"))), executor.groupBy("a.b", Map.class).toList());
        assertEquals(2, pipelines.get(pipelines.size() - 1).size());
    }

    @Test
    public void testGroupByAndCount() {
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mock());
        assertNotNull(executor.groupByAndCount("category"));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testGroupByAndCountTypedMapsSingleGroupKey() {
        final AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
        final MongoCursor<Document> cursor = mock(MongoCursor.class);

        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<?> pipeline = invocation.getArgument(0);
            final Document row = pipeline.size() > 1 ? new Document("department", "sales").append("count", 2) : new Document("_id", "sales").append("count", 2);

            when(aggregateIterable.iterator()).thenReturn(cursor);
            when(cursor.hasNext()).thenReturn(true, false);
            when(cursor.next()).thenReturn(row);
            return aggregateIterable;
        });

        final List<GroupRow> rows = executor.groupByAndCount("department", GroupRow.class).toList();
        assertEquals(1, rows.size());
        assertEquals("sales", rows.get(0).getDepartment());
        assertEquals(2, rows.get(0).getCount());
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    @Test
    public void testGroupByAndCountCountFieldRejectedForEveryNonDocumentRowType() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            pipelines.add(invocation.getArgument(0));
            final AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
            when(aggregateIterable.iterator()).thenReturn(mock(MongoCursor.class));
            return aggregateIterable;
        });

        for (final Class rowType : Arrays.<Class> asList(Map.class, LinkedHashMap.class, Object.class, Bson.class, CountDocument.class, GroupRow.class,
                Long.class, long.class, String.class)) {
            assertEquals(COUNT_COLUMN_CONFLICT, assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount("count", rowType)).getMessage(),
                    rowType.getName());
            assertEquals(COUNT_COLUMN_CONFLICT,
                    assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount(Arrays.asList("department", "count"), rowType)).getMessage(),
                    rowType.getName());
        }
        assertEquals(COUNT_COLUMN_CONFLICT,
                assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount(Arrays.asList("count", "cat"), GroupRow.class)).getMessage());

        assertTrue(pipelines.isEmpty());

        executor.groupByAndCount("count").count();
        executor.groupByAndCount(Arrays.asList("count", "cat")).count();
        executor.groupByAndCount("count", Document.class).count();
        executor.groupByAndCount(Arrays.asList("department", "count"), Document.class).count();
        executor.groupByAndCount("department", Map.class).count();
        executor.groupBy("count", CountDocument.class).count();
        executor.groupBy("count", Map.class).count();
        executor.groupBy(Arrays.asList("department", "count"), Map.class).count();
        assertEquals(8, pipelines.size());
        assertEquals(new Document("$project", new Document("_id", 0).append("department", "$_id").append("count", 1)), pipelines.get(4).get(1));
    }

    @Test
    public void testSingleValueGroupRowsWithEmbeddedIdKeysAreRejected() {
        final Document partCount = new Document("_id", new Document("part", "p1")).append("count", 2);

        assertAll(rejectsOnConsumption("groupByAndCount(_id.part, String)", () -> executor.groupByAndCount("_id.part", String.class), partCount),
                rejectsOnConsumption("groupByAndCount(_id.part, Long)", () -> executor.groupByAndCount("_id.part", Long.class), partCount),
                rejectsOnConsumption("groupByAndCount(_id, int)", () -> executor.groupByAndCount("_id", int.class),
                        new Document("_id", "p1").append("count", 1)),
                rejectsOnConsumption("groupByAndCount([_id.part], String)", () -> executor.groupByAndCount(Arrays.asList("_id.part"), String.class), partCount),
                rejectsOnConsumption("groupByAndCount([_id.part, _id.q], int)", () -> executor.groupByAndCount(Arrays.asList("_id.part", "_id.q"), int.class),
                        new Document("_id", new Document("part", "p1").append("q", 1)).append("count", 1)),
                rejectsOnConsumption("groupBy([_id.part, x], String)", () -> executor.groupBy(Arrays.asList("_id.part", "x"), String.class),
                        new Document("_id", new Document("part", "p1")).append("x", "a")),
                rejectsOnConsumption("groupBy([x, _id.part], String)", () -> executor.groupBy(Arrays.asList("x", "_id.part"), String.class),
                        new Document("x", "a").append("_id", new Document("part", "p1"))),
                rejectsOnConsumption("groupBy([_id, x], String)", () -> executor.groupBy(Arrays.asList("_id", "x"), String.class),
                        new Document("_id", "p1").append("x", "a")));
    }

    @Test
    public void testSingleValueGroupRowsThatStillConvert() {
        assertAll(() -> {
            aggregateReturns(new Document("_id", "p1"));
            assertEquals(Arrays.asList("p1"), executor.groupBy(Arrays.asList("_id.part"), String.class).toList(), "one _id path");
        }, () -> {
            aggregateReturns(new Document("_id", "p1"));
            assertEquals(Arrays.asList("p1"), executor.groupBy("_id.part", String.class).toList(), "single-field overload");
        }, () -> {
            aggregateReturns(new Document("_id", new Document("part", "p1").append("q", 1)));
            assertEquals(Arrays.asList("{\"part\": \"p1\", \"q\": 1}"), executor.groupBy(Arrays.asList("_id.part", "_id.q"), String.class).toList(),
                    "paths under one top-level field: whole document");
        }, () -> {
            final Document row = new Document("_id", new Document("part", "p1")).append("count", 2);
            aggregateReturns(row);
            assertEquals(Arrays.asList(row), executor.groupByAndCount("_id.part", Map.class).toList(), "Map rows");
        }, () -> {
            aggregateReturns(new Document("x", "a").append("count", 1));
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount("x", String.class).toList());
            assertTrue(e.getMessage().startsWith("Cannot convert document with multiple non-_id fields to single-value type"), e.getMessage());
        });
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    @Test
    public void testBsonValueRowTypesFollowTheSingleValueRules() {
        final ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
        final Binary bin = new Binary((byte) 5, new byte[] { 1, 2 });
        final Code code = new Code("x()");

        assertAll(() -> {
            stubFindRows(Arrays.asList(new Document("_id", id)));
            assertEquals(Arrays.asList((Object) null), executor.list(Arrays.asList("code"), new Document(), Code.class), "list, field missing");
        }, () -> {
            stubFindRows(Arrays.asList(new Document("_id", id).append("bin", bin), new Document("_id", id)));
            assertEquals(Arrays.asList(bin, null), executor.stream(Arrays.asList("bin"), new Document(), Binary.class).toList(),
                    "stream, field missing in the second document");
        }, () -> {
            when(mockFindIterable.first()).thenReturn(new Document("_id", id));
            assertTrue(executor.findFirst(Arrays.asList("code"), new Document(), Code.class).isEmpty(), "findFirst, field missing");
        }, () -> {
            stubFindRows(Arrays.asList(new Document("_id", id).append("code", code)));
            assertEquals(Arrays.asList(code), executor.list(Arrays.asList("code"), new Document(), Code.class), "list, field present");
        }, rejectsOnConsumption("groupByAndCount(_id, Code)", () -> executor.groupByAndCount("_id", Code.class), new Document("_id", code).append("count", 1)),
                rejectsOnConsumption("groupBy([_id, x], Binary)", () -> executor.groupBy(Arrays.asList("_id", "x"), Binary.class),
                        new Document("_id", bin).append("x", "a")),
                () -> {
                    aggregateReturns(new Document("_id", code));
                    clearInvocations(mockCollection);
                    assertEquals(Arrays.asList(code), executor.groupBy("code", Code.class).toList(), "groupBy rows");
                    final ArgumentCaptor<List> pipeline = ArgumentCaptor.forClass(List.class);
                    verify(mockCollection).aggregate(pipeline.capture(), eq(Document.class));
                    assertEquals(1, pipeline.getValue().size(), "groupBy(code, Code): the $group stage only: " + pipeline.getValue());
                });
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    @Test
    public void testEveryBsonValueRowTypeAndRouteFollowsTheSingleValueRules() {
        final ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
        final Symbol symbol = new Symbol("s");
        final BsonRegularExpression regex = new BsonRegularExpression("^a", "i");
        final BsonTimestamp ts = new BsonTimestamp(7, 1);
        final Code code = new Code("x()");

        assertAll(() -> {
            stubFindRows(Arrays.asList(new Document("_id", id).append("s", symbol), new Document("_id", id)));
            assertEquals(Arrays.asList(symbol, null), executor.list(Arrays.asList("s"), new Document(), Symbol.class));
        }, () -> {
            stubFindRows(Arrays.asList(new Document("_id", id).append("re", regex), new Document("_id", id)));
            assertEquals(Arrays.asList(regex, null), executor.stream(Arrays.asList("re"), new Document(), BsonRegularExpression.class).toList());
        }, () -> {
            stubFindRows(Arrays.asList(new Document("_id", id).append("ts", ts), new Document("_id", id)));
            assertEquals(Arrays.asList(ts, null), executor.stream(Arrays.asList("ts"), new Document(), BsonTimestamp.class).toList());
        }, () -> {
            when(mockFindIterable.first()).thenReturn(new Document("_id", id));
            assertTrue(executor.findFirst(Arrays.asList("re"), new Document(), BsonRegularExpression.class).isEmpty());
        }, () -> {
            when(mockFindIterable.first()).thenReturn(new Document("_id", id));
            assertNull(executor.gett(id, Arrays.asList("s"), Symbol.class));
        }, rejectsOnConsumption("groupByAndCount(_id, Symbol)", () -> executor.groupByAndCount("_id", Symbol.class),
                new Document("_id", symbol).append("count", 1)), () -> {
                    aggregateReturns(new Document("_id", code));
                    clearInvocations(mockCollection);
                    assertEquals(Arrays.asList(code), executor.groupBy(Arrays.asList("a.b"), Code.class).toList());
                    executor.groupBy(Arrays.asList("a.b"), String.class).toList();
                    final ArgumentCaptor<List> pipelines = ArgumentCaptor.forClass(List.class);
                    verify(mockCollection, times(2)).aggregate(pipelines.capture(), eq(Document.class));
                    assertEquals(pipelines.getAllValues().get(1), pipelines.getAllValues().get(0));
                }, () -> {
                    aggregateReturns();
                    clearInvocations(mockCollection);
                    executor.groupBy("a.b", BsonDocument.class).toList();
                    executor.groupBy("a.b", Map.class).toList();
                    final ArgumentCaptor<List> pipelines = ArgumentCaptor.forClass(List.class);
                    verify(mockCollection, times(2)).aggregate(pipelines.capture(), eq(Document.class));
                    assertEquals(pipelines.getAllValues().get(1), pipelines.getAllValues().get(0));
                    assertEquals(2, pipelines.getAllValues().get(0).size());
                });
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testMapReduce() {
        final String mapFunction = "function() { emit(this.name, 1); }";
        final String reduceFunction = "function(key, values) { return Array.sum(values); }";
        when(mockCollection.mapReduce(mapFunction, reduceFunction, Document.class)).thenReturn(mock());

        assertNotNull(executor.mapReduce(mapFunction, reduceFunction));
    }

    @SuppressWarnings({ "unchecked", "deprecation" })
    @Test
    public void testMapReduceWithDocumentAssignableRowTypeReturnsRawDocuments() {
        final MapReduceIterable<Document> mapReduceIterable = mock(MapReduceIterable.class);
        final MongoCursor<Document> cursor = mock(MongoCursor.class);
        final Document row = new Document("_id", "sales").append("value", 2).append("extra", "x");

        when(mockCollection.mapReduce(any(String.class), any(String.class), eq(Document.class))).thenReturn(mapReduceIterable);
        when(mapReduceIterable.iterator()).thenReturn(cursor);
        when(cursor.hasNext()).thenReturn(true, false);
        when(cursor.next()).thenReturn(row);

        final List<Map> rows = executor.mapReduce("function() { emit(this.name, 1); }", "function(k, v) { return Array.sum(v); }", Map.class).toList();

        assertEquals(1, rows.size());
        assertSame(row, rows.get(0));
    }

    @Test
    @SuppressWarnings({ "deprecation", "unchecked" })
    public void testDocumentMapReduceKeepsOriginalDriverRows() {
        final MapReduceIterable<Document> result = mock(MapReduceIterable.class);
        when(mockCollection.mapReduce("map", "reduce", Document.class)).thenReturn(result);
        when(result.iterator()).thenReturn(mockCursor);
        when(mockCursor.hasNext()).thenReturn(true, false);
        final Document row = new Document("_id", "Paris").append("value", 7);
        when(mockCursor.next()).thenReturn(row);

        try (var rows = executor.mapReduce("map", "reduce", Bson.class)) {
            assertSame(row, rows.toList().getFirst());
        }
        verify(mockCursor).close();
    }

    @Test
    @SuppressWarnings({ "deprecation", "unchecked" })
    public void testTypedMapReduceConvertsValueColumnAndIgnoresGroupKey() {
        final MapReduceIterable<Document> result = mock(MapReduceIterable.class);
        when(mockCollection.mapReduce("map", "reduce", Document.class)).thenReturn(result);
        when(result.iterator()).thenReturn(mockCursor);
        when(mockCursor.hasNext()).thenReturn(true, false);
        when(mockCursor.next()).thenReturn(new Document("_id", "Paris").append("value", 7));

        try (var rows = executor.mapReduce("map", "reduce", Long.class)) {
            assertEquals(List.of(7L), rows.toList());
        }
        verify(mockCursor).close();
    }

    // ---- Interrupt-safe cursor close across every streaming operation ----

    @SuppressWarnings({ "unchecked", "deprecation" })
    @Test
    public void testStreamsCloseTheirCursorWithInterruptStatusCleared() {
        final List<InterruptRecordingCursor<?>> opened = new ArrayList<>();
        final List<Document> docs = Arrays.asList(new Document("_id", 1).append("name", "a"), new Document("_id", 2).append("name", "b"));
        final Answer<MongoCursor<?>> openDocs = invocation -> {
            final InterruptRecordingCursor<Document> cursor = new InterruptRecordingCursor<>(docs);
            opened.add(cursor);
            return cursor;
        };
        final Answer<MongoCursor<?>> openValues = invocation -> {
            final InterruptRecordingCursor<Integer> cursor = new InterruptRecordingCursor<>(Arrays.asList(1, 2));
            opened.add(cursor);
            return cursor;
        };

        final FindIterable<Document> allIterable = mock(FindIterable.class);
        final DistinctIterable<Integer> distinctIterable = mock(DistinctIterable.class);
        final AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
        final MapReduceIterable<Document> mapReduceIterable = mock(MapReduceIterable.class);

        when(mockCollection.find()).thenReturn(allIterable);
        doAnswer(openDocs).when(allIterable).iterator();
        doAnswer(openDocs).when(mockFindIterable).iterator();
        when(mockCollection.distinct(eq("n"), eq(Integer.class))).thenReturn(distinctIterable);
        when(mockCollection.distinct(eq("n"), any(Bson.class), eq(Integer.class))).thenReturn(distinctIterable);
        doAnswer(openValues).when(distinctIterable).iterator();
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(aggregateIterable);
        doAnswer(openDocs).when(aggregateIterable).iterator();
        when(mockCollection.mapReduce(any(String.class), any(String.class), eq(Document.class))).thenReturn(mapReduceIterable);
        doAnswer(openDocs).when(mapReduceIterable).iterator();

        final Bson filter = new Document();
        final Bson projection = new Document("name", 1);
        final List<String> names = Arrays.asList("name");

        assertAll(closesCursorUninterrupted("stream()", opened, () -> executor.stream()),
                closesCursorUninterrupted("stream(Map)", opened, () -> executor.stream(Map.class)),
                closesCursorUninterrupted("stream(filter)", opened, () -> executor.stream(filter)),
                closesCursorUninterrupted("stream(filter, Map)", opened, () -> executor.stream(filter, Map.class)),
                closesCursorUninterrupted("stream(names, filter, sort, 0, 10, Document)", opened,
                        () -> executor.stream(names, filter, null, 0, 10, Document.class)),
                closesCursorUninterrupted("stream(names, filter, String)", opened, () -> executor.stream(names, filter, String.class)),
                closesCursorUninterrupted("stream(projection, filter, sort, Document)", opened,
                        () -> executor.stream(projection, filter, null, Document.class)),
                closesCursorUninterrupted("stream(projection, filter, sort, 0, 10, Map)", opened,
                        () -> executor.stream(projection, filter, null, 0, 10, Map.class)),
                closesCursorUninterrupted("distinct(n)", opened, () -> executor.distinct("n", Integer.class)),
                closesCursorUninterrupted("distinct(n, filter)", opened, () -> executor.distinct("n", filter, Integer.class)),
                closesCursorUninterrupted("aggregate(pipeline)", opened, () -> executor.aggregate(Arrays.asList(new Document("$match", new Document())))),
                closesCursorUninterrupted("groupBy(name)", opened, () -> executor.groupBy("name")),
                closesCursorUninterrupted("groupByAndCount(names, Map)", opened, () -> executor.groupByAndCount(names, Map.class)),
                closesCursorUninterrupted("mapReduce(map, reduce, Map)", opened,
                        () -> executor.mapReduce("function() { emit(this.name, 1); }", "function(k, v) { return Array.sum(v); }", Map.class)));
    }

    // ---- Helpers and fixtures ----

    @SuppressWarnings("unchecked")
    private List<InterruptRecordingCursor<?>> aggregateReturns(final Document... rows) {
        final List<InterruptRecordingCursor<?>> opened = new ArrayList<>();
        final AggregateIterable<Document> iterable = mock(AggregateIterable.class);
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(iterable);
        doAnswer(invocation -> {
            final InterruptRecordingCursor<Document> cursor = new InterruptRecordingCursor<>(Arrays.asList(rows));
            opened.add(cursor);
            return cursor;
        }).when(iterable).iterator();
        return opened;
    }

    private Executable rejectsOnConsumption(final String label, final Supplier<Stream<?>> call, final Document row) {
        return () -> {
            final List<InterruptRecordingCursor<?>> opened = aggregateReturns(row);
            final Stream<?> stream = call.get();
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, stream::toList, label);
            assertTrue(e.getMessage().startsWith("Cannot convert document holding "), label + ": " + e.getMessage());
            assertEquals(1, opened.get(0).closeCount, label + ": cursor closed");
            aggregateReturns();
            assertEquals(Arrays.asList(), call.get().toList(), label + ": an empty result still completes empty");
        };
    }

    private static Executable closesCursorUninterrupted(final String label, final List<InterruptRecordingCursor<?>> opened,
            final Supplier<Stream<?>> streamFactory) {
        return () -> {
            opened.clear();
            final Stream<?> stream = streamFactory.get();
            final Iterator<?> iterator = stream.iterator();
            assertTrue(iterator.hasNext(), label + ": a row");
            iterator.next();

            Thread.currentThread().interrupt();

            try {
                stream.close();
                assertTrue(Thread.currentThread().isInterrupted(), label + ": interrupt status restored");
            } finally {
                Thread.interrupted();
            }

            assertEquals(1, opened.size(), label + ": cursors opened");
            assertEquals(1, opened.get(0).closeCount, label + ": close calls");
            assertFalse(opened.get(0).interruptedAtClose, label + ": cursor closed on an interrupted thread");
        };
    }

    private static final class InterruptRecordingCursor<T> implements MongoCursor<T> {
        private final List<T> rows;
        private int position;
        int closeCount;
        boolean interruptedAtClose;

        InterruptRecordingCursor(final List<T> rows) {
            this.rows = rows;
        }

        @Override
        public void close() {
            closeCount++;
            interruptedAtClose = Thread.currentThread().isInterrupted();
        }

        @Override
        public boolean hasNext() {
            return position < rows.size();
        }

        @Override
        public T next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }

            return rows.get(position++);
        }

        @Override
        public int available() {
            return rows.size() - position;
        }

        @Override
        public T tryNext() {
            return hasNext() ? next() : null;
        }

        @Override
        public ServerCursor getServerCursor() {
            return null;
        }

        @Override
        public ServerAddress getServerAddress() {
            return null;
        }
    }

    private static final class CountingCursor implements MongoCursor<Object> {
        private final AtomicInteger closes;

        CountingCursor(final AtomicInteger closes) {
            this.closes = closes;
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }

        @Override
        public boolean hasNext() {
            return false;
        }

        @Override
        public Object next() {
            throw new NoSuchElementException();
        }

        @Override
        public int available() {
            return 0;
        }

        @Override
        public Object tryNext() {
            return null;
        }

        @Override
        public ServerCursor getServerCursor() {
            return null;
        }

        @Override
        public ServerAddress getServerAddress() {
            return null;
        }
    }
}
