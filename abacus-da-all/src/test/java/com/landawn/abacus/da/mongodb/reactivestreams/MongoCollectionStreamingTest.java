package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.quality.Strictness;
import org.reactivestreams.Subscriber;

import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.landawn.abacus.da.mongodb.NullGroupKeyStages;
import com.landawn.abacus.util.u.Nullable;
import com.mongodb.reactivestreams.client.AggregatePublisher;
import com.mongodb.reactivestreams.client.ChangeStreamPublisher;
import com.mongodb.reactivestreams.client.FindPublisher;
import com.mongodb.reactivestreams.client.MongoCollection;

import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

public class MongoCollectionStreamingTest extends MongoCollectionExecutorTestSupport {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    // watch

    @Test
    public void testWatch() {
        when(mockCollection.watch()).thenReturn(mockChangeStreamPublisher);

        final ChangeStreamPublisher<Document> result = executor.watch();

        assertSame(mockChangeStreamPublisher, result);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testWatchWithRowType() {
        final ChangeStreamPublisher<String> mockStringPublisher = mock(ChangeStreamPublisher.class);
        when(mockCollection.watch(String.class)).thenReturn(mockStringPublisher);

        final ChangeStreamPublisher<String> result = executor.watch(String.class);

        assertSame(mockStringPublisher, result);
    }

    @Test
    public void testWatchWithPipeline() {
        final List<Bson> pipeline = Arrays.asList(new Document("$match", new Document("operationType", "insert")));
        when(mockCollection.watch(pipeline)).thenReturn(mockChangeStreamPublisher);

        final ChangeStreamPublisher<Document> result = executor.watch(pipeline);

        assertSame(mockChangeStreamPublisher, result);
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testWatchWithPipelineAndRowType() {
        final List<Bson> pipeline = Arrays.asList(new Document("$match", new Document("operationType", "update")));
        final ChangeStreamPublisher<Map> mockMapPublisher = mock(ChangeStreamPublisher.class);
        when(mockCollection.watch(pipeline, Map.class)).thenReturn(mockMapPublisher);

        final ChangeStreamPublisher<Map> result = executor.watch(pipeline, Map.class);

        assertSame(mockMapPublisher, result);
    }

    // distinct

    @Test
    public void testDistinct() {
        final String fieldName = "category";
        when(mockCollection.distinct(fieldName, String.class)).thenReturn(mockDistinctPublisher);

        final Flux<String> result = executor.distinct(fieldName, String.class);

        assertNotNull(result);
        verify(mockCollection).distinct(fieldName, String.class);
    }

    @Test
    public void testDistinctWithFilter() {
        final String fieldName = "category";
        final Bson filter = new Document("active", true);
        when(mockCollection.distinct(fieldName, filter, String.class)).thenReturn(mockDistinctPublisher);

        final Flux<String> result = executor.distinct(fieldName, filter, String.class);

        assertNotNull(result);
        verify(mockCollection).distinct(fieldName, filter, String.class);
    }

    // aggregate

    @Test
    public void testAggregate() {
        final List<Bson> pipeline = Arrays.asList(new Document("$match", new Document("status", "active")),
                new Document("$group", new Document("_id", "$category")));
        when(mockCollection.aggregate(pipeline, Document.class)).thenReturn(mockAggregatePublisher);

        final Flux<Document> result = executor.aggregate(pipeline);

        assertNotNull(result);
    }

    @Test
    public void testAggregateWithRowType() {
        final List<Bson> pipeline = Arrays.asList(new Document("$match", new Document("status", "active")),
                new Document("$group", new Document("_id", "$category")));
        when(mockCollection.aggregate(pipeline, Document.class)).thenReturn(mockAggregatePublisher);

        final Flux<Document> result = executor.aggregate(pipeline, Document.class);

        assertNotNull(result);
    }

    @Test
    public void testAggregateWithNullRowTypeThrowsIAE() {
        final List<Bson> pipeline = Arrays.asList(new Document("$match", new Document("status", "active")));
        assertThrows(IllegalArgumentException.class, () -> executor.aggregate(pipeline, null));
    }

    @Test
    public void testAggregateWithObjectRowTypeReturnsRawMultiFieldDocument() {
        final List<Bson> pipeline = Arrays.asList(new Document("$match", new Document("status", "active")));
        final Document wideDoc = new Document("_id", new ObjectId()).append("name", "John").append("age", 30);

        when(mockCollection.aggregate(pipeline, Document.class)).thenReturn(mockAggregatePublisher);
        stubEmits(mockAggregatePublisher, wideDoc);

        StepVerifier.create(executor.aggregate(pipeline, Object.class)).expectNext(wideDoc).verifyComplete();
        StepVerifier.create(executor.aggregate(pipeline, Bson.class)).expectNext(wideDoc).verifyComplete();
    }

    @Test
    public void testAggregateSingleValueRowTypeSkipsDocumentsWithoutAValue() {
        final MongoCollectionExecutor exec = executorAggregating(new Document(), new Document("v", null), new Document("_id", 1).append("v", 5));
        final List<Document> pipeline = Arrays.asList(new Document("$project", new Document("v", 1)));

        assertEquals(Arrays.asList(5L), exec.aggregate(pipeline, Long.class).collectList().block());
        assertEquals(Arrays.asList("5"), exec.aggregate(pipeline, String.class).collectList().block());
        assertEquals(Arrays.asList(0L, 5L), exec.aggregate(pipeline, long.class).collectList().block());
    }

    // groupBy & groupByAndCount

    @Test
    public void testGroupByWithFieldName() {
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);

        assertNotNull(executor.groupBy("category"));
    }

    @Test
    public void testGroupByWithFieldNameAndRowType() {
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);

        assertNotNull(executor.groupBy("category", Document.class));
    }

    @Test
    public void testGroupByWithFieldNames() {
        final Collection<String> fieldNames = Arrays.asList("category", "brand");
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);

        assertNotNull(executor.groupBy(fieldNames));
    }

    @Test
    public void testGroupByWithFieldNamesAndRowType() {
        final Collection<String> fieldNames = Arrays.asList("category", "brand");
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);

        assertNotNull(executor.groupBy(fieldNames, Document.class));
    }

    @Test
    public void testGroupByDottedFieldIntoScalarTypeEmitsGroupKeys() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            pipelines.add(invocation.getArgument(0));
            return mockAggregatePublisher;
        });
        doAnswer(invocation -> {
            final Document row = pipelines.get(pipelines.size() - 1).size() == 1 ? new Document("_id", "v1") : new Document("a", new Document("b", "v1"));
            Flux.just(row).subscribe(invocation.<Subscriber<? super Document>> getArgument(0));
            return null;
        }).when(mockAggregatePublisher).subscribe(any());

        StepVerifier.create(executor.groupBy("a.b", String.class)).expectNext("v1").verifyComplete();

        StepVerifier.create(executor.groupBy("a.b", Map.class)).expectNext(new Document("a", new Document("b", "v1"))).verifyComplete();
        assertEquals(2, pipelines.get(pipelines.size() - 1).size());
    }

    @Test
    public void testGroupByAndCountWithFieldName() {
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);

        assertNotNull(executor.groupByAndCount("category"));
    }

    @Test
    public void testGroupByAndCountWithFieldNameAndRowType() {
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);

        assertNotNull(executor.groupByAndCount("category", Document.class));
    }

    @Test
    public void testGroupByAndCountWithFieldNames() {
        final Collection<String> fieldNames = Arrays.asList("category", "brand");
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);

        assertNotNull(executor.groupByAndCount(fieldNames));
    }

    @Test
    public void testGroupByAndCountWithFieldNamesAndRowType() {
        final Collection<String> fieldNames = Arrays.asList("category", "brand");
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);

        assertNotNull(executor.groupByAndCount(fieldNames, Document.class));
    }

    @Test
    public void testGroupByAndCountTypedMapsSingleGroupKey() {
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<?> pipeline = invocation.getArgument(0);
            final Document row = pipeline.size() > 1 ? new Document("department", "sales").append("count", 2) : new Document("_id", "sales").append("count", 2);

            stubEmits(mockAggregatePublisher, row);
            return mockAggregatePublisher;
        });

        StepVerifier.create(executor.groupByAndCount("department", GroupRow.class))
                .expectNextMatches(row -> "sales".equals(row.getDepartment()) && row.getCount() == 2)
                .verifyComplete();
    }

    @Test
    public void testCompositeGroupBuildsNestedKeyDocuments() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final MongoCollectionExecutor exec = pipelineCapturingExecutor(pipeline, List.of());

        exec.groupBy(List.of("address.city", "address.zip", "status", "address.city", "status"));

        final Document key = new Document("address", new Document("city", ifNull("$address.city")).append("zip", ifNull("$address.zip"))).append("status",
                ifNull("$status"));
        assertEquals(List.of(new Document("$group", new Document("_id", key))), pipeline.get());

        exec.groupByAndCount(List.of("address.city", "address.zip", "status"), Map.class);

        assertEquals(List.of(new Document("$group", new Document("_id", key).append("count", new Document("$sum", 1))),
                new Document("$project",
                        new Document("_id", 0).append("address.city", "$_id.address.city")
                                .append("address.zip", "$_id.address.zip")
                                .append("status", "$_id.status")
                                .append("count", 1))),
                pipeline.get());
    }

    @ParameterizedTest
    @MethodSource("malformedOrOverlappingCompositePaths")
    public void testCompositeGroupRejectsMalformedOrOverlappingPaths(final List<String> names) {
        final MongoCollectionExecutor exec = pipelineCapturingExecutor(new AtomicReference<>(), List.of());

        assertThrows(IllegalArgumentException.class, () -> exec.groupBy(names), names.toString());
        assertThrows(IllegalArgumentException.class, () -> exec.groupByAndCount(names, Map.class), names.toString());
    }

    static Stream<List<String>> malformedOrOverlappingCompositePaths() {
        return Stream.of(List.of("address", "address.city"), List.of("address.city", "address"), List.of("address..city"), List.of(".city"),
                List.of("address."), List.of(""), Arrays.asList("address", null));
    }

    @ParameterizedTest
    @ValueSource(strings = { "address..city", ".city", "address.", "_id." })
    @SuppressWarnings("rawtypes")
    public void testSingleFieldGroupAndDistinctRejectMalformedPaths(final String name) {
        final MongoCollectionExecutor exec = pipelineCapturingExecutor(new AtomicReference<>(), List.of());
        final MongoCollectionMapper<Map> mapper = new MongoCollectionMapper<>(exec, Map.class);

        assertThrows(IllegalArgumentException.class, () -> exec.groupBy(name), name);
        assertThrows(IllegalArgumentException.class, () -> exec.groupBy(name, Map.class), name);
        assertThrows(IllegalArgumentException.class, () -> exec.groupBy(name, String.class), name);
        assertThrows(IllegalArgumentException.class, () -> exec.groupByAndCount(name), name);
        assertThrows(IllegalArgumentException.class, () -> exec.groupByAndCount(name, Map.class), name);
        assertThrows(IllegalArgumentException.class, () -> mapper.distinct(name), name);
        assertThrows(IllegalArgumentException.class, () -> mapper.distinct(name, new Document("active", true)), name);
        assertThrows(IllegalArgumentException.class, () -> mapper.groupBy(name), name);
        assertThrows(IllegalArgumentException.class, () -> mapper.groupByAndCount(name), name);
    }

    @ParameterizedTest
    @ValueSource(strings = { "$status", "$ROOT", "a.$b" })
    public void testGroupByAndGroupByAndCountRejectDollarPaths(final String badPath) {
        assertThrows(IllegalArgumentException.class, () -> executor.groupBy(badPath));
        assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount(badPath));
        assertThrows(IllegalArgumentException.class, () -> executor.groupBy(List.of("ok", badPath)));
        assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount(List.of("ok", badPath)));
    }

    @Test
    public void testCountColumnNameHasSingleSource() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        pipelineCapturingExecutor(pipeline, List.of()).groupByAndCount("status", Map.class);
        final String countField = MongoDBBase.GROUP_COUNT_FIELD;
        assertEquals(new Document("$sum", 1), ((Document) pipeline.get().get(0)).get("$group", Document.class).get(countField));
        assertEquals(1, ((Document) pipeline.get().get(1)).get("$project", Document.class).get(countField));
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    @Test
    public void testGroupByAndCountCountFieldRejectedForEveryNonDocumentRowType() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            pipelines.add(invocation.getArgument(0));
            return mockAggregatePublisher;
        });

        for (final Class rowType : Arrays.<Class> asList(Map.class, LinkedHashMap.class, Object.class, Bson.class, CountDocument.class, GroupRow.class,
                Long.class, long.class, String.class)) {
            assertEquals(COUNT_COLUMN_CONFLICT, assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount("count", rowType)).getMessage(),
                    rowType.getName());
            assertEquals(COUNT_COLUMN_CONFLICT,
                    assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount(Arrays.asList("department", "count"), rowType)).getMessage(),
                    rowType.getName());
        }

        assertTrue(pipelines.isEmpty());

        assertNotNull(executor.groupByAndCount("count"));
        assertNotNull(executor.groupByAndCount(Arrays.asList("department", "count")));
        executor.groupByAndCount("count", Document.class);
        executor.groupByAndCount(Arrays.asList("department", "count"), Document.class);
        executor.groupByAndCount("department", Map.class);
        executor.groupBy("count", Map.class);
        executor.groupBy("count", CountDocument.class);
        executor.groupBy(Arrays.asList("department", "count"), Map.class);
        assertEquals(8, pipelines.size());
        assertEquals(new Document("$project", new Document("_id", 0).append("department", "$_id").append("count", 1)), pipelines.get(4).get(1));
    }

    @Test
    public void testCountColumnRejectsNestedOutputPathCollision() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final MongoCollectionExecutor exec = pipelineCapturingExecutor(pipeline, List.of());

        assertThrows(IllegalArgumentException.class, () -> exec.groupByAndCount("count.value", Map.class));
        assertThrows(IllegalArgumentException.class, () -> exec.groupByAndCount(List.of("status", "count.value"), Map.class));

        exec.groupByAndCount("count.value", Document.class);
        assertEquals(List.of(new Document("$group", new Document("_id", "$count.value").append("count", new Document("$sum", 1)))), pipeline.get());

        exec.groupByAndCount(List.of("count"), Document.class);
        assertEquals(List.of(new Document("$group", new Document("_id", new Document("count", ifNull("$count"))).append("count", new Document("$sum", 1)))),
                pipeline.get());

        exec.groupByAndCount("counter.value", Map.class);
        assertEquals("$_id", ((Document) pipeline.get().get(1)).get("$project", Document.class).get("counter.value"));
    }

    @Test
    public void testGroupByAndCountPathSyntaxIsCheckedBeforeCountColumn() {
        for (final List<String> names : List.of(List.of("count."), List.of("a..b", "count"), List.of("count..x"))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount(names, Map.class));
            assertFalse(e.getMessage().contains("conflicts with the count column"), e.getMessage());
            assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(executor, Map.class).groupByAndCount(names));
        }

        assertIaeContains("Group field name 'count' conflicts with the count column", () -> executor.groupByAndCount(List.of("count", "a..b"), Map.class));
        verify(mockCollection, never()).aggregate(anyList());
    }

    @Test
    public void testEmbeddedIdPathGroupingRetainsProjectedValue() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final Document row = new Document("_id", new Document("part", "x"));
        final MongoCollectionExecutor exec = pipelineCapturingExecutor(pipeline, List.of(row));

        assertEquals(List.of(row), exec.groupBy("_id.part", Map.class).collectList().block());
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("part", "$_id")))),
                ((Document) pipeline.get().get(1)).get("$project"));

        exec.groupByAndCount("_id.part", Map.class);
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("part", "$_id")))).append("count", 1),
                ((Document) pipeline.get().get(1)).get("$project"));
    }

    @Test
    public void testEmbeddedIdPathCompositeGroupingAvoidsParentExclusion() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final MongoCollectionExecutor exec = pipelineCapturingExecutor(pipeline, List.of());

        exec.groupBy(List.of("_id.part", "status"), Map.class);
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("part", "$_id._id.part")))).append("status", "$_id.status"),
                ((Document) pipeline.get().get(1)).get("$project"));
    }

    @Test
    public void testEmbeddedIdProjectionRebuildsNestedAndSiblingFields() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final MongoCollectionExecutor exec = pipelineCapturingExecutor(pipeline, List.of());

        exec.groupByAndCount(List.of("_id.nested.part", "_id.nested.other", "status"), Map.class);

        final Document id = new Document("nested", new Document("part", "$_id._id.nested.part").append("other", "$_id._id.nested.other"));
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(id))).append("status", "$_id.status").append("count", 1),
                ((Document) pipeline.get().get(1)).get("$project"));
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testExecutorGroupByExcludesNullGroupForSingleValueTypesWithNonNullDefault() {
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);
        final ArgumentCaptor<List<Bson>> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        final Document notNullId = NullGroupKeyStages.nonNullKeyMatch("_id");

        stubEmits(mockAggregatePublisher, new Document("_id", "active"));
        assertEquals(List.of(com.landawn.abacus.util.u.Optional.of("active")),
                executor.groupBy("status", com.landawn.abacus.util.u.Optional.class).collectList().block());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(List.of(new Document("$group", new Document("_id", "$status")), notNullId), pipelineCaptor.getValue());

        clearInvocations(mockCollection);
        stubEmits(mockAggregatePublisher, new Document("_id", "active"));
        assertEquals(List.of(Nullable.of("active")), executor.groupBy("status", Nullable.class).collectList().block());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(List.of(new Document("$group", new Document("_id", "$status")), notNullId), pipelineCaptor.getValue());

        clearInvocations(mockCollection);
        stubEmits(mockAggregatePublisher, new Document("_id", "Paris"));
        assertEquals(List.of(Nullable.of("Paris")), executor.groupBy(List.of("address.city"), (Class) Nullable.class).collectList().block());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(3, pipelineCaptor.getValue().size());
        assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.address.city"), pipelineCaptor.getValue().get(1));

        clearInvocations(mockCollection);
        stubEmits(mockAggregatePublisher, new Document("status", "active"));
        assertEquals(List.of(com.landawn.abacus.util.u.Optional.of("active")),
                executor.groupBy(List.of("status", "status"), (Class) com.landawn.abacus.util.u.Optional.class).collectList().block());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(3, pipelineCaptor.getValue().size());
        assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.status"), pipelineCaptor.getValue().get(1));

        clearInvocations(mockCollection);
        stubEmits(mockAggregatePublisher, new Document("_id", "x"));
        assertEquals(List.of("x"), executor.groupBy("status", String.class).collectList().block());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(1, pipelineCaptor.getValue().size());
    }

    @Test
    public void testGroupBySingleFieldKeepsArrayKeysHoldingNull() {
        final List<List<? extends Bson>> pipelines = stubGroupOutputs(keyRows());

        assertAllPresent(executor.groupBy("tags", Optional.class));

        assertEquals(List.of(new Document("$group", new Document("_id", "$tags")), NullGroupKeyStages.nonNullKeyMatch("_id")), pipelines.get(0));
    }

    @Test
    public void testGroupByCollectionPlainFieldKeepsArrayKeysHoldingNull() {
        final List<List<? extends Bson>> pipelines = stubGroupOutputs(keyRows("tags"));

        assertAllPresent(executor.groupBy(List.of("tags"), Optional.class));
        assertAllPresent(executor.groupBy(Arrays.asList("tags", "tags"), Optional.class));

        for (final List<? extends Bson> pipeline : pipelines) {
            assertEquals(3, pipeline.size());
            assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.tags"), pipeline.get(1));
        }
    }

    @Test
    public void testGroupByCollectionDottedFieldKeepsArrayKeysHoldingNull() {
        final List<List<? extends Bson>> pipelines = stubGroupOutputs(keyRows("a", "tags"));

        assertAllPresent(executor.groupBy(List.of("a.tags"), Optional.class));

        assertEquals(3, pipelines.get(0).size());
        assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.a.tags"), pipelines.get(0).get(1));
        assertEquals(new Document("$project", new Document("_id", "$_id.a.tags")), pipelines.get(0).get(2));
    }

    @Test
    public void testSingleValueGroupRowsWithEmbeddedIdKeysAreRejected() {
        final Document partCount = new Document("_id", new Document("part", "p1")).append("count", 2);

        assertAll(signalsRejection("groupByAndCount(_id.part, String)", ex -> ex.groupByAndCount("_id.part", String.class), partCount),
                signalsRejection("groupByAndCount(_id.part, Long)", ex -> ex.groupByAndCount("_id.part", Long.class), partCount),
                signalsRejection("groupByAndCount(_id, int)", ex -> ex.groupByAndCount("_id", int.class), new Document("_id", "p1").append("count", 1)),
                signalsRejection("groupByAndCount([_id.part], String)", ex -> ex.groupByAndCount(Arrays.asList("_id.part"), String.class), partCount),
                signalsRejection("groupByAndCount([_id.part, _id.q], int)", ex -> ex.groupByAndCount(Arrays.asList("_id.part", "_id.q"), int.class),
                        new Document("_id", new Document("part", "p1").append("q", 1)).append("count", 1)),
                signalsRejection("groupBy([_id.part, x], String)", ex -> ex.groupBy(Arrays.asList("_id.part", "x"), String.class),
                        new Document("_id", new Document("part", "p1")).append("x", "a")),
                signalsRejection("groupBy([x, _id.part], String)", ex -> ex.groupBy(Arrays.asList("x", "_id.part"), String.class),
                        new Document("x", "a").append("_id", new Document("part", "p1"))),
                signalsRejection("groupBy([_id, x], String)", ex -> ex.groupBy(Arrays.asList("_id", "x"), String.class),
                        new Document("_id", "p1").append("x", "a")));
    }

    @Test
    public void testSingleValueGroupRowsThatStillConvert() {
        final Document partCount = new Document("_id", new Document("part", "p1")).append("count", 2);

        assertAll(
                () -> StepVerifier.create(executorAggregating(new Document("_id", "p1")).groupBy(Arrays.asList("_id.part"), String.class))
                        .expectNext("p1")
                        .verifyComplete(),
                () -> StepVerifier.create(executorAggregating(new Document("_id", "p1")).groupBy("_id.part", String.class)).expectNext("p1").verifyComplete(),
                () -> StepVerifier.create(executorAggregating(new Document("_id", new Document("part", "p1").append("q", 1)))
                        .groupBy(Arrays.asList("_id.part", "_id.q"), String.class)).expectNext("{\"part\": \"p1\", \"q\": 1}").verifyComplete(),
                () -> StepVerifier.create(executorAggregating(partCount).groupByAndCount("_id.part", Map.class)).expectNext(partCount).verifyComplete(),
                () -> StepVerifier.create(executorAggregating(new Document("x", "a").append("count", 1)).groupByAndCount("x", String.class))
                        .expectErrorSatisfies(e -> assertTrue(
                                e instanceof IllegalArgumentException
                                        && e.getMessage().startsWith("Cannot convert document with multiple non-_id fields to single-value type"),
                                "unchanged message without _id paths: " + e))
                        .verify(TIMEOUT));
    }

    // mapReduce

    @Test
    public void testMapReduce() {
        final String mapFunction = "function() { emit(this.category, 1); }";
        final String reduceFunction = "function(key, values) { return Array.sum(values); }";
        when(mockCollection.mapReduce(mapFunction, reduceFunction, Document.class)).thenReturn(mockMapReducePublisher);

        assertNotNull(executor.mapReduce(mapFunction, reduceFunction));
    }

    @Test
    public void testMapReduceWithRowType() {
        final String mapFunction = "function() { emit(this.category, 1); }";
        final String reduceFunction = "function(key, values) { return Array.sum(values); }";
        when(mockCollection.mapReduce(mapFunction, reduceFunction, Document.class)).thenReturn(mockMapReducePublisher);

        assertNotNull(executor.mapReduce(mapFunction, reduceFunction, Document.class));
    }

    @Test
    public void testMapReduceWithNullRowTypeThrowsIAE() {
        assertThrows(IllegalArgumentException.class,
                () -> executor.mapReduce("function() { emit(this.category, 1); }", "function(key, values) { return Array.sum(values); }", null));
    }

    // Backpressure, cancellation & missing-field streaming contracts

    @Test
    @SuppressWarnings("unchecked")
    public void testConvertedReadPassesDemandAndCancellationToTheDriver() {
        final List<Long> demands = new ArrayList<>();
        final AtomicInteger cancels = new AtomicInteger();
        final MongoCollection<Document> collection = mockCollectionReturning(new Document());
        final FindPublisher<Document> rows = collection.find(new Document());
        doAnswer(invocation -> {
            Flux.just(new Document("n", 1), new Document("n", null), new Document("n", 2), new Document("n", "x"), new Document("n", 3))
                    .hide()
                    .doOnRequest(demands::add)
                    .doOnCancel(cancels::incrementAndGet)
                    .subscribe((Subscriber<? super Document>) invocation.getArgument(0));
            return null;
        }).when(rows).subscribe(any());

        final Flux<Integer> values = new MongoCollectionExecutor(collection).list(List.of("n"), new Document(), Integer.class);
        assertEquals(List.of(), demands, "nothing is read before a subscription");

        StepVerifier.create(values, 1).expectNext(1).thenRequest(1).expectNext(2).thenCancel().verify(TIMEOUT);
        assertEquals(List.of(1L, 1L, 1L), demands, "one request per demanded row and one for the skipped null");
        assertEquals(1, cancels.get());

        StepVerifier.create(values).expectNext(1, 2).expectError(NumberFormatException.class).verify(TIMEOUT);
        assertEquals(2, cancels.get(), "a row that cannot be converted cancels the cursor");
    }

    @Test
    public void testSelectedFieldWithoutAValueIsNotEmittedAsADefault() {
        final MongoCollectionExecutor withoutValue = executorReturning(new Document("_id", 7));

        for (final Class<?> rowType : List.of(int.class, Integer.class, Optional.class)) {
            StepVerifier.create(withoutValue.list(List.of("n"), new Document(), rowType)).verifyComplete();
            StepVerifier.create(withoutValue.findFirst(List.of("n"), new Document(), rowType)).verifyComplete();
            StepVerifier.create(new MongoCollectionMapper<>(withoutValue, rowType).list(List.of("n"), new Document())).verifyComplete();
        }

        StepVerifier.create(withoutValue.queryForSingleValue("n", new Document(), int.class)).expectNext(0).verifyComplete();
        StepVerifier.create(withoutValue.queryForSingleValue("a.n", new Document(), Optional.class)).expectNext(Optional.empty()).verifyComplete();
    }

    // Helpers

    private List<List<? extends Bson>> stubGroupOutputs(final List<Document> groupOutputs) {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<? extends Bson> pipeline = invocation.getArgument(0);
            pipelines.add(pipeline);
            stubEmits(mockAggregatePublisher, NullGroupKeyStages.runAfterGroup(pipeline, groupOutputs).toArray(new Document[0]));
            return mockAggregatePublisher;
        });
        return pipelines;
    }

    private static List<Document> keyRows(final String... path) {
        final List<Document> rows = new ArrayList<>();

        for (final Object key : Arrays.asList(Arrays.asList(1, null), Arrays.asList((Object) null), null, List.of(2))) {
            Object value = key;

            for (int i = path.length - 1; i >= 0; i--) {
                value = new Document(path[i], value);
            }

            rows.add(new Document("_id", value));
        }

        return rows;
    }

    private static void assertAllPresent(final Flux<?> results) {
        final List<?> list = results.collectList().block();
        assertEquals(3, list.size(), list.toString());

        for (final Object result : list) {
            assertTrue(((Optional<?>) result).isPresent(), list.toString());
        }
    }

    private static Document ifNull(final String fieldPath) {
        return new Document("$ifNull", Arrays.asList(fieldPath, null));
    }

    @SuppressWarnings("unchecked")
    private static MongoCollectionExecutor pipelineCapturingExecutor(final AtomicReference<List<? extends Bson>> pipeline, final List<Document> rows) {
        final AggregatePublisher<Document> publisher = (AggregatePublisher<Document>) Proxy.newProxyInstance(AggregatePublisher.class.getClassLoader(),
                new Class<?>[] { AggregatePublisher.class }, (proxy, method, args) -> {
                    if (method.getName().equals("subscribe")) {
                        Flux.fromIterable(rows).subscribe((Subscriber<Document>) args[0]);
                        return null;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        final MongoCollection<Document> collection = (MongoCollection<Document>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(),
                new Class<?>[] { MongoCollection.class }, (proxy, method, args) -> {
                    if (method.getName().equals("aggregate")) {
                        pipeline.set((List<? extends Bson>) args[0]);
                        return publisher;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        return new MongoCollectionExecutor(collection);
    }

    @SuppressWarnings("unchecked")
    private static MongoCollectionExecutor executorAggregating(final Document... rows) {
        final org.mockito.MockSettings lenient = Mockito.withSettings().strictness(Strictness.LENIENT);
        final MongoCollection<Document> collection = mock(MongoCollection.class, lenient);
        final AggregatePublisher<Document> publisher = mock(AggregatePublisher.class, lenient);
        when(collection.aggregate(anyList(), eq(Document.class))).thenReturn(publisher);
        stubEmits(publisher, rows);
        return new MongoCollectionExecutor(collection);
    }

    private static Executable signalsRejection(final String label, final Function<MongoCollectionExecutor, Flux<?>> call, final Document row) {
        return () -> {
            final Flux<?> groups = call.apply(executorAggregating(row));

            StepVerifier.create(groups)
                    .expectErrorSatisfies(e -> assertAll(() -> assertEquals(IllegalArgumentException.class, e.getClass(), label),
                            () -> assertTrue(e.getMessage().startsWith("Cannot convert document holding "), label + ": " + e.getMessage())))
                    .verify(TIMEOUT);
            StepVerifier.create(call.apply(executorAggregating())).verifyComplete();
        };
    }
}
