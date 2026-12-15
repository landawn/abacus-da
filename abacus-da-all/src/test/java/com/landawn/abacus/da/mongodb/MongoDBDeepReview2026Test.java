/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.StringWriter;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.codecs.Codec;
import org.bson.codecs.EncoderContext;
import org.bson.conversions.Bson;
import org.bson.json.JsonReader;
import org.bson.json.JsonWriter;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ExceptionUtil;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.BasicDBObject;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.result.UpdateResult;

public class MongoDBDeepReview2026Test extends MongoCollectionExecutorTestSupport {

    @Entity
    public static class AnnotatedMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    public void testNullConstructorValidationAcrossSyncAsyncAndMapper() {
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionExecutor(null, mockAsyncExecutor));
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionExecutor(mockCollection, null));
        assertThrows(IllegalArgumentException.class, () -> new AsyncMongoCollectionExecutor(null, mockAsyncExecutor));
        assertThrows(IllegalArgumentException.class, () -> new AsyncMongoCollectionExecutor(executor, null));
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(executor, null));
    }

    @Test
    public void testSplitPathPreservesEmptySegmentsInSingleValueAndDatasetQueries() {
        final Document docWithTrailingEmptySegment = new Document("_id", 1).append("address", new Document("", "emptyLeaf").append("city", "Paris"))
                .append("", new Document("", "doubleEmptyLeaf"));

        when(mockFindIterable.first()).thenReturn(docWithTrailingEmptySegment);
        assertEquals("emptyLeaf", executor.queryForString("address.", new Document()).orElse(null));
        assertEquals("doubleEmptyLeaf", executor.queryForString(".", new Document()).orElse(null));

        stubFindRows(List.of(docWithTrailingEmptySegment));
        final Dataset ds = executor.query(List.of("address.", "."), new Document(), Map.class);
        assertEquals(1, ds.size());
        assertEquals("emptyLeaf", ds.get(0, 0));
        assertEquals("doubleEmptyLeaf", ds.get(0, 1));
    }

    @Test
    public void testDatasetSingleColumnSingleValueTypeHandlesMissingAndDottedFields() {
        final Binary bin = new Binary(new byte[] { 1, 2, 3 });
        final Document presentRow = new Document("_id", new ObjectId()).append("payload", bin);
        final Document missingRow = new Document("_id", new ObjectId());

        stubFindRows(List.of(presentRow, missingRow));
        final Dataset flatDs = executor.query(List.of("payload"), new Document(), Binary.class);
        assertEquals(2, flatDs.size());
        assertEquals(bin, flatDs.get(0, 0));
        assertNull(flatDs.get(1, 0));

        final Document dottedRow = new Document("_id", new ObjectId()).append("meta", new Document("code", new Code("return 1;")));
        stubFindRows(Arrays.asList(dottedRow, missingRow, null));
        final Dataset dottedDs = executor.query(List.of("meta.code"), new Document(), Code.class);
        assertEquals(3, dottedDs.size());
        assertEquals(new Code("return 1;"), dottedDs.get(0, 0));
        assertNull(dottedDs.get(1, 0));
        assertNull(dottedDs.get(2, 0));

        // As documented, the Bson-projection overload has no selected names and still rejects a BSON value rowType.
        stubFindRows(List.of(presentRow));
        assertThrows(IllegalArgumentException.class, () -> executor.query((Bson) new Document("payload", 1), new Document(), null, 0, 10, Binary.class));
    }

    /**
     * The single-field Dataset branch also covers the classes that pass the row-type check through bean-like accessors without
     * a bean Type (Holder, GregorianCalendar): routed as beans, a document missing the field had its _id converted into the cell.
     */
    @Test
    public void testDatasetSingleColumnBeanLikeSingleValueTypeYieldsNullForMissingField() {
        final Document presentRow = new Document("_id", new ObjectId("507f1f77bcf86cd799439011")).append("a", "x");
        final Document datedRow = new Document("_id", new ObjectId("507f1f77bcf86cd799439013")).append("t", new Date(0L));
        final Document missingRow = new Document("_id", new ObjectId("507f1f77bcf86cd799439012"));

        stubFindRows(List.of(presentRow, missingRow));
        final Dataset holderDs = executor.query(List.of("a"), new Document(), Holder.class);
        assertEquals(List.of("a"), holderDs.columnNames());
        assertEquals("x", ((Holder<?>) holderDs.get(0, 0)).value());
        assertNull(holderDs.get(1, 0));

        stubFindRows(List.of(datedRow, missingRow));
        final Dataset calendarDs = executor.query(List.of("t"), new Document(), GregorianCalendar.class);
        assertEquals(0L, ((GregorianCalendar) calendarDs.get(0, 0)).getTimeInMillis());
        assertNull(calendarDs.get(1, 0));
    }

    @Test
    public void testRepeatedSingleSelectPropNameKeepsScalarExtractionSemantics() {
        final Document missingNameDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439011"));
        final Document nestedDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439012")).append("address", new Document("city", "Tokyo"));

        stubFindRows(List.of(missingNameDoc));
        assertEquals(Collections.singletonList(null), executor.list(List.of("name", "name"), new Document(), String.class));

        stubFindRows(List.of(nestedDoc));
        assertEquals(List.of("Tokyo"), executor.list(List.of("address.city", "address.city"), new Document(), String.class));

        when(mockFindIterable.first()).thenReturn(nestedDoc);
        assertEquals("Tokyo", executor.findFirst(List.of("address.city", "address.city"), new Document(), String.class).orElse(null));
    }

    @Test
    public void testDollarPrefixedFieldSegmentsRejectedInDistinctAndGroupBy() {
        final MongoCollectionMapper<TestEntity> mapper = new MongoCollectionMapper<>(executor, TestEntity.class);

        for (final String badPath : List.of("$status", "$ROOT", "address.$city", "$")) {
            assertThrows(IllegalArgumentException.class, () -> executor.groupBy(badPath));
            assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount(badPath));
            assertThrows(IllegalArgumentException.class, () -> executor.groupBy(List.of("dept", badPath)));
            assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount(List.of("dept", badPath)));
            assertThrows(IllegalArgumentException.class, () -> mapper.distinct(badPath));
            assertThrows(IllegalArgumentException.class, () -> mapper.distinct(badPath, new Document()));
        }
    }

    @Test
    public void testGroupByAndCountValidatesPathSyntaxBeforeCountColumnCollision() {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount(List.of("count."), Map.class));
        assertFalse(ex.getMessage().contains("conflicts with the count column"),
                "Malformed path 'count.' must fail path validation before reporting count-column conflict: " + ex.getMessage());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testMapperDistinctEmbeddedIdvsPlainFieldProjection() {
        final AggregateIterable<Document> mockAgg = mock(AggregateIterable.class);
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAgg);

        final MongoCollectionMapper<TestEntity> mapper = new MongoCollectionMapper<>(executor, TestEntity.class);

        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("name", "Alice")));
        assertEquals("Alice", mapper.distinct("name").toList().get(0).getName());

        final ArgumentCaptor<List<Bson>> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(2, pipelineCaptor.getValue().size());
        // A plain field keeps the plain {_id: 0, name: "$_id"} projection.
        assertEquals(new Document("$project", new Document("_id", 0).append("name", "$_id")), pipelineCaptor.getValue().get(1));

        // Guard (the "_id." shortcut only skips rebuildEmbeddedIdProjection for other fields, so this also holds on the earlier code): a path
        // inside an embedded _id is projected through $mergeObjects, since {_id: 0, "_id.part": ...} is a server-side path collision.
        org.mockito.Mockito.clearInvocations(mockCollection);
        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", new Document("part", "p1"))));
        assertEquals(1, new MongoCollectionMapper<>(executor, Map.class).distinct("_id.part").toList().size());

        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(
                List.of(new Document("$group", new Document("_id", "$_id.part")),
                        new Document("$project", new Document("_id", new Document("$mergeObjects", List.of(new Document("part", "$_id")))))),
                pipelineCaptor.getValue());
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testNullGroupKeyExcludedForSingleValueTypesWithNonNullDefault() {
        final AggregateIterable<Document> mockAgg = mock(AggregateIterable.class);
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAgg);
        final ArgumentCaptor<List<Bson>> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        final Document notNullId = NullGroupKeyStages.nonNullKeyMatch("_id");

        // groupBy(String, Class): readRow turns the {_id: null} group into N.defaultValueOf(rowType), i.e. Optional.empty() /
        // Nullable.empty(), so the null group must be removed server-side like it is for a primitive rowType.
        for (final Class<?> rowType : List.of(com.landawn.abacus.util.u.Optional.class, com.landawn.abacus.util.u.Nullable.class, java.util.Optional.class,
                java.util.OptionalInt.class, int.class)) {
            org.mockito.Mockito.clearInvocations(mockCollection);
            MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", 7)));
            assertEquals(1, executor.groupBy("status", rowType).toList().size(), rowType.getName());
            verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
            assertEquals(List.of(new Document("$group", new Document("_id", "$status")), notNullId), pipelineCaptor.getValue(), rowType.getName());
        }

        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", "active")));
        assertEquals(List.of(com.landawn.abacus.util.u.Optional.of("active")), executor.groupBy("status", com.landawn.abacus.util.u.Optional.class).toList());
        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", "active")));
        assertEquals(List.of(com.landawn.abacus.util.u.Nullable.of("active")), executor.groupBy("status", com.landawn.abacus.util.u.Nullable.class).toList());

        // A plain reference rowType still receives the null group as a null element (no $match stage).
        org.mockito.Mockito.clearInvocations(mockCollection);
        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", "x")));
        executor.groupBy("status", String.class).toList();
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(1, pipelineCaptor.getValue().size());

        // groupBy(Collection, Class) with one dotted field: the $match is on the nested key, before the scalar $project.
        org.mockito.Mockito.clearInvocations(mockCollection);
        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", "Paris")));
        assertEquals(List.of(com.landawn.abacus.util.u.Nullable.of("Paris")),
                executor.groupBy(List.of("address.city"), (Class) com.landawn.abacus.util.u.Nullable.class).toList());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(3, pipelineCaptor.getValue().size());
        assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.address.city"), pipelineCaptor.getValue().get(1));

        // groupBy(Collection, Class) with one plain field (repeated): $match on _id.<field>, then the {status: "$_id.status"} $project.
        org.mockito.Mockito.clearInvocations(mockCollection);
        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("status", "active")));
        assertEquals(List.of(com.landawn.abacus.util.u.Optional.of("active")),
                executor.groupBy(List.of("status", "status"), (Class) com.landawn.abacus.util.u.Optional.class).toList());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(3, pipelineCaptor.getValue().size());
        assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.status"), pipelineCaptor.getValue().get(1));

        // MongoCollectionMapper.distinct follows the same rule.
        for (final Class rowType : List.of(com.landawn.abacus.util.u.Optional.class, com.landawn.abacus.util.u.Nullable.class)) {
            org.mockito.Mockito.clearInvocations(mockCollection);
            MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", "active")));
            final List<?> values = new MongoCollectionMapper<>(executor, rowType).distinct("status").toList();
            assertEquals(1, values.size());
            verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
            assertEquals(List.of(new Document("$group", new Document("_id", "$status")), notNullId), pipelineCaptor.getValue(), rowType.getName());
        }
    }

    // Guard, not a regression test: the empty/_id-only BsonDocument fast-fail and the pre-sized copy are behaviour-preserving
    // refactors (the earlier code threw the same IllegalArgumentException after copying), so this also passes on the earlier code.
    @Test
    public void testBsonDocumentAndBasicDBObjectUpdateNormalizationAndFastFail() {
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(new Document("k", 1), new BsonDocument()));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(new Document("k", 1), new BsonDocument("_id", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(new Document("k", 1), new BasicDBObject()));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(new Document("k", 1), new BasicDBObject("_id", 1)));

        final BsonDocument largeUpdate = new BsonDocument("_id", new BsonInt32(99)).append("f1", new BsonString("v1"))
                .append("f2", new BsonString("v2"))
                .append("f3", new BsonString("v3"))
                .append("f4", new BsonString("v4"))
                .append("f5", new BsonString("v5"));
        final UpdateResult expected = UpdateResult.acknowledged(1L, 1L, null);
        final ArgumentCaptor<Bson> updateCaptor = ArgumentCaptor.forClass(Bson.class);
        when(mockCollection.updateOne(any(Bson.class), updateCaptor.capture())).thenReturn(expected);

        assertSame(expected, executor.updateOne(new Document("k", 1), largeUpdate));
        final Document setWrapper = (Document) updateCaptor.getValue();
        final BsonDocument setPayload = (BsonDocument) setWrapper.get("$set");
        assertFalse(setPayload.containsKey("_id"));
        assertEquals(5, setPayload.size());
        assertEquals(new BsonString("v5"), setPayload.get("f5"));
        assertTrue(largeUpdate.containsKey("_id"), "Caller BsonDocument must not be mutated");
    }

    // Guard, not a regression test: pins the @Entity Map-subclass and plain-Map-row conversions across the MongoDBBase refactor
    // in this change; the behaviour is unchanged, so this also passes on the earlier code.
    @Test
    public void testToEntityAndExtractDataHandleAnnotatedMapAndNonDocumentMaps() {
        final Document src = new Document("_id", "id-1").append("alpha", 42);
        assertThrows(IllegalArgumentException.class, () -> MongoDB.toEntity(src, AnnotatedMap.class));

        stubFindRows(List.of(src));
        final AnnotatedMap entityMap = executor.list(new Document(), AnnotatedMap.class).get(0);
        assertEquals("id-1", entityMap.get("_id"));
        assertEquals(42, entityMap.get("alpha"));

        final Map<String, Object> plainMapRow = new LinkedHashMap<>();
        plainMapRow.put("id", "507f1f77bcf86cd799439011");
        plainMapRow.put("name", "Bob");
        final Dataset beanDs = MongoDB.extractData(List.of("id", "name"), List.of(plainMapRow), TestEntity.class);
        assertEquals(1, beanDs.size());
        assertEquals("Bob", beanDs.get(0, 1));
    }

    // Guard, not a regression test: pins GeneralCodec's BsonValue and empty-Optional encoding (behaviour unchanged; passes on the earlier code).
    @Test
    public void testGeneralCodecHandlesEmptyWrappersAndRawBsonValues() {
        final Codec<Object> objectCodec = MongoDBBase.codecRegistry.get(Object.class);
        assertNotNull(objectCodec);

        final BsonBinary original = new BsonBinary(new byte[] { 9, 8, 7 });
        final StringWriter sw = new StringWriter();
        try (JsonWriter writer = new JsonWriter(sw)) {
            writer.writeStartDocument();
            writer.writeName("v");
            objectCodec.encode(writer, original, EncoderContext.builder().build());
            writer.writeName("n");
            objectCodec.encode(writer, java.util.Optional.empty(), EncoderContext.builder().build());
            writer.writeEndDocument();
        }

        final BsonDocument parsed = BsonDocument.parse(sw.toString());
        assertArrayEquals(new byte[] { 9, 8, 7 }, parsed.getBinary("v").getData());
        assertEquals(BsonNull.VALUE, parsed.get("n"));
    }

    @Test
    public void testAsyncOpenStreamClearsRetainedStreamOnGetAndSwallowsCheckedCloseFailureOnCancel() throws Exception {
        final AsyncExecutor inlineAsync = new AsyncExecutor(Runnable::run);
        final AsyncMongoCollectionExecutor asyncExec = new MongoCollectionExecutor(mockCollection, inlineAsync).async();

        stubFindRows(List.of(new Document("_id", 1).append("name", "Ada")));
        final ContinuableFuture<Stream<Document>> future = asyncExec.stream(new Document());
        try (Stream<Document> stream = future.get(5, TimeUnit.SECONDS)) {
            assertEquals(1, stream.count());
        }

        final Field enclosingField = future.getClass().getDeclaredField("this$0");
        enclosingField.setAccessible(true);
        final Object wrappedFuture = enclosingField.get(future);
        final Field backingField = ContinuableFuture.class.getDeclaredField("future");
        backingField.setAccessible(true);
        final Object closeOnCancel = backingField.get(wrappedFuture);
        final Field streamField = closeOnCancel.getClass().getDeclaredField("stream");
        streamField.setAccessible(true);
        assertNull(streamField.get(closeOnCancel), "CloseOnCancelFuture must release stream reference once get() hands ownership to caller");

        // Also verify closeQuietly swallows a close-handler failure and preserves the interrupt flag. An abacus Stream wraps
        // whatever its close handlers throw (even a sneaky checked IOException) into an unchecked exception, so this half holds
        // with either catch clause.
        final AtomicBoolean closeCalled = new AtomicBoolean();
        final Stream<String> failingStream = Stream.of("x").onClose(() -> {
            closeCalled.set(true);
            throw ExceptionUtil.toRuntimeException(new IOException("checked-close"), false);
        });
        final var closeQuietly = closeOnCancel.getClass().getDeclaredMethod("closeQuietly", Stream.class);
        closeQuietly.setAccessible(true);
        Thread.currentThread().interrupt();
        try {
            closeQuietly.invoke(null, failingStream);
            assertTrue(closeCalled.get());
            assertTrue(Thread.currentThread().isInterrupted(), "Interrupt status must be restored after closeQuietly");
        } finally {
            Thread.interrupted();
        }

        // A Stream whose close() itself throws a raw checked exception (a subclass or proxy can do so undeclared) escaped the
        // former catch (RuntimeException) and made cancel() throw; catch (Exception) swallows it too.
        @SuppressWarnings("unchecked")
        final Stream<String> checkedClosingStream = mock(Stream.class);
        org.mockito.Mockito.doAnswer(invocation -> {
            throw new IOException("raw-checked-close");
        }).when(checkedClosingStream).close();
        closeQuietly.invoke(null, checkedClosingStream);
        verify(checkedClosingStream).close();
    }

    // Guard, not a regression test: the reactive executor now reuses MongoDBBase.checkResultClass instead of a private copy, and
    // this pins the shared rule (unchanged; passes on the earlier code).
    @Test
    public void testCheckResultClassAcceptsBeansAndMapsAndRejectsScalarsAndPrimitives() {
        MongoDBBase.checkResultClass(Document.class);
        MongoDBBase.checkResultClass(Map.class);
        MongoDBBase.checkResultClass(TestEntity.class);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkResultClass(int.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkResultClass(String.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkResultClass(Date.class));

        try (JsonReader reader = new JsonReader("{\"name\":\"Alice\"}")) {
            final Codec<TestEntity> codec = new MongoDBBase.GeneralCodecRegistry().get(TestEntity.class);
            final TestEntity decoded = codec.decode(reader, org.bson.codecs.DecoderContext.builder().build());
            assertEquals("Alice", decoded.getName());
        }
    }
}
