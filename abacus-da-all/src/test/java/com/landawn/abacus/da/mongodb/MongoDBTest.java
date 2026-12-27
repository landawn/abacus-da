/*
 * Copyright (C) 2015 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDocumentWriter;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ExceptionUtil;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.BasicDBObject;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.result.UpdateResult;

/**
 * Unit tests for {@link MongoDB} factory methods, codec registry configuration, and executor/mapper contracts.
 */
public class MongoDBTest extends MockitoTestBase {

    @Mock
    private MongoDatabase mockMongoDatabase;

    @Mock
    private MongoCollection<Document> mockCollection;

    @Mock
    private FindIterable<Document> mockFindIterable;

    @Mock
    private MongoCursor<Document> mockCursor;

    @Mock
    private AsyncExecutor mockAsyncExecutor;

    private MongoDB mongoDB;

    private MongoCollectionExecutor executor;

    @BeforeEach
    public void setUp() {
        when(mockMongoDatabase.withCodecRegistry(any())).thenReturn(mockMongoDatabase);
        mongoDB = new MongoDB(mockMongoDatabase);

        executor = new MongoCollectionExecutor(mockCollection, mockAsyncExecutor);
        when(mockCollection.find(any(Bson.class))).thenReturn(mockFindIterable);
        when(mockFindIterable.projection(any())).thenReturn(mockFindIterable);
        when(mockFindIterable.sort(any())).thenReturn(mockFindIterable);
        when(mockFindIterable.skip(anyInt())).thenReturn(mockFindIterable);
        when(mockFindIterable.limit(anyInt())).thenReturn(mockFindIterable);
        when(mockFindIterable.iterator()).thenReturn(mockCursor);
    }

    // ---- Constructors ----

    @Test
    public void testConstructorWithDatabase() {
        final MongoDB db = new MongoDB(mockMongoDatabase);
        assertNotNull(db);
    }

    @Test
    public void testConstructorWithDatabaseAndAsyncExecutor() {
        final MongoDB db = new MongoDB(mockMongoDatabase, mockAsyncExecutor);
        assertNotNull(db);
    }

    @Test
    public void testNullConstructorValidationAcrossSyncAsyncAndMapper() {
        assertThrows(IllegalArgumentException.class, () -> new MongoDB(null));
        assertThrows(IllegalArgumentException.class, () -> new MongoDB(null, mockAsyncExecutor));
        assertThrows(IllegalArgumentException.class, () -> new MongoDB(mockMongoDatabase, null));
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionExecutor(null, mockAsyncExecutor));
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionExecutor(mockCollection, null));
        assertThrows(IllegalArgumentException.class, () -> new AsyncMongoCollectionExecutor(null, mockAsyncExecutor));
        assertThrows(IllegalArgumentException.class, () -> new AsyncMongoCollectionExecutor(executor, null));
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(null, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(executor, null));
    }

    // ---- db() ----

    @Test
    public void testDb() {
        final MongoDatabase result = mongoDB.db();
        assertNotNull(result);
        assertSame(result, mongoDB.db());
    }

    // ---- collection(...) ----

    @Test
    public void testCollectionWithName() {
        final String collectionName = "testCollection";
        when(mockMongoDatabase.getCollection(collectionName)).thenReturn(mockCollection);

        final MongoCollection<Document> result = mongoDB.collection(collectionName);
        assertSame(mockCollection, result);
        verify(mockMongoDatabase).getCollection(collectionName);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCollectionWithNameAndRowType() {
        final String collectionName = "testCollection";
        final MongoCollection<TestEntity> mockTypedCollection = mock(MongoCollection.class);
        when(mockMongoDatabase.getCollection(collectionName, TestEntity.class)).thenReturn(mockTypedCollection);

        final MongoCollection<TestEntity> result = mongoDB.collection(collectionName, TestEntity.class);
        assertSame(mockTypedCollection, result);
        verify(mockMongoDatabase).getCollection(collectionName, TestEntity.class);
    }

    // ---- collectionExecutor(...) ----

    @Test
    public void testCollectionExecutorWithCollectionName() {
        final String collectionName = "testCollection";
        when(mockMongoDatabase.getCollection(collectionName)).thenReturn(mockCollection);

        final MongoCollectionExecutor result = mongoDB.collectionExecutor(collectionName);
        assertNotNull(result);
        verify(mockMongoDatabase).getCollection(collectionName);
    }

    @Test
    public void testCollectionExecutorWithNullCollectionName() {
        assertThrows(IllegalArgumentException.class, () -> mongoDB.collectionExecutor((String) null));
    }

    @Test
    public void testCollectionExecutorWithCollection() {
        final MongoCollectionExecutor result = mongoDB.collectionExecutor(mockCollection);
        assertNotNull(result);
    }

    @Test
    public void testCollectionExecutorWithNullCollection() {
        assertThrows(IllegalArgumentException.class, () -> mongoDB.collectionExecutor((MongoCollection<Document>) null));
    }

    @Test
    public void testSuppliedCollectionIsUsedAsIsWithItsOwnCodecRegistry() {
        assertSame(mockCollection, mongoDB.collectionExecutor(mockCollection).coll());
        assertSame(mockCollection, mongoDB.collectionMapper(mockCollection, TestEntity.class).collectionExecutor().coll());
        verify(mockCollection, never()).withCodecRegistry(any());
    }

    @Test
    public void testFrameworkCodecRegistryEncodesNonByteArraysUnlikeDriverDefault() {
        final ArgumentCaptor<CodecRegistry> registry = ArgumentCaptor.forClass(CodecRegistry.class);
        verify(mockMongoDatabase).withCodecRegistry(registry.capture());

        final EncoderContext ctx = EncoderContext.builder().build();
        final Document withArray = new Document("tags", new String[] { "a", "b" });
        final BsonDocument encoded = new BsonDocument();
        new DocumentCodec(registry.getValue()).encode(new BsonDocumentWriter(encoded), withArray, ctx);
        final DocumentCodec driverDefault = new DocumentCodec(MongoClientSettings.getDefaultCodecRegistry());

        assertAll(() -> assertEquals(new BsonArray(List.of(new BsonString("a"), new BsonString("b"))), encoded.get("tags")),
                () -> assertThrows(CodecConfigurationException.class, () -> driverDefault.encode(new BsonDocumentWriter(new BsonDocument()), withArray, ctx)),
                () -> assertThrows(CodecConfigurationException.class,
                        () -> driverDefault.encode(new BsonDocumentWriter(new BsonDocument()), new Document("child", new TestEntity()), ctx)));
    }

    // ---- collectionMapper(...) ----

    @Test
    public void testCollectionMapperWithRowType() {
        when(mockMongoDatabase.getCollection("TestEntity")).thenReturn(mockCollection);

        final MongoCollectionMapper<TestEntity> result = mongoDB.collectionMapper(TestEntity.class);
        assertNotNull(result);
    }

    @Test
    public void testCollectionMapperWithCollectionNameAndRowType() {
        final String collectionName = "customCollection";
        when(mockMongoDatabase.getCollection(collectionName)).thenReturn(mockCollection);

        final MongoCollectionMapper<TestEntity> result = mongoDB.collectionMapper(collectionName, TestEntity.class);
        assertNotNull(result);
        verify(mockMongoDatabase).getCollection(collectionName);
    }

    @Test
    public void testCollectionMapperWithNullRowType() {
        assertThrows(IllegalArgumentException.class, () -> mongoDB.collectionMapper("collection", null));
        assertThrows(IllegalArgumentException.class, () -> mongoDB.collectionMapper(mockCollection, null));
    }

    @Test
    public void testCollectionMapperWithCollectionAndRowType() {
        final MongoCollectionMapper<TestEntity> result = mongoDB.collectionMapper(mockCollection, TestEntity.class);
        assertNotNull(result);
    }

    @Test
    public void testCollectionMapperWithNullCollection() {
        assertThrows(IllegalArgumentException.class, () -> mongoDB.collectionMapper((MongoCollection<Document>) null, TestEntity.class));
    }

    // ---- Executor, async, and mapper integration contracts ----

    @Test
    public void testSplitPathPreservesEmptySegmentsInSingleValueAndDatasetQueries() {
        final Document docWithTrailingEmptySegment = new Document("_id", 1).append("address", new Document("", "emptyLeaf").append("city", "Paris"))
                .append("", new Document("", "doubleEmptyLeaf"));

        when(mockFindIterable.first()).thenReturn(docWithTrailingEmptySegment);
        assertEquals("emptyLeaf", executor.queryForString("address.", new Document()).orElse(null));
        assertEquals("doubleEmptyLeaf", executor.queryForString(".", new Document()).orElse(null));

        MongoIterableStubs.stubRows(mockFindIterable, List.of(docWithTrailingEmptySegment));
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

        MongoIterableStubs.stubRows(mockFindIterable, List.of(presentRow, missingRow));
        final Dataset flatDs = executor.query(List.of("payload"), new Document(), Binary.class);
        assertEquals(2, flatDs.size());
        assertEquals(bin, flatDs.get(0, 0));
        assertNull(flatDs.get(1, 0));

        final Document dottedRow = new Document("_id", new ObjectId()).append("meta", new Document("code", new Code("return 1;")));
        MongoIterableStubs.stubRows(mockFindIterable, Arrays.asList(dottedRow, missingRow, null));
        final Dataset dottedDs = executor.query(List.of("meta.code"), new Document(), Code.class);
        assertEquals(3, dottedDs.size());
        assertEquals(new Code("return 1;"), dottedDs.get(0, 0));
        assertNull(dottedDs.get(1, 0));
        assertNull(dottedDs.get(2, 0));

        MongoIterableStubs.stubRows(mockFindIterable, List.of(presentRow));
        assertThrows(IllegalArgumentException.class, () -> executor.query(new Document("payload", 1), new Document(), null, 0, 10, Binary.class));
    }

    @Test
    public void testDatasetSingleColumnBeanLikeSingleValueTypeYieldsNullForMissingField() {
        final Document presentRow = new Document("_id", new ObjectId("507f1f77bcf86cd799439011")).append("a", "x");
        final Document datedRow = new Document("_id", new ObjectId("507f1f77bcf86cd799439013")).append("t", new Date(0L));
        final Document missingRow = new Document("_id", new ObjectId("507f1f77bcf86cd799439012"));

        MongoIterableStubs.stubRows(mockFindIterable, List.of(presentRow, missingRow));
        final Dataset holderDs = executor.query(List.of("a"), new Document(), Holder.class);
        assertEquals(List.of("a"), holderDs.columnNames());
        assertEquals("x", ((Holder<?>) holderDs.get(0, 0)).value());
        assertNull(holderDs.get(1, 0));

        MongoIterableStubs.stubRows(mockFindIterable, List.of(datedRow, missingRow));
        final Dataset calendarDs = executor.query(List.of("t"), new Document(), GregorianCalendar.class);
        assertEquals(0L, ((GregorianCalendar) calendarDs.get(0, 0)).getTimeInMillis());
        assertNull(calendarDs.get(1, 0));
    }

    @Test
    public void testRepeatedSingleSelectPropNameKeepsScalarExtractionSemantics() {
        final Document missingNameDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439011"));
        final Document nestedDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439012")).append("address", new Document("city", "Tokyo"));

        MongoIterableStubs.stubRows(mockFindIterable, List.of(missingNameDoc));
        assertEquals(Collections.singletonList(null), executor.list(List.of("name", "name"), new Document(), String.class));

        MongoIterableStubs.stubRows(mockFindIterable, List.of(nestedDoc));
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
    public void testMapperDistinctEmbeddedIdVsPlainFieldProjection() {
        final AggregateIterable<Document> mockAgg = mock(AggregateIterable.class);
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAgg);

        final MongoCollectionMapper<TestEntity> mapper = new MongoCollectionMapper<>(executor, TestEntity.class);

        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("name", "Alice")));
        assertEquals("Alice", mapper.distinct("name").toList().get(0).getName());

        final ArgumentCaptor<List<Bson>> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(2, pipelineCaptor.getValue().size());
        assertEquals(new Document("$project", new Document("_id", 0).append("name", "$_id")), pipelineCaptor.getValue().get(1));

        clearInvocations(mockCollection);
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

        for (final Class<?> rowType : List.of(com.landawn.abacus.util.u.Optional.class, com.landawn.abacus.util.u.Nullable.class, java.util.Optional.class,
                java.util.OptionalInt.class, int.class)) {
            clearInvocations(mockCollection);
            MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", 7)));
            assertEquals(1, executor.groupBy("status", rowType).toList().size(), rowType.getName());
            verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
            assertEquals(List.of(new Document("$group", new Document("_id", "$status")), notNullId), pipelineCaptor.getValue(), rowType.getName());
        }

        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", "active")));
        assertEquals(List.of(com.landawn.abacus.util.u.Optional.of("active")), executor.groupBy("status", com.landawn.abacus.util.u.Optional.class).toList());
        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", "active")));
        assertEquals(List.of(com.landawn.abacus.util.u.Nullable.of("active")), executor.groupBy("status", com.landawn.abacus.util.u.Nullable.class).toList());

        clearInvocations(mockCollection);
        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", "x")));
        executor.groupBy("status", String.class).toList();
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(1, pipelineCaptor.getValue().size());

        clearInvocations(mockCollection);
        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", "Paris")));
        assertEquals(List.of(com.landawn.abacus.util.u.Nullable.of("Paris")),
                executor.groupBy(List.of("address.city"), (Class) com.landawn.abacus.util.u.Nullable.class).toList());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(3, pipelineCaptor.getValue().size());
        assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.address.city"), pipelineCaptor.getValue().get(1));

        clearInvocations(mockCollection);
        MongoIterableStubs.stubRows(mockAgg, List.of(new Document("status", "active")));
        assertEquals(List.of(com.landawn.abacus.util.u.Optional.of("active")),
                executor.groupBy(List.of("status", "status"), (Class) com.landawn.abacus.util.u.Optional.class).toList());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(3, pipelineCaptor.getValue().size());
        assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.status"), pipelineCaptor.getValue().get(1));

        for (final Class rowType : List.of(com.landawn.abacus.util.u.Optional.class, com.landawn.abacus.util.u.Nullable.class)) {
            clearInvocations(mockCollection);
            MongoIterableStubs.stubRows(mockAgg, List.of(new Document("_id", "active")));
            final List<?> values = new MongoCollectionMapper<>(executor, rowType).distinct("status").toList();
            assertEquals(1, values.size());
            verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
            assertEquals(List.of(new Document("$group", new Document("_id", "$status")), notNullId), pipelineCaptor.getValue(), rowType.getName());
        }
    }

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

    @Test
    public void testExecutorListAndExtractDataHandleAnnotatedMapAndNonDocumentMaps() {
        final Document src = new Document("_id", "id-1").append("alpha", 42);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(src, AnnotatedMap.class));

        MongoIterableStubs.stubRows(mockFindIterable, List.of(src));
        final AnnotatedMap entityMap = executor.list(new Document(), AnnotatedMap.class).get(0);
        assertEquals("id-1", entityMap.get("_id"));
        assertEquals(42, entityMap.get("alpha"));

        final Map<String, Object> plainMapRow = new LinkedHashMap<>();
        plainMapRow.put("id", "507f1f77bcf86cd799439011");
        plainMapRow.put("name", "Bob");
        final Dataset beanDs = MongoDBBase.extractData(List.of("id", "name"), List.of(plainMapRow), TestEntity.class);
        assertEquals(1, beanDs.size());
        assertEquals("Bob", beanDs.get(0, 1));
    }

    @Test
    public void testAsyncOpenStreamClearsRetainedStreamOnGetAndSwallowsCheckedCloseFailureOnCancel() throws Exception {
        final AsyncExecutor inlineAsync = new AsyncExecutor(Runnable::run);
        final AsyncMongoCollectionExecutor asyncExec = new MongoCollectionExecutor(mockCollection, inlineAsync).async();

        MongoIterableStubs.stubRows(mockFindIterable, List.of(new Document("_id", 1).append("name", "Ada")));
        // Capture our cancellation guard at the public wrapping boundary. The continuation returned
        // by thenUse can change its internal representation independently of Mongo's stream ownership.
        final ContinuableFuture<Stream<Document>> future;
        final ArgumentCaptor<Future<Stream<Document>>> guard = ArgumentCaptor.forClass(Future.class);
        try (var wrappers = mockStatic(ContinuableFuture.class, CALLS_REAL_METHODS)) {
            future = asyncExec.stream(new Document());
            wrappers.verify(() -> ContinuableFuture.wrap(guard.capture()));
        }

        final Object closeOnCancel = guard.getValue();
        final Field streamField = closeOnCancel.getClass().getDeclaredField("stream");
        streamField.setAccessible(true);
        final Object retained = streamField.get(closeOnCancel);
        assertNotNull(retained);
        try (Stream<Document> stream = future.get(5, TimeUnit.SECONDS)) {
            assertSame(retained, stream);
            assertNull(streamField.get(closeOnCancel), "CloseOnCancelFuture must release stream reference once get() hands ownership to caller");
            assertEquals(1, stream.count());
        }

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

        @SuppressWarnings("unchecked")
        final Stream<String> checkedClosingStream = mock(Stream.class);
        doAnswer(invocation -> {
            throw new IOException("raw-checked-close");
        }).when(checkedClosingStream).close();
        closeQuietly.invoke(null, checkedClosingStream);
        verify(checkedClosingStream).close();
    }

    // ---- Fixtures ----

    public static class TestEntity {
        private String id;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Entity
    public static class AnnotatedMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }
}
