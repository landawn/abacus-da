/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.reactivestreams.Publisher;

import com.landawn.abacus.da.mongodb.NullGroupKeyStages;
import com.landawn.abacus.da.mongodb.MongoCollectionSupport;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.mongodb.BasicDBObject;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.result.UpdateResult;

import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

@MockitoSettings(strictness = Strictness.LENIENT)
public class ReactiveMongoDBDeepReview2026Test extends MongoCollectionExecutorTestSupport {

    public static class SimpleUser {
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

    @Test
    public void testNullConstructorValidationOnExecutorAndMapper() {
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionExecutor(null));
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(null, SimpleUser.class));
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(executor, null));
    }

    @Test
    public void testSplitPathPreservesEmptySegmentsAcrossQueryForSingleValueListAndDataset() {
        final Bson filter = new Document("active", true);
        final Document doc = new Document("_id", 1).append("address", new Document("", "trailingValue")).append("", new Document("", "dotOnlyValue"));

        stubFindChain(filter);
        stubEmits(mockFindPublisher, doc);
        assertEquals("trailingValue", executor.queryForSingleValue("address.", filter, String.class).block());

        stubFindChain(filter);
        stubEmits(mockFindPublisher, doc);
        assertEquals("dotOnlyValue", executor.queryForSingleValue(".", filter, String.class).block());

        stubFindChain(filter);
        stubEmits(mockFindPublisher, doc);
        assertEquals(List.of("trailingValue"), executor.list(List.of("address."), filter, String.class).collectList().block());

        stubFindChain(filter);
        stubEmits(mockFindPublisher, doc);
        final Dataset ds = executor.query(List.of("address.", "."), filter, Map.class).block();
        assertEquals(1, ds.size());
        assertEquals("trailingValue", ds.get(0, 0));
        assertEquals("dotOnlyValue", ds.get(0, 1));
    }

    @Test
    public void testSingleColumnSingleValueDatasetQueryHandlesMissingAndDottedBsonValueFields() {
        final Bson filter = new Document();
        final Binary bin = new Binary(new byte[] { 4, 5, 6 });
        final Document presentDoc = new Document("_id", new ObjectId()).append("payload", bin);
        final Document missingDoc = new Document("_id", new ObjectId());

        stubFindChain(filter);
        stubEmits(mockFindPublisher, presentDoc, missingDoc);
        final Dataset flatDs = executor.query(List.of("payload"), filter, Binary.class).block();
        assertEquals(2, flatDs.size());
        assertEquals(bin, flatDs.get(0, 0));
        assertNull(flatDs.get(1, 0));

        final Document dottedDoc = new Document("_id", new ObjectId()).append("nested", new Document("script", new Code("x + 1")));
        stubFindChain(filter);
        stubEmits(mockFindPublisher, dottedDoc, missingDoc);
        final Dataset dottedDs = executor.query(List.of("nested.script"), filter, Code.class).block();
        assertEquals(2, dottedDs.size());
        assertEquals(new Code("x + 1"), dottedDs.get(0, 0));
        assertNull(dottedDs.get(1, 0));
    }

    /**
     * The single-field Dataset branch also covers the classes that pass the row-type check through bean-like accessors without
     * a bean Type (Holder, GregorianCalendar): routed as beans, a document missing the field had its _id converted into the cell.
     */
    @Test
    public void testSingleColumnBeanLikeSingleValueDatasetQueryYieldsNullForMissingField() {
        final Bson filter = new Document();
        final Document presentDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439011")).append("a", "x");
        final Document datedDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439013")).append("t", new Date(0L));
        final Document missingDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439012"));

        stubFindChain(filter);
        stubEmits(mockFindPublisher, presentDoc, missingDoc);
        final Dataset holderDs = executor.query(List.of("a"), filter, Holder.class).block();
        assertEquals(List.of("a"), holderDs.columnNames());
        assertEquals("x", ((Holder<?>) holderDs.get(0, 0)).value());
        assertNull(holderDs.get(1, 0));

        stubFindChain(filter);
        stubEmits(mockFindPublisher, datedDoc, missingDoc);
        final Dataset calendarDs = executor.query(List.of("t"), filter, GregorianCalendar.class).block();
        assertEquals(0L, ((GregorianCalendar) calendarDs.get(0, 0)).getTimeInMillis());
        assertNull(calendarDs.get(1, 0));
    }

    @Test
    public void testRepeatedSingleSelectPropNameAndNonListProjectionAndZeroCountShortCircuit() {
        final Bson filter = new Document("k", 1);
        final Document missingFieldDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439011"));
        final Document dottedDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439012")).append("address", new Document("city", "Berlin"));

        stubFindChain(filter);
        stubEmits(mockFindPublisher, missingFieldDoc);
        assertEquals(Collections.emptyList(), executor.list(List.of("name", "name"), filter, String.class).collectList().block());

        final Set<String> setPropNames = new LinkedHashSet<>(List.of("address.city"));
        stubFindChain(filter);
        stubEmits(mockFindPublisher, dottedDoc);
        assertEquals(List.of("Berlin"), executor.list(setPropNames, filter, String.class).collectList().block());

        final Bson emptyResultFilter = MongoCollectionSupport.EMPTY_RESULT_FILTER;
        when(mockCollection.find(emptyResultFilter)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher);
        assertEquals(Collections.emptyList(), executor.list(setPropNames, filter, 0, 0, String.class).collectList().block());
        verify(mockCollection).find(emptyResultFilter);
    }

    // Guard, not a regression test: the earlier code also deferred the null-propName check to row mapping (getPropValueByPath), so the
    // singleFieldScalarMapper refactor keeps this behaviour and the test passes on the earlier code too.
    @Test
    public void testDeferredNullPropNameInToEntityThrowsOnlyWhenMappingNonNullRow() {
        final Bson filter = new Document();
        stubFindChain(filter);
        stubEmits(mockFindPublisher, new Document("_id", 1));

        // Building the cold Flux with a singleton null propName must not throw eagerly at call time.
        final var coldFlux = executor.list(Collections.singletonList(null), filter, String.class);
        StepVerifier.create(coldFlux).expectError(IllegalArgumentException.class).verify();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testMapperDistinctExcludesNullGroupForWrapperContainerTypesAndRejectsDollarPaths() {
        final MongoCollectionMapper<Optional> optionalMapper = new MongoCollectionMapper<>(executor, Optional.class);
        final MongoCollectionMapper<Nullable> nullableMapper = new MongoCollectionMapper<>(executor, Nullable.class);

        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);
        stubEmits(mockAggregatePublisher, new Document("_id", "active"));

        final List<Optional> results = optionalMapper.distinct("status").collectList().block();
        assertEquals(List.of(Optional.of("active")), results);

        final ArgumentCaptor<List<Bson>> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        // Pipeline for Optional must include the null-key $match stage (NullGroupKeyStages.nonNullKeyMatch("_id")) so missing/null fields do not emit Optional.empty().
        assertEquals(2, pipelineCaptor.getValue().size());

        stubEmits(mockAggregatePublisher, new Document("_id", "pending"));
        assertEquals(List.of(Nullable.of("pending")), nullableMapper.distinct("status").collectList().block());

        for (final String badPath : List.of("$status", "$ROOT", "a.$b")) {
            assertThrows(IllegalArgumentException.class, () -> optionalMapper.distinct(badPath));
            assertThrows(IllegalArgumentException.class, () -> executor.groupBy(badPath));
            assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount(badPath));
            assertThrows(IllegalArgumentException.class, () -> executor.groupBy(List.of("ok", badPath)));
            assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount(List.of("ok", badPath)));
        }
    }

    @Test
    public void testGroupByAndCountValidatesPathSyntaxBeforeCountColumnCollision() {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.groupByAndCount(List.of("count."), Map.class));
        assertFalse(ex.getMessage().contains("conflicts with the count column"),
                "Malformed path 'count.' must fail path validation before reporting count-column conflict: " + ex.getMessage());
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testExecutorGroupByExcludesNullGroupForSingleValueTypesWithNonNullDefault() {
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);
        final ArgumentCaptor<List<Bson>> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        final Document notNullId = NullGroupKeyStages.nonNullKeyMatch("_id");

        // readRow turns the {_id: null} group into N.defaultValueOf(rowType); for Optional/Nullable that is a non-null empty
        // holder, which mapNotNull cannot discard, so the null group must be removed server-side (as the mapper's distinct does).
        stubEmits(mockAggregatePublisher, new Document("_id", "active"));
        assertEquals(List.of(Optional.of("active")), executor.groupBy("status", Optional.class).collectList().block());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(List.of(new Document("$group", new Document("_id", "$status")), notNullId), pipelineCaptor.getValue());

        org.mockito.Mockito.clearInvocations(mockCollection);
        stubEmits(mockAggregatePublisher, new Document("_id", "active"));
        assertEquals(List.of(Nullable.of("active")), executor.groupBy("status", Nullable.class).collectList().block());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(List.of(new Document("$group", new Document("_id", "$status")), notNullId), pipelineCaptor.getValue());

        // One dotted field through groupBy(Collection, Class): $match on the nested key before the scalar $project.
        org.mockito.Mockito.clearInvocations(mockCollection);
        stubEmits(mockAggregatePublisher, new Document("_id", "Paris"));
        assertEquals(List.of(Nullable.of("Paris")), executor.groupBy(List.of("address.city"), (Class) Nullable.class).collectList().block());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(3, pipelineCaptor.getValue().size());
        assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.address.city"), pipelineCaptor.getValue().get(1));

        // One plain (repeated) field through groupBy(Collection, Class): $match on _id.<field>, then the {status: "$_id.status"} $project.
        org.mockito.Mockito.clearInvocations(mockCollection);
        stubEmits(mockAggregatePublisher, new Document("status", "active"));
        assertEquals(List.of(Optional.of("active")), executor.groupBy(List.of("status", "status"), (Class) Optional.class).collectList().block());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(3, pipelineCaptor.getValue().size());
        assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.status"), pipelineCaptor.getValue().get(1));

        // A plain reference rowType keeps the single $group stage (its null group maps to null and is dropped by mapNotNull).
        org.mockito.Mockito.clearInvocations(mockCollection);
        stubEmits(mockAggregatePublisher, new Document("_id", "x"));
        assertEquals(List.of("x"), executor.groupBy("status", String.class).collectList().block());
        verify(mockCollection).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(1, pipelineCaptor.getValue().size());
    }

    // Guard, not a regression test: the update fast-fail, the executeBulkWrite split, the toDocument null check and the
    // Document/Object short-circuits are behaviour-preserving refactors (same exceptions and results on the earlier code), so this passes on the earlier code too.
    @Test
    @SuppressWarnings("unchecked")
    public void testUpdateBsonDocumentBulkInsertAndDocumentShortCircuits() {
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(new Document("k", 1), new BsonDocument()));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(new Document("k", 1), new BsonDocument("_id", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(new Document("k", 1), new BasicDBObject()));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(new Document("k", 1), new BasicDBObject("_id", 1)));

        final BsonDocument bsonUpdate = new BsonDocument("_id", new BsonInt32(1)).append("a", new BsonString("1"))
                .append("b", new BsonString("2"))
                .append("c", new BsonString("3"))
                .append("d", new BsonString("4"))
                .append("e", new BsonString("5"));
        final UpdateResult updateResult = UpdateResult.acknowledged(1L, 1L, null);
        final ArgumentCaptor<Bson> captor = ArgumentCaptor.forClass(Bson.class);
        final Publisher<UpdateResult> updatePub = Mono.just(updateResult);
        when(mockCollection.updateOne(any(Bson.class), captor.capture())).thenReturn(updatePub);

        assertSame(updateResult, executor.updateOne(new Document("k", 1), bsonUpdate).block());
        final BsonDocument setDoc = (BsonDocument) ((Document) captor.getValue()).get("$set");
        assertFalse(setDoc.containsKey("_id"));
        assertEquals(5, setDoc.size());
        assertTrue(bsonUpdate.containsKey("_id"));

        final BulkWriteResult bulkResult = mock(BulkWriteResult.class);
        when(mockCollection.bulkWrite(anyList())).thenReturn(Mono.just(bulkResult));
        assertSame(bulkResult, executor.bulkInsert(List.of(new Document("x", 1))).block());

        // Document/Object rowType short-circuits on findOneAnd*, aggregate, and mapReduce must preserve multi-field raw Document.
        final Document rawDoc = new Document("_id", 1).append("a", "v1").append("b", "v2");
        when(mockCollection.findOneAndDelete(any(Bson.class))).thenReturn(Mono.just(rawDoc));
        assertSame(rawDoc, executor.findOneAndDelete(new Document("_id", 1), Object.class).block());

        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);
        stubEmits(mockAggregatePublisher, rawDoc);
        assertSame(rawDoc, executor.aggregate(List.of(new Document("$match", new Document())), Object.class).blockFirst());

        // Batch null check must precede bean property reads.
        final CountingBean bean = new CountingBean();
        assertThrows(IllegalArgumentException.class, () -> executor.insertMany(Arrays.asList(bean, null)));
        assertEquals(0, bean.readCount);
        verify(mockCollection, never()).insertMany(anyList());
    }
}
