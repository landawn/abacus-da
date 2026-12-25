package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.util.AsyncExecutor;
import com.mongodb.BasicDBObject;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.DeleteOptions;
import com.mongodb.client.model.FindOneAndDeleteOptions;
import com.mongodb.client.model.FindOneAndReplaceOptions;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.InsertManyOptions;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.model.InsertOneOptions;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.Updates;
import com.mongodb.client.model.WriteModel;
import com.mongodb.client.result.DeleteResult;
import com.mongodb.client.result.InsertManyResult;
import com.mongodb.client.result.InsertOneResult;
import com.mongodb.client.result.UpdateResult;

import reactor.core.publisher.Mono;

public class MongoCollectionMutationTest extends MongoCollectionExecutorTestSupport {

    // ---- insertOne, insertMany ----

    @Test
    public void testInsertOne() {
        final Document doc = new Document("name", "test");
        final InsertOneResult insertResult = mock(InsertOneResult.class);
        when(mockCollection.insertOne(doc)).thenReturn(insertResult);

        final InsertOneResult result = executor.insertOne(doc);
        verify(mockCollection).insertOne(doc);
        assertSame(insertResult, result);
    }

    @Test
    public void testInsertOneWithOptions() {
        final Document doc = new Document("name", "test");
        final InsertOneOptions options = new InsertOneOptions();
        final InsertOneResult insertResult = mock(InsertOneResult.class);
        when(mockCollection.insertOne(doc, options)).thenReturn(insertResult);

        final InsertOneResult result = executor.insertOne(doc, options);
        verify(mockCollection).insertOne(doc, options);
        assertSame(insertResult, result);
    }

    @Test
    public void testInsertMany() {
        final List<Document> docs = Arrays.asList(new Document("id", 1), new Document("id", 2));
        final InsertManyResult insertResult = mock(InsertManyResult.class);
        when(mockCollection.insertMany(anyList())).thenReturn(insertResult);

        final InsertManyResult result = executor.insertMany(docs);
        verify(mockCollection).insertMany(docs);
        assertSame(insertResult, result);
    }

    @Test
    public void testInsertManyWithOptions() {
        final List<Document> docs = Arrays.asList(new Document("id", 1), new Document("id", 2));
        final InsertManyOptions options = new InsertManyOptions();
        final InsertManyResult insertResult = mock(InsertManyResult.class);
        when(mockCollection.insertMany(anyList(), eq(options))).thenReturn(insertResult);

        final InsertManyResult result = executor.insertMany(docs, options);
        verify(mockCollection).insertMany(docs, options);
        assertSame(insertResult, result);
    }

    @Test
    public void testInsertManyWithEntities() {
        final TestEntity e1 = new TestEntity();
        e1.setName("a");
        final TestEntity e2 = new TestEntity();
        e2.setName("b");
        executor.insertMany(Arrays.asList(e1, e2));
        verify(mockCollection).insertMany(anyList());
    }

    @Test
    public void testInsertManyWithSetOfDocuments() {
        final Set<Document> docs = new LinkedHashSet<>();
        docs.add(new Document("a", 1));
        docs.add(new Document("a", 2));
        executor.insertMany(docs);
        verify(mockCollection).insertMany(anyList());
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Test
    public void testInsertManyPreservesDocumentInstancesInHeterogeneousBatch() {
        final Document callerDocument = new Document("name", "document-row");
        final List<Object> rows = Arrays.asList(callerDocument, Map.of("name", "map-row"));
        final InsertManyResult insertResult = mock(InsertManyResult.class);
        final ArgumentCaptor<List> captor = ArgumentCaptor.forClass(List.class);
        when(mockCollection.insertMany(anyList())).thenReturn(insertResult);

        executor.insertMany(rows);

        verify(mockCollection).insertMany(captor.capture());
        assertSame(callerDocument, captor.getValue().get(0));
        assertTrue(captor.getValue().get(1) instanceof Document);
    }

    @Test
    public void testInsertNullElementIsIllegalArgument() {
        final List<Document> docs = Arrays.asList(new Document("id", 1), null);

        assertThrows(IllegalArgumentException.class, () -> executor.insertMany(docs));
        assertThrows(IllegalArgumentException.class, () -> executor.insertMany(docs, new InsertManyOptions()));
        assertThrows(IllegalArgumentException.class, () -> executor.bulkInsert(docs));
        assertThrows(IllegalArgumentException.class, () -> executor.bulkInsert(docs, null));
        verify(mockCollection, never()).insertMany(anyList());
        verify(mockCollection, never()).bulkWrite(anyList());
    }

    // ---- updateOne, updateMany, and update-normalization boundaries ----

    @Test
    public void testUpdateOneWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        final Document update = new Document("name", "updated");
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateOne(any(Bson.class), any(Bson.class))).thenReturn(updateResult);

        assertSame(updateResult, executor.updateOne(objectId, update));
    }

    @Test
    public void testUpdateOneWithFilterAndDocumentAndOptions() {
        final Document filter = new Document("id", 1);
        final Document update = new Document("$set", new Document("a", 1));
        final UpdateOptions opts = new UpdateOptions();
        final UpdateResult ur = mock(UpdateResult.class);
        when(mockCollection.updateOne(any(Bson.class), any(Bson.class), any(UpdateOptions.class))).thenReturn(ur);

        assertSame(ur, executor.updateOne(filter, update, opts));
        verify(mockCollection).updateOne(any(Bson.class), any(Bson.class), eq(opts));
    }

    @Test
    public void testUpdateOneWithFilterAndEntityAndOptions() {
        final Document filter = new Document();
        final TestEntity e = new TestEntity();
        e.setName("x");
        final UpdateOptions opts = new UpdateOptions();
        final UpdateResult ur = mock(UpdateResult.class);
        when(mockCollection.updateOne(any(Bson.class), any(Bson.class), any(UpdateOptions.class))).thenReturn(ur);

        assertSame(ur, executor.updateOne(filter, e, opts));
    }

    @Test
    public void testUpdateOneWithNullUpdateThrowsIAE() {
        final Document filter = new Document("id", 1);
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, (Object) null));
    }

    @Test
    public void testUpdateOneWrapsEntityUpdateInSet() {
        final Document filter = new Document("id", 1);
        final TestEntity entity = new TestEntity();
        entity.setName("x");
        final UpdateResult updateResult = mock(UpdateResult.class);
        final ArgumentCaptor<Bson> updateCaptor = ArgumentCaptor.forClass(Bson.class);
        when(mockCollection.updateOne(any(Bson.class), any(Bson.class))).thenReturn(updateResult);

        executor.updateOne(filter, entity);

        verify(mockCollection).updateOne(any(Bson.class), updateCaptor.capture());
        assertTrue(updateCaptor.getValue() instanceof Document);
        assertTrue(((Document) updateCaptor.getValue()).containsKey("$set"));
    }

    @Test
    public void testUpdateOneDoesNotMutateCallerDocument() {
        final Document filter = new Document("name", "test");
        final ObjectId id = new ObjectId();
        final Document callerUpdate = new Document("_id", id).append("name", "updated");
        final UpdateResult updateResult = mock(UpdateResult.class);
        final ArgumentCaptor<Bson> updateCaptor = ArgumentCaptor.forClass(Bson.class);
        when(mockCollection.updateOne(any(Bson.class), any(Bson.class))).thenReturn(updateResult);

        executor.updateOne(filter, callerUpdate);

        assertEquals(id, callerUpdate.get("_id"));
        assertEquals(2, callerUpdate.size());
        verify(mockCollection).updateOne(any(Bson.class), updateCaptor.capture());
        final Document sent = (Document) updateCaptor.getValue();
        final Document setPayload = (Document) sent.get("$set");
        assertFalse(setPayload.containsKey("_id"));
        assertEquals("updated", setPayload.get("name"));
    }

    @Test
    public void testUpdateOneWithMapPayloadStripsIdFromSet() {
        final Document filter = new Document("status", "active");
        final Map<String, Object> update = new HashMap<>();
        update.put("_id", new ObjectId());
        update.put("name", "bob");
        final UpdateResult updateResult = mock(UpdateResult.class);
        final ArgumentCaptor<Bson> updateCaptor = ArgumentCaptor.forClass(Bson.class);
        when(mockCollection.updateOne(any(Bson.class), any(Bson.class))).thenReturn(updateResult);

        executor.updateOne(filter, update);

        verify(mockCollection).updateOne(any(Bson.class), updateCaptor.capture());
        final Document captured = (Document) updateCaptor.getValue();
        assertTrue(captured.containsKey("$set"));
        final Document setDoc = (Document) captured.get("$set");
        assertFalse(setDoc.containsKey("_id"));
        assertEquals("bob", setDoc.get("name"));
    }

    @Test
    public void testUpdateOneWithEmptyMapPayloadThrowsIAE() {
        final Document filter = new Document("status", "active");

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, new HashMap<>()));

        assertTrue(ex.getMessage().contains("empty"));
        verify(mockCollection, never()).updateOne(any(Bson.class), any(Bson.class));
    }

    @Test
    public void testUpdateOneWithDriverBuiltBsonNotWrappedInSet() {
        final Document filter = new Document("name", "test");
        final Bson update = Updates.set("verified", true);
        final UpdateResult updateResult = mock(UpdateResult.class);
        final ArgumentCaptor<Bson> updateCaptor = ArgumentCaptor.forClass(Bson.class);
        when(mockCollection.updateOne(any(Bson.class), any(Bson.class))).thenReturn(updateResult);

        assertSame(updateResult, executor.updateOne(filter, update));

        verify(mockCollection).updateOne(any(Bson.class), updateCaptor.capture());
        assertSame(update, updateCaptor.getValue());
        assertFalse(updateCaptor.getValue() instanceof Document);
    }

    @Test
    public void testPlainBsonDocumentIsWrappedWithoutMutatingCaller() {
        final Bson filter = new Document("id", 1);
        final BsonDocument callerUpdate = new BsonDocument("_id", new BsonInt32(1)).append("status", new BsonString("active"));
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateOne(eq(filter), any(Bson.class))).thenReturn(updateResult);

        assertSame(updateResult, executor.updateOne(filter, callerUpdate));

        final ArgumentCaptor<Bson> updateCaptor = ArgumentCaptor.forClass(Bson.class);
        verify(mockCollection).updateOne(eq(filter), updateCaptor.capture());
        final Document sent = (Document) updateCaptor.getValue();
        assertEquals(new BsonDocument("status", new BsonString("active")), sent.get("$set"));
        assertNotSame(callerUpdate, sent.get("$set"));
        assertEquals(new BsonDocument("_id", new BsonInt32(1)).append("status", new BsonString("active")), callerUpdate);
    }

    @Test
    public void testPlainRawBsonDocumentIsWrappedWithoutMutatingCaller() {
        final Bson filter = new Document("id", 1);
        final RawBsonDocument callerUpdate = RawBsonDocument.parse("{_id: 1, status: 'active'}");
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateOne(eq(filter), any(Bson.class))).thenReturn(updateResult);

        assertSame(updateResult, executor.updateOne(filter, callerUpdate));

        final ArgumentCaptor<Bson> updateCaptor = ArgumentCaptor.forClass(Bson.class);
        verify(mockCollection).updateOne(eq(filter), updateCaptor.capture());
        final Document sent = (Document) updateCaptor.getValue();
        assertEquals(new BsonDocument("status", new BsonString("active")), sent.get("$set"));
        assertNotSame(callerUpdate, sent.get("$set"));
        assertEquals(RawBsonDocument.parse("{_id: 1, status: 'active'}"), callerUpdate);
    }

    @Test
    public void testOperatorBsonDocumentPassesThrough() {
        final Bson filter = new Document("id", 1);
        final BsonDocument update = new BsonDocument("$set", new BsonDocument("status", new BsonString("active")));
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateOne(filter, update)).thenReturn(updateResult);

        assertSame(updateResult, executor.updateOne(filter, update));
        verify(mockCollection).updateOne(filter, update);
    }

    @Test
    public void testInvalidBsonDocumentUpdatesAreRejectedBeforeDriverCall() {
        final Bson filter = new Document("id", 1);
        final BsonDocument mixed = new BsonDocument("$set", new BsonDocument("name", new BsonString("alice"))).append("status", new BsonString("active"));
        final BsonDocument idOnly = new BsonDocument("_id", new BsonInt32(1));

        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, mixed));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, new BsonDocument()));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, idOnly));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, RawBsonDocument.parse("{_id: 1}")));
        assertEquals(new BsonDocument("_id", new BsonInt32(1)), idOnly);
        verify(mockCollection, never()).updateOne(any(Bson.class), any(Bson.class));
    }

    @Test
    public void testUpdateRejectsMixedOperatorAndOrdinaryFieldsBeforeDriverCall() {
        final Document filter = new Document("active", true);
        final Document invalidUpdate = new Document("$set", new Document("name", "alice")).append("status", "active");
        final BasicDBObject reversedInvalidUpdate = new BasicDBObject("status", "active").append("$set", new BasicDBObject("name", "alice"));

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, invalidUpdate));

        assertTrue(ex.getMessage().contains("cannot mix"));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, reversedInvalidUpdate));
        verify(mockCollection, never()).updateOne(any(Bson.class), any(Bson.class));
    }

    @ParameterizedTest(name = "reactive={0}")
    @ValueSource(booleans = { false, true })
    public void testLegacyDocumentsRemoveImmutableIdsFromACopy(final boolean reactive) {
        final UpdateTarget target = updateTarget(reactive);
        final BasicDBObject source = new BasicDBObject("_id", "original").append("value", 7);
        final BasicDBObject snapshot = new BasicDBObject(source);

        assertSame(target.result(), target.update().apply(source));
        assertEquals(new Document("$set", new BasicDBObject("value", 7)), target.sent().get());
        assertEquals(snapshot, source);
    }

    @ParameterizedTest(name = "reactive={0}")
    @ValueSource(booleans = { false, true })
    public void testCompleteLegacyOperatorUpdatesArePassedThrough(final boolean reactive) {
        final UpdateTarget target = updateTarget(reactive);
        final BasicDBObject source = new BasicDBObject("$inc", new BasicDBObject("value", 1));

        assertSame(target.result(), target.update().apply(source));
        assertSame(source, target.sent().get());
    }

    @ParameterizedTest(name = "reactive={0}")
    @ValueSource(booleans = { false, true })
    public void testIdOnlyAndNullNamedUpdatesFailBeforeWriting(final boolean reactive) {
        final UpdateTarget target = updateTarget(reactive);
        final BasicDBObject idOnly = new BasicDBObject("_id", "original");

        assertThrows(IllegalArgumentException.class, () -> target.update().apply(idOnly));
        assertEquals(new BasicDBObject("_id", "original"), idOnly);
        assertThrows(IllegalArgumentException.class, () -> target.update().apply(new Document(null, 1)));
        assertThrows(IllegalArgumentException.class, () -> target.update().apply(new Document("value", 1).append(null, 2)));
        assertNull(target.sent().get());
    }

    @Test
    public void testUpdateOneWithCollection() {
        final Document filter = new Document("id", 1);
        final List<Document> updates = Arrays.asList(new Document("$set", new Document("a", 1)));
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateOne(any(Bson.class), anyList())).thenReturn(updateResult);

        assertSame(updateResult, executor.updateOne(filter, updates));
    }

    @Test
    public void testUpdateOneWithCollectionAndOptions() {
        final Document filter = new Document("id", 1);
        final List<Document> updates = Arrays.asList(new Document("$set", new Document("a", 1)));
        final UpdateOptions options = new UpdateOptions();
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateOne(any(Bson.class), anyList(), any(UpdateOptions.class))).thenReturn(updateResult);

        assertSame(updateResult, executor.updateOne(filter, updates, options));
    }

    @Test
    public void testUpdateOneWithCollectionOfEntities() {
        final Document filter = new Document("id", 1);
        final TestEntity e1 = new TestEntity();
        e1.setName("a");
        final TestEntity e2 = new TestEntity();
        e2.setName("b");
        final UpdateResult ur = mock(UpdateResult.class);
        when(mockCollection.updateOne(any(Bson.class), anyList())).thenReturn(ur);

        assertSame(ur, executor.updateOne(filter, Arrays.asList(e1, e2)));
    }

    @Test
    public void testUpdateOneNormalizesPlainBsonDocumentInPipeline() {
        final Document filter = new Document("id", 1);
        final Document plainUpdate = new Document("status", "active");
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateOne(eq(filter), anyList())).thenReturn(updateResult);

        assertSame(updateResult, executor.updateOne(filter, Arrays.asList(plainUpdate)));

        @SuppressWarnings("rawtypes")
        final ArgumentCaptor<List> updatesCaptor = ArgumentCaptor.forClass(List.class);
        verify(mockCollection).updateOne(eq(filter), updatesCaptor.capture());
        assertEquals(Arrays.asList(new Document("$set", new Document("status", "active"))), updatesCaptor.getValue());
        assertEquals(new Document("status", "active"), plainUpdate, "The caller's update document must remain unchanged");
    }

    @Test
    public void testUpdatePipelinePreservesFieldExpressionsInDriverDocumentsWithoutIds() {
        final BasicDBObject legacy = new BasicDBObject("cost", "$price");
        final RawBsonDocument raw = RawBsonDocument.parse("{total:'$cost'}");
        final List<Bson> stages = MongoCollectionSupport.updatePipeline(List.of(legacy, raw));

        assertEquals(2, stages.size());
        assertSame(legacy, ((Document) stages.getFirst()).get("$set"));
        assertSame(raw, ((Document) stages.getLast()).get("$set"));
        assertEquals(BsonDocument.parse("{'$set':{cost:'$price'}}"), stages.getFirst().toBsonDocument());
        assertEquals(BsonDocument.parse("{'$set':{total:'$cost'}}"), stages.getLast().toBsonDocument());
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    @Test
    public void testPipelineUpdatesWriteConvertedEntityValuesLiterally() {
        final Document filter = new Document("name", "a");
        final BsonDocument expectedEntityStage = BsonDocument.parse("{$set: {note: {$literal: '$other'}, tags: {$literal: ['$x', 'plain']},"
                + " inner: {$literal: {city: '$x'}}, meta: {$literal: {k: '$other'}}}}");
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("_id", "id-1");
        map.put("status", "$other");
        map.put("codes", Arrays.asList("$x", 1));

        final ArgumentCaptor<List> updateOneCaptor = ArgumentCaptor.forClass(List.class);
        final ArgumentCaptor<List> updateManyCaptor = ArgumentCaptor.forClass(List.class);
        final ArgumentCaptor<List> findOneAndUpdateCaptor = ArgumentCaptor.forClass(List.class);

        executor.updateOne(filter, Arrays.asList(pipelineEntity()));
        executor.updateMany(filter, Arrays.asList(map), new UpdateOptions());
        executor.findOneAndUpdate(filter, Collections.singletonList(new Object[] { "note", "$missingField" }), new FindOneAndUpdateOptions(), Document.class);

        verify(mockCollection).updateOne(any(Bson.class), updateOneCaptor.capture());
        verify(mockCollection).updateMany(any(Bson.class), updateManyCaptor.capture(), any(UpdateOptions.class));
        verify(mockCollection).findOneAndUpdate(any(Bson.class), findOneAndUpdateCaptor.capture(), any(FindOneAndUpdateOptions.class));

        assertAll(() -> assertEquals(expectedEntityStage, encoded(updateOneCaptor.getValue().get(0)), "entity stage"),
                () -> assertEquals(BsonDocument.parse("{$set: {status: {$literal: '$other'}, codes: {$literal: ['$x', 1]}}}"),
                        encoded(updateManyCaptor.getValue().get(0)), "map stage (_id stripped)"),
                () -> assertEquals(BsonDocument.parse("{$set: {note: {$literal: '$missingField'}}}"), encoded(findOneAndUpdateCaptor.getValue().get(0)),
                        "name/value array stage"),
                () -> assertEquals("$other", map.get("status"), "caller map unchanged"));
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    @Test
    public void testPipelineUpdatesKeepBsonStagesAsExpressions() {
        final Document filter = new Document("name", "a");
        final Document computedStage = new Document("$set", new Document("total", new Document("$add", Arrays.asList("$a", "$b"))));
        final Document plainDocument = new Document("total", new Document("$add", Arrays.asList("$a", "$b"))).append("_id", 1);
        final Map<String, Object> operatorMap = new LinkedHashMap<>();
        operatorMap.put("$set", new Document("copy", "$a"));

        final ArgumentCaptor<List> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        final ArgumentCaptor<Bson> classicCaptor = ArgumentCaptor.forClass(Bson.class);

        executor.updateOne(filter, Arrays.asList(computedStage, plainDocument, operatorMap));
        executor.updateOne(filter, pipelineEntity());

        verify(mockCollection).updateOne(any(Bson.class), pipelineCaptor.capture());
        verify(mockCollection).updateOne(any(Bson.class), classicCaptor.capture());

        final List<Object> pipeline = pipelineCaptor.getValue();

        assertAll(() -> assertSame(computedStage, pipeline.get(0), "operator Document stage passed as is"),
                () -> assertEquals(BsonDocument.parse("{$set: {total: {$add: ['$a', '$b']}}}"), encoded(pipeline.get(1)),
                        "plain Document stays an expression ($set-wrapped, _id stripped)"),
                () -> assertEquals(BsonDocument.parse("{$set: {copy: '$a'}}"), encoded(pipeline.get(2)), "operator Map stage"),
                () -> assertEquals(BsonDocument.parse("{$set: {note: '$other', tags: ['$x', 'plain'], inner: {city: '$x'}, meta: {k: '$other'}}}"),
                        encoded(classicCaptor.getValue()), "classic single-entity update (already literal) unchanged"));
    }

    @Test
    public void testUpdateMany() {
        final Document filter = new Document("status", "active");
        final Document update = new Document("status", "inactive");
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateMany(any(Bson.class), any(Bson.class))).thenReturn(updateResult);

        assertSame(updateResult, executor.updateMany(filter, update));
    }

    @Test
    public void testUpdateManyWithFilterAndDocumentAndOptions() {
        final Document filter = new Document("id", 1);
        final Document update = new Document("$set", new Document("a", 1));
        final UpdateOptions opts = new UpdateOptions();
        final UpdateResult ur = mock(UpdateResult.class);
        when(mockCollection.updateMany(any(Bson.class), any(Bson.class), any(UpdateOptions.class))).thenReturn(ur);

        assertSame(ur, executor.updateMany(filter, update, opts));
        verify(mockCollection).updateMany(any(Bson.class), any(Bson.class), eq(opts));
    }

    @Test
    public void testUpdateManyWithFilterAndEntityAndOptions() {
        final Document filter = new Document();
        final TestEntity e = new TestEntity();
        e.setName("x");
        final UpdateOptions opts = new UpdateOptions();
        final UpdateResult ur = mock(UpdateResult.class);
        when(mockCollection.updateMany(any(Bson.class), any(Bson.class), any(UpdateOptions.class))).thenReturn(ur);

        assertSame(ur, executor.updateMany(filter, e, opts));
    }

    @Test
    public void testUpdateManyWithNullUpdateThrowsIAE() {
        final Document filter = new Document("id", 1);
        assertThrows(IllegalArgumentException.class, () -> executor.updateMany(filter, (Object) null));
    }

    @Test
    public void testUpdateManyWithEntityPayloadStripsIdFromSet() {
        final Document filter = new Document("status", "active");
        final TestEntity entity = new TestEntity();
        entity.setId("507f1f77bcf86cd799439011");
        entity.setName("alice");
        final UpdateResult updateResult = mock(UpdateResult.class);
        final ArgumentCaptor<Bson> updateCaptor = ArgumentCaptor.forClass(Bson.class);
        when(mockCollection.updateMany(any(Bson.class), any(Bson.class))).thenReturn(updateResult);

        executor.updateMany(filter, entity);

        verify(mockCollection).updateMany(any(Bson.class), updateCaptor.capture());
        final Document captured = (Document) updateCaptor.getValue();
        assertTrue(captured.containsKey("$set"));
        final Document setDoc = (Document) captured.get("$set");
        assertFalse(setDoc.containsKey("_id"));
        assertEquals("alice", setDoc.get("name"));
    }

    @Test
    public void testUpdateManyWithEntityOnlyIdPayloadThrowsIAE() {
        final Document filter = new Document("status", "active");
        final TestEntity entity = new TestEntity();
        entity.setId("507f1f77bcf86cd799439011");

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.updateMany(filter, entity));

        assertTrue(ex.getMessage().contains("empty"));
        verify(mockCollection, never()).updateMany(any(Bson.class), any(Bson.class));
    }

    @Test
    public void testUpdateManyWithCollection() {
        final Document filter = new Document("id", 1);
        final List<Document> updates = Arrays.asList(new Document("$set", new Document("a", 1)));
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateMany(any(Bson.class), anyList())).thenReturn(updateResult);

        assertSame(updateResult, executor.updateMany(filter, updates));
    }

    @Test
    public void testUpdateManyWithSetOfBson() {
        final Document filter = new Document("id", 1);
        final Set<Document> updates = new LinkedHashSet<>();
        updates.add(new Document("$set", new Document("a", 1)));
        final UpdateResult ur = mock(UpdateResult.class);
        when(mockCollection.updateMany(any(Bson.class), anyList())).thenReturn(ur);

        assertSame(ur, executor.updateMany(filter, updates));
    }

    @Test
    public void testUpdateManyWithCollectionAndOptions() {
        final Document filter = new Document("id", 1);
        final List<Document> updates = Arrays.asList(new Document("$set", new Document("a", 1)));
        final UpdateOptions options = new UpdateOptions();
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateMany(any(Bson.class), anyList(), any(UpdateOptions.class))).thenReturn(updateResult);

        assertSame(updateResult, executor.updateMany(filter, updates, options));
    }

    // ---- replaceOne, deleteOne, deleteMany ----

    @Test
    public void testReplaceOne() {
        final String objectId = "507f1f77bcf86cd799439011";
        final Document replacement = new Document("name", "replaced");
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.replaceOne(any(), any())).thenReturn(updateResult);

        assertSame(updateResult, executor.replaceOne(objectId, replacement));
    }

    @Test
    public void testReplaceOneWithFilterAndDocumentAndOptions() {
        final Document filter = new Document("id", 1);
        final Document repl = new Document("name", "x");
        final ReplaceOptions opts = new ReplaceOptions();
        final UpdateResult ur = mock(UpdateResult.class);
        when(mockCollection.replaceOne(any(Bson.class), any(Document.class), any(ReplaceOptions.class))).thenReturn(ur);

        assertSame(ur, executor.replaceOne(filter, repl, opts));
        verify(mockCollection).replaceOne(any(Bson.class), any(Document.class), eq(opts));
    }

    @Test
    public void testReplaceOneWithNullReplacementThrowsIAE() {
        final Document filter = new Document("id", 1);
        assertThrows(IllegalArgumentException.class, () -> executor.replaceOne(filter, (Object) null));
    }

    @Test
    public void testDeleteOne() {
        final String objectId = "507f1f77bcf86cd799439011";
        final DeleteResult deleteResult = mock(DeleteResult.class);
        when(mockCollection.deleteOne(any())).thenReturn(deleteResult);

        assertSame(deleteResult, executor.deleteOne(objectId));
    }

    @Test
    public void testDeleteOneWithFilterAndOptions() {
        final Document filter = new Document("status", "x");
        final DeleteOptions options = new DeleteOptions();
        final DeleteResult deleteResult = mock(DeleteResult.class);
        when(mockCollection.deleteOne(any(Bson.class), any(DeleteOptions.class))).thenReturn(deleteResult);

        assertSame(deleteResult, executor.deleteOne(filter, options));
    }

    @Test
    public void testDeleteOneWithNullOptionsUsesDefaultOverload() {
        final Document filter = new Document("status", "x");
        final DeleteResult deleteResult = mock(DeleteResult.class);
        when(mockCollection.deleteOne(filter)).thenReturn(deleteResult);

        assertSame(deleteResult, executor.deleteOne(filter, (DeleteOptions) null));
        verify(mockCollection).deleteOne(filter);
        verify(mockCollection, times(0)).deleteOne(any(Bson.class), any(DeleteOptions.class));
    }

    @Test
    public void testDeleteMany() {
        final Document filter = new Document("status", "inactive");
        final DeleteResult deleteResult = mock(DeleteResult.class);
        when(mockCollection.deleteMany(filter)).thenReturn(deleteResult);

        assertSame(deleteResult, executor.deleteMany(filter));
    }

    @Test
    public void testDeleteManyWithFilterAndOptions() {
        final Document filter = new Document("status", "x");
        final DeleteOptions options = new DeleteOptions();
        final DeleteResult deleteResult = mock(DeleteResult.class);
        when(mockCollection.deleteMany(any(Bson.class), any(DeleteOptions.class))).thenReturn(deleteResult);

        assertSame(deleteResult, executor.deleteMany(filter, options));
    }

    @Test
    public void testDeleteManyWithNullOptionsUsesDefaultOverload() {
        final Document filter = new Document("status", "x");
        final DeleteResult deleteResult = mock(DeleteResult.class);
        when(mockCollection.deleteMany(filter)).thenReturn(deleteResult);

        assertSame(deleteResult, executor.deleteMany(filter, (DeleteOptions) null));
        verify(mockCollection).deleteMany(filter);
        verify(mockCollection, times(0)).deleteMany(any(Bson.class), any(DeleteOptions.class));
    }

    // ---- bulkInsert, bulkWrite ----

    @Test
    public void testBulkInsert() {
        final List<Document> docs = Arrays.asList(new Document("id", 1), new Document("id", 2));
        final BulkWriteResult bulkWriteResult = mock(BulkWriteResult.class);
        when(bulkWriteResult.getInsertedCount()).thenReturn(2);
        when(mockCollection.bulkWrite(anyList())).thenReturn(bulkWriteResult);

        final BulkWriteResult result = executor.bulkInsert(docs);
        assertSame(bulkWriteResult, result);
        assertEquals(2, result.getInsertedCount());
    }

    @Test
    public void testBulkInsertWithEntities() {
        final TestEntity e1 = new TestEntity();
        e1.setName("a");
        final BulkWriteResult bwr = mock(BulkWriteResult.class);
        when(bwr.getInsertedCount()).thenReturn(1);
        when(mockCollection.bulkWrite(anyList())).thenReturn(bwr);

        final BulkWriteResult result = executor.bulkInsert(Arrays.asList(e1));
        assertSame(bwr, result);
        assertEquals(1, result.getInsertedCount());
    }

    @Test
    public void testBulkInsertWithDocumentsAndOptions() {
        final List<Document> docs = Arrays.asList(new Document("a", 1), new Document("a", 2));
        final BulkWriteResult bwr = mock(BulkWriteResult.class);
        when(bwr.getInsertedCount()).thenReturn(2);
        final BulkWriteOptions opts = new BulkWriteOptions();
        when(mockCollection.bulkWrite(anyList(), any(BulkWriteOptions.class))).thenReturn(bwr);

        final BulkWriteResult result = executor.bulkInsert(docs, opts);
        assertSame(bwr, result);
        assertEquals(2, result.getInsertedCount());
    }

    @Test
    public void testBulkInsertRejectsNullOrEmptyEntities() {
        assertThrows(IllegalArgumentException.class, () -> executor.bulkInsert(null));
        assertThrows(IllegalArgumentException.class, () -> executor.bulkInsert(List.of()));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testBulkWrite() {
        final List<WriteModel<Document>> requests = Arrays.asList(mock(WriteModel.class));
        final BulkWriteResult bulkWriteResult = mock(BulkWriteResult.class);
        when(mockCollection.bulkWrite(requests)).thenReturn(bulkWriteResult);

        assertSame(bulkWriteResult, executor.bulkWrite(requests));
    }

    @Test
    public void testBulkWriteWithRequestsAndOptions() {
        final List<WriteModel<Document>> requests = Arrays.asList(new InsertOneModel<>(new Document("a", 1)));
        final BulkWriteResult bwr = mock(BulkWriteResult.class);
        final BulkWriteOptions opts = new BulkWriteOptions();
        when(mockCollection.bulkWrite(anyList(), any(BulkWriteOptions.class))).thenReturn(bwr);

        assertSame(bwr, executor.bulkWrite(requests, opts));
    }

    @Test
    public void testBulkWriteRejectsNullOrEmptyRequests() {
        assertThrows(IllegalArgumentException.class, () -> executor.bulkWrite(null));
        assertThrows(IllegalArgumentException.class, () -> executor.bulkWrite(List.of()));
    }

    @Test
    public void testNullCollectionElementsAreReportedByArgumentAndIndex() {
        final Document filter = new Document("name", "a");
        final Document doc = new Document("name", "x");

        assertAll(
                () -> assertEquals("'requests' element at index 1 cannot be null",
                        assertThrows(IllegalArgumentException.class, () -> executor.bulkWrite(Arrays.asList(new InsertOneModel<>(doc), null))).getMessage()),
                () -> assertEquals("'entities' element at index 1 cannot be null",
                        assertThrows(IllegalArgumentException.class, () -> executor.bulkInsert(Arrays.asList(doc, null))).getMessage()),
                () -> assertEquals("'objList' element at index 2 cannot be null",
                        assertThrows(IllegalArgumentException.class, () -> executor.insertMany(Arrays.asList(doc, new TestEntity(), null))).getMessage()),
                () -> assertEquals("'objList' element at index 1 cannot be null",
                        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, Arrays.asList(doc, null))).getMessage()),
                () -> assertEquals("'objList' element at index 0 cannot be null",
                        assertThrows(IllegalArgumentException.class, () -> executor.updateMany(filter, Arrays.asList((Object) null))).getMessage()),
                () -> assertEquals("'objList' element at index 1 cannot be null",
                        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(filter, Arrays.asList(doc, null))).getMessage()));

        verify(mockCollection, never()).bulkWrite(anyList());
        verify(mockCollection, never()).insertMany(anyList());
        verify(mockCollection, never()).updateOne(any(Bson.class), anyList());
        verify(mockCollection, never()).updateMany(any(Bson.class), anyList());
        verify(mockCollection, never()).findOneAndUpdate(any(Bson.class), anyList());
    }

    // ---- findOneAndUpdate, findOneAndReplace, findOneAndDelete ----

    @Test
    public void testFindOneAndUpdate() {
        final Document filter = new Document("id", 1);
        final Document update = new Document("name", "updated");
        final Document updatedDoc = new Document("id", 1).append("name", "updated");
        when(mockCollection.findOneAndUpdate(any(Bson.class), any(Bson.class))).thenReturn(updatedDoc);

        assertNotNull(executor.findOneAndUpdate(filter, update));
    }

    @Test
    public void testFindOneAndUpdateWithRowType() {
        final Document filter = new Document("id", 1);
        final Document update = new Document("$set", new Document("a", 1));
        final Document returnedDoc = new Document("a", 1);
        when(mockCollection.findOneAndUpdate(any(Bson.class), any(Bson.class))).thenReturn(returnedDoc);

        assertNotNull(executor.findOneAndUpdate(filter, update, Document.class));
    }

    @Test
    public void testFindOneAndUpdateWithOptions() {
        final Document filter = new Document("id", 1);
        final Document update = new Document("$set", new Document("a", 1));
        final FindOneAndUpdateOptions options = new FindOneAndUpdateOptions();
        final Document returnedDoc = new Document("a", 1);
        when(mockCollection.findOneAndUpdate(any(Bson.class), any(Bson.class), any(FindOneAndUpdateOptions.class))).thenReturn(returnedDoc);

        assertNotNull(executor.findOneAndUpdate(filter, update, options));
        verify(mockCollection).findOneAndUpdate(any(Bson.class), any(Bson.class), eq(options));
    }

    @Test
    public void testFindOneAndUpdateWithOptionsAndRowType() {
        final Document filter = new Document("id", 1);
        final Document update = new Document("$set", new Document("a", 1));
        final FindOneAndUpdateOptions options = new FindOneAndUpdateOptions();
        final Document returnedDoc = new Document("a", 1);
        when(mockCollection.findOneAndUpdate(any(Bson.class), any(Bson.class), any(FindOneAndUpdateOptions.class))).thenReturn(returnedDoc);

        assertNotNull(executor.findOneAndUpdate(filter, update, options, Document.class));
    }

    @Test
    public void testFindOneAndUpdateWithCollection() {
        final Document filter = new Document("id", 1);
        final List<Document> updates = Arrays.asList(new Document("$set", new Document("a", 1)));
        final Document returnedDoc = new Document("a", 1);
        when(mockCollection.findOneAndUpdate(any(Bson.class), anyList())).thenReturn(returnedDoc);

        assertNotNull(executor.findOneAndUpdate(filter, updates));
    }

    @Test
    public void testFindOneAndUpdateWithCollectionAndRowTypeReturnsNullWhenNoDoc() {
        final Document filter = new Document("id", 1);
        final List<Document> updates = Arrays.asList(new Document("$set", new Document("a", 1)));
        when(mockCollection.findOneAndUpdate(any(Bson.class), anyList())).thenReturn(null);

        assertNull(executor.findOneAndUpdate(filter, updates, Document.class));
    }

    @Test
    public void testFindOneAndUpdateWithCollectionAndOptions() {
        final Document filter = new Document("id", 1);
        final List<Document> updates = Arrays.asList(new Document("$set", new Document("a", 1)));
        final FindOneAndUpdateOptions options = new FindOneAndUpdateOptions();
        final Document returnedDoc = new Document("a", 1);
        when(mockCollection.findOneAndUpdate(any(Bson.class), anyList(), any(FindOneAndUpdateOptions.class))).thenReturn(returnedDoc);

        assertNotNull(executor.findOneAndUpdate(filter, updates, options));
    }

    @Test
    public void testFindOneAndUpdateWithCollectionOptionsAndRowType() {
        final Document filter = new Document("id", 1);
        final List<Document> updates = Arrays.asList(new Document("$set", new Document("a", 1)));
        final FindOneAndUpdateOptions options = new FindOneAndUpdateOptions();
        final Document returnedDoc = new Document("a", 1);
        when(mockCollection.findOneAndUpdate(any(Bson.class), anyList(), any(FindOneAndUpdateOptions.class))).thenReturn(returnedDoc);

        assertNotNull(executor.findOneAndUpdate(filter, updates, options, Document.class));
    }

    @Test
    public void testFindOneAndUpdateRejectsNullOrEmptyArguments() {
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(new Document("id", 1), (Object) null));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(new Document("id", 1), List.of()));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(null, List.of(new Document("$set", new Document("a", 1)))));
    }

    @Test
    public void testFindOneAndReplace() {
        final Document filter = new Document("id", 1);
        final Document replacement = new Document("id", 1).append("name", "replaced");
        when(mockCollection.findOneAndReplace(any(), any())).thenReturn(replacement);

        assertNotNull(executor.findOneAndReplace(filter, replacement));
    }

    @Test
    public void testFindOneAndReplaceWithRowType() {
        final Document filter = new Document("id", 1);
        final Document replacement = new Document("name", "x");
        final Document returnedDoc = new Document("name", "x");
        when(mockCollection.findOneAndReplace(any(Bson.class), any(Document.class))).thenReturn(returnedDoc);

        assertNotNull(executor.findOneAndReplace(filter, replacement, Document.class));
    }

    @Test
    public void testFindOneAndReplaceWithOptions() {
        final Document filter = new Document("id", 1);
        final Document replacement = new Document("name", "x");
        final FindOneAndReplaceOptions options = new FindOneAndReplaceOptions();
        final Document returnedDoc = new Document("name", "x");
        when(mockCollection.findOneAndReplace(any(Bson.class), any(Document.class), any(FindOneAndReplaceOptions.class))).thenReturn(returnedDoc);

        assertNotNull(executor.findOneAndReplace(filter, replacement, options));
    }

    @Test
    public void testFindOneAndReplaceWithOptionsAndRowType() {
        final Document filter = new Document("id", 1);
        final Document replacement = new Document("name", "x");
        final FindOneAndReplaceOptions options = new FindOneAndReplaceOptions();
        final Document returnedDoc = new Document("name", "x");
        when(mockCollection.findOneAndReplace(any(Bson.class), any(Document.class), any(FindOneAndReplaceOptions.class))).thenReturn(returnedDoc);

        assertNotNull(executor.findOneAndReplace(filter, replacement, options, Document.class));
    }

    @Test
    public void testFindOneAndReplaceWithNullReplacementThrowsIAE() {
        final Document filter = new Document("id", 1);
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndReplace(filter, (Object) null));
    }

    @Test
    public void testFindOneAndDelete() {
        final Document filter = new Document("id", 1);
        final Document deletedDoc = new Document("id", 1);
        when(mockCollection.findOneAndDelete(filter)).thenReturn(deletedDoc);

        assertNotNull(executor.findOneAndDelete(filter));
    }

    @Test
    public void testFindOneAndDeleteWithRowType() {
        final Document filter = new Document("id", 1);
        final Document returnedDoc = new Document("id", 1);
        when(mockCollection.findOneAndDelete(any(Bson.class))).thenReturn(returnedDoc);

        assertNotNull(executor.findOneAndDelete(filter, Document.class));
    }

    @Test
    public void testFindOneAndDeleteReturnsNullWhenNoDoc() {
        when(mockCollection.findOneAndDelete(any(Bson.class))).thenReturn(null);
        assertNull(executor.findOneAndDelete(new Document(), Document.class));
    }

    @Test
    public void testFindOneAndDeleteWithOptions() {
        final Document filter = new Document("id", 1);
        final FindOneAndDeleteOptions options = new FindOneAndDeleteOptions();
        final Document returnedDoc = new Document("id", 1);
        when(mockCollection.findOneAndDelete(any(Bson.class), any(FindOneAndDeleteOptions.class))).thenReturn(returnedDoc);

        assertNotNull(executor.findOneAndDelete(filter, options));
    }

    @Test
    public void testFindOneAndDeleteWithOptionsAndRowType() {
        final Document filter = new Document("id", 1);
        final FindOneAndDeleteOptions options = new FindOneAndDeleteOptions();
        final Document returnedDoc = new Document("id", 1);
        when(mockCollection.findOneAndDelete(any(Bson.class), any(FindOneAndDeleteOptions.class))).thenReturn(returnedDoc);

        assertNotNull(executor.findOneAndDelete(filter, options, Document.class));
    }

    @Test
    public void testFindOneAndDeleteNullFilterThrows() {
        final FindOneAndDeleteOptions options = new FindOneAndDeleteOptions();

        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete((Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete((Bson) null, options));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete((Bson) null, options, Document.class));

        verify(mockCollection, never()).findOneAndDelete(any(Bson.class));
        verify(mockCollection, never()).findOneAndDelete(any(Bson.class), any(FindOneAndDeleteOptions.class));
    }

    // ---- Helpers and fixtures ----

    @SuppressWarnings("unchecked")
    private static UpdateTarget updateTarget(final boolean reactive) {
        final AtomicReference<Bson> sent = new AtomicReference<>();
        final UpdateResult result = UpdateResult.acknowledged(1, 1L, null);
        final Bson filter = new Document("_id", "original");

        if (reactive) {
            final com.mongodb.reactivestreams.client.MongoCollection<Document> collection = mock(com.mongodb.reactivestreams.client.MongoCollection.class);
            when(collection.updateOne(any(Bson.class), any(Bson.class))).thenAnswer(invocation -> {
                assertSame(filter, invocation.getArgument(0));
                sent.set(invocation.getArgument(1));
                return Mono.just(result);
            });
            final var reactiveExecutor = new com.landawn.abacus.da.mongodb.reactivestreams.MongoDB(mock(com.mongodb.reactivestreams.client.MongoDatabase.class))
                    .collectionExecutor(collection);
            return new UpdateTarget(update -> reactiveExecutor.updateOne(filter, update).block(), sent, result);
        }

        final MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.updateOne(any(Bson.class), any(Bson.class))).thenAnswer(invocation -> {
            assertSame(filter, invocation.getArgument(0));
            sent.set(invocation.getArgument(1));
            return result;
        });
        final MongoCollectionExecutor syncExecutor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        return new UpdateTarget(update -> syncExecutor.updateOne(filter, update), sent, result);
    }

    private record UpdateTarget(Function<Object, UpdateResult> update, AtomicReference<Bson> sent, UpdateResult result) {
    }

    private static PipelineEntity pipelineEntity() {
        final PipelineInner inner = new PipelineInner();
        inner.setCity("$x");
        final Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("k", "$other");
        final PipelineEntity entity = new PipelineEntity();
        entity.setNote("$other");
        entity.setTags(new String[] { "$x", "plain" });
        entity.setInner(inner);
        entity.setMeta(meta);
        return entity;
    }

    private static BsonDocument encoded(final Object stage) {
        return ((Bson) stage).toBsonDocument(BsonDocument.class, MongoDBBase.codecRegistry);
    }

    public static class PipelineInner {
        private String city;

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }
    }

    public static class PipelineEntity {
        private String note;
        private String[] tags;
        private PipelineInner inner;
        private Map<String, Object> meta;

        public String getNote() {
            return note;
        }

        public void setNote(final String note) {
            this.note = note;
        }

        public String[] getTags() {
            return tags;
        }

        public void setTags(final String[] tags) {
            this.tags = tags;
        }

        public PipelineInner getInner() {
            return inner;
        }

        public void setInner(final PipelineInner inner) {
            this.inner = inner;
        }

        public Map<String, Object> getMeta() {
            return meta;
        }

        public void setMeta(final Map<String, Object> meta) {
            this.meta = meta;
        }
    }
}
