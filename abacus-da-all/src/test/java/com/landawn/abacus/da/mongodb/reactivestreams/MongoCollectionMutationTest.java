package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.reactivestreams.Publisher;

import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.mongodb.BasicDBObject;
import com.mongodb.bulk.BulkWriteResult;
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
import reactor.test.StepVerifier;

public class MongoCollectionMutationTest extends MongoCollectionExecutorTestSupport {

    // insertOne

    @Test
    public void testInsertOne() {
        final Document doc = new Document("name", "test");
        final InsertOneResult insertResult = mock(InsertOneResult.class);
        final Publisher<InsertOneResult> publisher = Mono.just(insertResult);
        when(mockCollection.insertOne(doc)).thenReturn(publisher);

        final Mono<InsertOneResult> result = executor.insertOne(doc);

        StepVerifier.create(result).expectNext(insertResult).verifyComplete();
    }

    @Test
    public void testInsertOneWithOptions() {
        final Document doc = new Document("name", "test");
        final InsertOneOptions options = new InsertOneOptions();
        final InsertOneResult insertResult = mock(InsertOneResult.class);
        final Publisher<InsertOneResult> publisher = Mono.just(insertResult);
        when(mockCollection.insertOne(doc, options)).thenReturn(publisher);

        final Mono<InsertOneResult> result = executor.insertOne(doc, options);

        StepVerifier.create(result).expectNext(insertResult).verifyComplete();
    }

    @Test
    public void testInsertOneWithNonDocumentObject() {
        final Map<String, Object> map = new HashMap<>();
        map.put("name", "test");
        map.put("value", 123);

        final InsertOneResult insertResult = mock(InsertOneResult.class);
        final Publisher<InsertOneResult> publisher = Mono.just(insertResult);
        when(mockCollection.insertOne(any(Document.class))).thenReturn(publisher);

        final Mono<InsertOneResult> result = executor.insertOne(map);

        StepVerifier.create(result).expectNext(insertResult).verifyComplete();
    }

    @Test
    public void testInsertOneConvertsEntityOnceAtCallTimeNotPerSubscription() {
        final CountingBean bean = new CountingBean();
        final InsertOneResult insertResult = mock(InsertOneResult.class);
        when(mockCollection.insertOne(any(Document.class))).thenReturn(Mono.just(insertResult));

        final Mono<InsertOneResult> result = executor.insertOne(bean);

        assertTrue(bean.readCount > 0);
        final int readsAfterBuild = bean.readCount;

        StepVerifier.create(result).expectNext(insertResult).verifyComplete();
        StepVerifier.create(result).expectNext(insertResult).verifyComplete();

        assertEquals(readsAfterBuild, bean.readCount);
        final ArgumentCaptor<Document> captor = ArgumentCaptor.forClass(Document.class);
        verify(mockCollection).insertOne(captor.capture());
        assertEquals("counted", captor.getValue().getString("name"));
    }

    @Test
    public void testInsertOneResubscriptionReissuesInsertWithSameDocument() {
        final Document doc = new Document("name", "dup");
        final InsertOneResult insertResult = mock(InsertOneResult.class);
        final AtomicInteger executions = new AtomicInteger();
        final Publisher<InsertOneResult> publisher = Mono.fromSupplier(() -> {
            executions.incrementAndGet();
            return insertResult;
        });
        when(mockCollection.insertOne(doc)).thenReturn(publisher);

        final Mono<InsertOneResult> result = executor.insertOne(doc);

        verify(mockCollection).insertOne(same(doc));
        assertEquals(0, executions.get());

        StepVerifier.create(result).expectNext(insertResult).verifyComplete();
        StepVerifier.create(result).expectNext(insertResult).verifyComplete();

        assertEquals(2, executions.get());
        verify(mockCollection, times(1)).insertOne(any(Document.class));
    }

    @Test
    public void testInsertOneWithNullObjectThrowsIAESynchronously() {
        assertThrows(IllegalArgumentException.class, () -> executor.insertOne((Object) null));

        verify(mockCollection, never()).insertOne(any(Document.class));
    }

    @Test
    public void testInsertOneWithNullObjectAndOptionsThrowsIAESynchronously() {
        final InsertOneOptions options = new InsertOneOptions();

        assertThrows(IllegalArgumentException.class, () -> executor.insertOne(null, options));

        verify(mockCollection, never()).insertOne(any(Document.class), any(InsertOneOptions.class));
    }

    // insertMany

    @Test
    public void testInsertMany() {
        final List<Document> docs = Arrays.asList(new Document("name", "doc1"), new Document("name", "doc2"));
        final InsertManyResult insertResult = mock(InsertManyResult.class);
        final Publisher<InsertManyResult> publisher = Mono.just(insertResult);
        when(mockCollection.insertMany(docs)).thenReturn(publisher);

        final Mono<InsertManyResult> result = executor.insertMany(docs);

        StepVerifier.create(result).expectNext(insertResult).verifyComplete();
    }

    @Test
    public void testInsertManyWithOptions() {
        final List<Document> docs = Arrays.asList(new Document("name", "doc1"), new Document("name", "doc2"));
        final InsertManyOptions options = new InsertManyOptions();
        final InsertManyResult insertResult = mock(InsertManyResult.class);
        final Publisher<InsertManyResult> publisher = Mono.just(insertResult);
        when(mockCollection.insertMany(docs, options)).thenReturn(publisher);

        final Mono<InsertManyResult> result = executor.insertMany(docs, options);

        StepVerifier.create(result).expectNext(insertResult).verifyComplete();
    }

    @Test
    public void testInsertManyWithAllDocumentsNonListCollection() {
        final Collection<Document> docs = new LinkedHashSet<>(Arrays.asList(new Document("name", "a"), new Document("name", "b")));
        final InsertManyResult insertResult = mock(InsertManyResult.class);
        final Publisher<InsertManyResult> publisher = Mono.just(insertResult);
        when(mockCollection.insertMany(anyList())).thenReturn(publisher);

        final Mono<InsertManyResult> result = executor.insertMany(docs);

        StepVerifier.create(result).expectNext(insertResult).verifyComplete();
    }

    @Test
    public void testInsertManyWithNonDocumentObjects() {
        final List<Map<String, Object>> mapList = new ArrayList<>();
        final Map<String, Object> map1 = new HashMap<>();
        map1.put("name", "test1");
        final Map<String, Object> map2 = new HashMap<>();
        map2.put("name", "test2");
        mapList.add(map1);
        mapList.add(map2);

        final InsertManyResult insertResult = mock(InsertManyResult.class);
        final Publisher<InsertManyResult> publisher = Mono.just(insertResult);
        when(mockCollection.insertMany(anyList())).thenReturn(publisher);

        final Mono<InsertManyResult> result = executor.insertMany(mapList);

        StepVerifier.create(result).expectNext(insertResult).verifyComplete();
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Test
    public void testInsertManyPreservesDocumentInstancesInHeterogeneousBatch() {
        final Document callerDocument = new Document("name", "document-row");
        final List<Object> rows = Arrays.asList(callerDocument, Map.of("name", "map-row"));
        final InsertManyResult insertResult = mock(InsertManyResult.class);
        final ArgumentCaptor<List> captor = ArgumentCaptor.forClass(List.class);
        when(mockCollection.insertMany(anyList())).thenReturn(Mono.just(insertResult));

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
        assertThrows(IllegalArgumentException.class, () -> executor.bulkInsert(docs, new BulkWriteOptions()));
        verify(mockCollection, never()).insertMany(anyList());
        verify(mockCollection, never()).bulkWrite(anyList());
    }

    // updateOne

    @Test
    public void testUpdateOneWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        final Document update = new Document("status", "updated");
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateOne(any(Bson.class), any(Bson.class))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateOne(objectId, update);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateOneWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final Document update = new Document("status", "updated");
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateOne(any(Bson.class), any(Bson.class))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateOne(objectId, update);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateOneWithFilter() {
        final Bson filter = new Document("name", "test");
        final Document update = new Document("status", "updated");
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateOne(eq(filter), any(Bson.class))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateOne(filter, update);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateOneWithFilterAndOptions() {
        final Bson filter = new Document("name", "test");
        final Document update = new Document("status", "updated");
        final UpdateOptions options = new UpdateOptions();
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateOne(eq(filter), any(Bson.class), eq(options))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateOne(filter, update, options);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateOneWithBsonUpdate() {
        final Bson filter = new Document("name", "test");
        final Bson update = new Document("$set", new Document("status", "updated"));
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateOne(eq(filter), eq(update))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateOne(filter, update);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateOneWithBasicDBObject() {
        final Bson filter = new Document("name", "test");
        final BasicDBObject update = new BasicDBObject("$set", new BasicDBObject("status", "updated"));
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateOne(eq(filter), eq(update))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateOne(filter, update);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateOneWithDriverBuiltBsonNotWrappedInSet() {
        final Bson filter = new Document("name", "test");
        final Bson update = Updates.set("verified", true);
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateOne(eq(filter), eq(update))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateOne(filter, update);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateOneDoesNotMutateCallerDocument() {
        final Bson filter = new Document("name", "test");
        final ObjectId id = new ObjectId();
        final Document callerUpdate = new Document("_id", id).append("name", "updated");
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        final ArgumentCaptor<Bson> updateCaptor = ArgumentCaptor.forClass(Bson.class);
        when(mockCollection.updateOne(eq(filter), any(Bson.class))).thenReturn(publisher);

        StepVerifier.create(executor.updateOne(filter, callerUpdate)).expectNext(updateResult).verifyComplete();

        assertEquals(id, callerUpdate.get("_id"));
        assertEquals(2, callerUpdate.size());
        verify(mockCollection).updateOne(eq(filter), updateCaptor.capture());
        final Document sent = (Document) updateCaptor.getValue();
        final Document setPayload = (Document) sent.get("$set");
        assertFalse(setPayload.containsKey("_id"));
        assertEquals("updated", setPayload.get("name"));
    }

    @Test
    public void testPlainBsonDocumentIsWrappedWithoutMutatingCaller() {
        final Bson filter = new Document("id", 1);
        final BsonDocument callerUpdate = new BsonDocument("_id", new BsonInt32(1)).append("status", new BsonString("active"));
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateOne(eq(filter), any(Bson.class))).thenReturn(Mono.just(updateResult));

        StepVerifier.create(executor.updateOne(filter, callerUpdate)).expectNext(updateResult).verifyComplete();

        final ArgumentCaptor<Bson> updateCaptor = ArgumentCaptor.forClass(Bson.class);
        verify(mockCollection).updateOne(eq(filter), updateCaptor.capture());
        final Document sent = (Document) updateCaptor.getValue();
        assertEquals(new BsonDocument("status", new BsonString("active")), sent.get("$set"));
        assertEquals(new BsonDocument("_id", new BsonInt32(1)).append("status", new BsonString("active")), callerUpdate);
    }

    @Test
    public void testPlainMultiFieldBsonDocumentStripsIdWithoutMutatingCaller() {
        final BsonDocument bsonUpdate = new BsonDocument("_id", new BsonInt32(1)).append("a", new BsonString("1"))
                .append("b", new BsonString("2"))
                .append("c", new BsonString("3"))
                .append("d", new BsonString("4"))
                .append("e", new BsonString("5"));
        final UpdateResult updateResult = UpdateResult.acknowledged(1L, 1L, null);
        final ArgumentCaptor<Bson> captor = ArgumentCaptor.forClass(Bson.class);
        when(mockCollection.updateOne(any(Bson.class), captor.capture())).thenReturn(Mono.just(updateResult));

        assertSame(updateResult, executor.updateOne(new Document("k", 1), bsonUpdate).block());
        final BsonDocument setDoc = (BsonDocument) ((Document) captor.getValue()).get("$set");
        assertFalse(setDoc.containsKey("_id"));
        assertEquals(5, setDoc.size());
        assertTrue(bsonUpdate.containsKey("_id"));
    }

    @Test
    public void testPlainRawBsonDocumentIsWrappedWithoutMutatingCaller() {
        final Bson filter = new Document("id", 1);
        final RawBsonDocument callerUpdate = RawBsonDocument.parse("{_id: 1, status: 'active'}");
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateOne(eq(filter), any(Bson.class))).thenReturn(Mono.just(updateResult));

        StepVerifier.create(executor.updateOne(filter, callerUpdate)).expectNext(updateResult).verifyComplete();

        final ArgumentCaptor<Bson> updateCaptor = ArgumentCaptor.forClass(Bson.class);
        verify(mockCollection).updateOne(eq(filter), updateCaptor.capture());
        final Document sent = (Document) updateCaptor.getValue();
        assertEquals(new BsonDocument("status", new BsonString("active")), sent.get("$set"));
        assertEquals(RawBsonDocument.parse("{_id: 1, status: 'active'}"), callerUpdate);
    }

    @Test
    public void testOperatorBsonDocumentPassesThrough() {
        final Bson filter = new Document("id", 1);
        final BsonDocument update = new BsonDocument("$set", new BsonDocument("status", new BsonString("active")));
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateOne(filter, update)).thenReturn(Mono.just(updateResult));

        StepVerifier.create(executor.updateOne(filter, update)).expectNext(updateResult).verifyComplete();

        verify(mockCollection).updateOne(filter, update);
    }

    @Test
    public void testInvalidBsonDocumentAndBasicDBObjectUpdatesAreRejectedBeforeDriverCall() {
        final Bson filter = new Document("id", 1);
        final BsonDocument mixed = new BsonDocument("$set", new BsonDocument("name", new BsonString("alice"))).append("status", new BsonString("active"));

        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, mixed));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, new BsonDocument()));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, new BsonDocument("_id", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, RawBsonDocument.parse("{_id: 1}")));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, new BasicDBObject()));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, new BasicDBObject("_id", 1)));
        verify(mockCollection, never()).updateOne(any(Bson.class), any(Bson.class));
    }

    @Test
    public void testUpdateRejectsMixedOperatorAndOrdinaryFieldsBeforePublisherCreation() {
        final Document filter = new Document("active", true);
        final Document invalidUpdate = new Document("$set", new Document("name", "alice")).append("status", "active");
        final BasicDBObject reversedInvalidUpdate = new BasicDBObject("status", "active").append("$set", new BasicDBObject("name", "alice"));

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, invalidUpdate));

        assertTrue(ex.getMessage().contains("cannot mix"));
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, reversedInvalidUpdate));
        verify(mockCollection, never()).updateOne(any(Bson.class), any(Bson.class));
    }

    @Test
    public void testNullIdDoesNotHideMixedOperatorAndPlainFields() {
        final Map<String, Object> mixed = new LinkedHashMap<>();
        mixed.put("$set", new Document("active", true));
        mixed.put("_id", null);
        final Document filter = new Document("key", 1);

        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, mixed));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(filter, List.of(mixed)));
        verifyNoInteractions(mockCollection);
    }

    @Test
    public void testUpdateOneWithNullUpdateThrowsIAE() {
        final Document filter = new Document("id", 1);
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, (Object) null));
    }

    @Test
    public void testUpdateOneWithFilterAndList() {
        final Bson filter = new Document("name", "test");
        final List<Bson> updates = Arrays.asList(new Document("$set", new Document("status", "active")), new Document("$inc", new Document("count", 1)));
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateOne(eq(filter), eq(updates))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateOne(filter, updates);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateOneWithFilterListAndOptions() {
        final Bson filter = new Document("name", "test");
        final List<Bson> updates = Arrays.asList(new Document("$set", new Document("status", "active")));
        final UpdateOptions options = new UpdateOptions();
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateOne(eq(filter), eq(updates), eq(options))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateOne(filter, updates, options);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateOneWithCollectionAsList() {
        final Bson filter = new Document("name", "test");
        final List<Bson> updates = Arrays.asList(new Document("$set", new Document("status", "active")));
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateOne(eq(filter), eq(updates))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateOne(filter, updates);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateOneWithAllBsonListPassthrough() {
        final Bson filter = new Document("name", "test");
        final List<Bson> updates = Arrays.asList(new Document("$set", new Document("a", 1)), new Document("$set", new Document("b", 2)));
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateOne(eq(filter), eq(updates))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateOne(filter, updates);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
        verify(mockCollection).updateOne(eq(filter), eq(updates));
    }

    @Test
    public void testUpdateOneWithAllBsonNonListCollection() {
        final Bson filter = new Document("name", "test");
        final Collection<Bson> updates = new LinkedHashSet<>(
                Arrays.asList(new Document("$set", new Document("a", 1)), new Document("$set", new Document("b", 2))));
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateOne(eq(filter), anyList())).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateOne(filter, updates);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
        verify(mockCollection).updateOne(eq(filter), anyList());
    }

    @Test
    public void testUpdateOneNormalizesPlainBsonDocumentInPipeline() {
        final Bson filter = new Document("name", "test");
        final Document plainUpdate = new Document("status", "active");
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollection.updateOne(eq(filter), anyList())).thenReturn(Mono.just(updateResult));

        StepVerifier.create(executor.updateOne(filter, Arrays.asList(plainUpdate))).expectNext(updateResult).verifyComplete();

        @SuppressWarnings("rawtypes")
        final ArgumentCaptor<List> updatesCaptor = ArgumentCaptor.forClass(List.class);
        verify(mockCollection).updateOne(eq(filter), updatesCaptor.capture());
        assertEquals(Arrays.asList(new Document("$set", new Document("status", "active"))), updatesCaptor.getValue());
        assertEquals(new Document("status", "active"), plainUpdate, "The caller's update document must remain unchanged");
    }

    @Test
    public void testUpdateOneWithEmptyCollectionThrowsIAE() {
        final Bson filter = new Document("name", "test");
        assertThrows(IllegalArgumentException.class, () -> executor.updateOne(filter, Collections.emptyList()));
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

        when(mockCollection.updateOne(any(Bson.class), anyList())).thenReturn(Mono.empty());
        when(mockCollection.updateMany(any(Bson.class), anyList(), any(UpdateOptions.class))).thenReturn(Mono.empty());
        when(mockCollection.findOneAndUpdate(any(Bson.class), anyList(), any(FindOneAndUpdateOptions.class))).thenReturn(Mono.empty());

        final ArgumentCaptor<List> updateOneCaptor = ArgumentCaptor.forClass(List.class);
        final ArgumentCaptor<List> updateManyCaptor = ArgumentCaptor.forClass(List.class);
        final ArgumentCaptor<List> findOneAndUpdateCaptor = ArgumentCaptor.forClass(List.class);

        executor.updateOne(filter, Arrays.asList(pipelineEntity()));
        executor.updateMany(filter, Arrays.asList(map), new UpdateOptions());
        executor.findOneAndUpdate(filter, Collections.singletonList(new Object[] { "note", "$missingField" }), new FindOneAndUpdateOptions(), Document.class);

        verify(mockCollection).updateOne(any(Bson.class), updateOneCaptor.capture());
        verify(mockCollection).updateMany(any(Bson.class), updateManyCaptor.capture(), any(UpdateOptions.class));
        verify(mockCollection).findOneAndUpdate(any(Bson.class), findOneAndUpdateCaptor.capture(), any(FindOneAndUpdateOptions.class));

        assertAll(() -> assertEquals(expectedEntityStage, CodecAccess.encoded(updateOneCaptor.getValue().get(0)), "entity stage"),
                () -> assertEquals(BsonDocument.parse("{$set: {status: {$literal: '$other'}, codes: {$literal: ['$x', 1]}}}"),
                        CodecAccess.encoded(updateManyCaptor.getValue().get(0)), "map stage (_id stripped)"),
                () -> assertEquals(BsonDocument.parse("{$set: {note: {$literal: '$missingField'}}}"),
                        CodecAccess.encoded(findOneAndUpdateCaptor.getValue().get(0)), "name/value array stage"),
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

        when(mockCollection.updateOne(any(Bson.class), anyList())).thenReturn(Mono.empty());
        when(mockCollection.updateOne(any(Bson.class), any(Bson.class))).thenReturn(Mono.empty());

        final ArgumentCaptor<List> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        final ArgumentCaptor<Bson> classicCaptor = ArgumentCaptor.forClass(Bson.class);

        executor.updateOne(filter, Arrays.asList(computedStage, plainDocument, operatorMap));
        executor.updateOne(filter, pipelineEntity());

        verify(mockCollection).updateOne(any(Bson.class), pipelineCaptor.capture());
        verify(mockCollection).updateOne(any(Bson.class), classicCaptor.capture());

        final List<Object> pipeline = pipelineCaptor.getValue();

        assertAll(() -> assertSame(computedStage, pipeline.get(0), "operator Document stage passed as is"),
                () -> assertEquals(BsonDocument.parse("{$set: {total: {$add: ['$a', '$b']}}}"), CodecAccess.encoded(pipeline.get(1)),
                        "plain Document stays an expression ($set-wrapped, _id stripped)"),
                () -> assertEquals(BsonDocument.parse("{$set: {copy: '$a'}}"), CodecAccess.encoded(pipeline.get(2)), "operator Map stage"),
                () -> assertEquals(BsonDocument.parse("{$set: {note: '$other', tags: ['$x', 'plain'], inner: {city: '$x'}, meta: {k: '$other'}}}"),
                        CodecAccess.encoded(classicCaptor.getValue()), "classic single-entity update (already literal) unchanged"));
    }

    // updateMany

    @Test
    public void testUpdateMany() {
        final Bson filter = new Document("status", "pending");
        final Document update = new Document("status", "processed");
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateMany(eq(filter), any(Bson.class))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateMany(filter, update);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateManyWithOptions() {
        final Bson filter = new Document("status", "pending");
        final Document update = new Document("status", "processed");
        final UpdateOptions options = new UpdateOptions();
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateMany(eq(filter), any(Bson.class), eq(options))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateMany(filter, update, options);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateManyWithNullUpdateThrowsIAE() {
        final Document filter = new Document("id", 1);
        assertThrows(IllegalArgumentException.class, () -> executor.updateMany(filter, (Object) null));
    }

    @Test
    public void testUpdateManyWithList() {
        final Bson filter = new Document("status", "pending");
        final List<Bson> updates = Arrays.asList(new Document("$set", new Document("status", "processed")));
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateMany(eq(filter), eq(updates))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateMany(filter, updates);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateManyWithListAndOptions() {
        final Bson filter = new Document("status", "pending");
        final List<Bson> updates = Arrays.asList(new Document("$set", new Document("status", "processed")));
        final UpdateOptions options = new UpdateOptions();
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateMany(eq(filter), eq(updates), eq(options))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateMany(filter, updates, options);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testUpdateManyWithNonBsonCollection() {
        final Bson filter = new Document("status", "pending");
        final List<Map<String, Object>> updates = new ArrayList<>();
        final Map<String, Object> update = new HashMap<>();
        update.put("$set", new Document("status", "active"));
        updates.add(update);

        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.updateMany(eq(filter), anyList())).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.updateMany(filter, updates);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    // replaceOne

    @Test
    public void testReplaceOneWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        final Document replacement = new Document("name", "new name").append("status", "active");
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.replaceOne(any(Bson.class), eq(replacement))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.replaceOne(objectId, replacement);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testReplaceOneWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final Document replacement = new Document("name", "new name").append("status", "active");
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.replaceOne(any(Bson.class), eq(replacement))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.replaceOne(objectId, replacement);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testReplaceOneWithFilter() {
        final Bson filter = new Document("name", "old name");
        final Document replacement = new Document("name", "new name").append("status", "active");
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.replaceOne(eq(filter), eq(replacement))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.replaceOne(filter, replacement);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testReplaceOneWithFilterAndOptions() {
        final Bson filter = new Document("name", "old name");
        final Document replacement = new Document("name", "new name").append("status", "active");
        final ReplaceOptions options = new ReplaceOptions();
        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.replaceOne(eq(filter), eq(replacement), eq(options))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.replaceOne(filter, replacement, options);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testReplaceOneWithNonDocumentObject() {
        final Bson filter = new Document("name", "oldName");
        final Map<String, Object> replacement = new HashMap<>();
        replacement.put("name", "newName");
        replacement.put("status", "active");

        final UpdateResult updateResult = mock(UpdateResult.class);
        final Publisher<UpdateResult> publisher = Mono.just(updateResult);
        when(mockCollection.replaceOne(eq(filter), any(Document.class))).thenReturn(publisher);

        final Mono<UpdateResult> result = executor.replaceOne(filter, replacement);

        StepVerifier.create(result).expectNext(updateResult).verifyComplete();
    }

    @Test
    public void testReplaceOneWithNullReplacementThrowsIAE() {
        final Document filter = new Document("id", 1);
        assertThrows(IllegalArgumentException.class, () -> executor.replaceOne(filter, (Object) null));
    }

    // deleteOne

    @Test
    public void testDeleteOneWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        final DeleteResult deleteResult = mock(DeleteResult.class);
        final Publisher<DeleteResult> publisher = Mono.just(deleteResult);
        when(mockCollection.deleteOne(any(Bson.class))).thenReturn(publisher);

        final Mono<DeleteResult> result = executor.deleteOne(objectId);

        StepVerifier.create(result).expectNext(deleteResult).verifyComplete();
    }

    @Test
    public void testDeleteOneWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final DeleteResult deleteResult = mock(DeleteResult.class);
        final Publisher<DeleteResult> publisher = Mono.just(deleteResult);
        when(mockCollection.deleteOne(any(Bson.class))).thenReturn(publisher);

        final Mono<DeleteResult> result = executor.deleteOne(objectId);

        StepVerifier.create(result).expectNext(deleteResult).verifyComplete();
    }

    @Test
    public void testDeleteOneWithFilter() {
        final Bson filter = new Document("name", "test");
        final DeleteResult deleteResult = mock(DeleteResult.class);
        final Publisher<DeleteResult> publisher = Mono.just(deleteResult);
        when(mockCollection.deleteOne(filter)).thenReturn(publisher);

        final Mono<DeleteResult> result = executor.deleteOne(filter);

        StepVerifier.create(result).expectNext(deleteResult).verifyComplete();
    }

    @Test
    public void testDeleteOneWithFilterAndOptions() {
        final Bson filter = new Document("name", "test");
        final DeleteOptions options = new DeleteOptions();
        final DeleteResult deleteResult = mock(DeleteResult.class);
        final Publisher<DeleteResult> publisher = Mono.just(deleteResult);
        when(mockCollection.deleteOne(filter, options)).thenReturn(publisher);

        final Mono<DeleteResult> result = executor.deleteOne(filter, options);

        StepVerifier.create(result).expectNext(deleteResult).verifyComplete();
    }

    @Test
    public void testDeleteOneWithNullOptionsUsesDefaultOverload() {
        final Bson filter = new Document("name", "test");
        final DeleteResult deleteResult = mock(DeleteResult.class);
        final Publisher<DeleteResult> publisher = Mono.just(deleteResult);
        when(mockCollection.deleteOne(filter)).thenReturn(publisher);

        final Mono<DeleteResult> result = executor.deleteOne(filter, null);

        StepVerifier.create(result).expectNext(deleteResult).verifyComplete();
        verify(mockCollection).deleteOne(filter);
    }

    // deleteMany

    @Test
    public void testDeleteMany() {
        final Bson filter = new Document("status", "deleted");
        final DeleteResult deleteResult = mock(DeleteResult.class);
        final Publisher<DeleteResult> publisher = Mono.just(deleteResult);
        when(mockCollection.deleteMany(filter)).thenReturn(publisher);

        final Mono<DeleteResult> result = executor.deleteMany(filter);

        StepVerifier.create(result).expectNext(deleteResult).verifyComplete();
    }

    @Test
    public void testDeleteManyWithOptions() {
        final Bson filter = new Document("status", "deleted");
        final DeleteOptions options = new DeleteOptions();
        final DeleteResult deleteResult = mock(DeleteResult.class);
        final Publisher<DeleteResult> publisher = Mono.just(deleteResult);
        when(mockCollection.deleteMany(filter, options)).thenReturn(publisher);

        final Mono<DeleteResult> result = executor.deleteMany(filter, options);

        StepVerifier.create(result).expectNext(deleteResult).verifyComplete();
    }

    @Test
    public void testDeleteManyWithNullOptionsUsesDefaultOverload() {
        final Bson filter = new Document("status", "deleted");
        final DeleteResult deleteResult = mock(DeleteResult.class);
        final Publisher<DeleteResult> publisher = Mono.just(deleteResult);
        when(mockCollection.deleteMany(filter)).thenReturn(publisher);

        final Mono<DeleteResult> result = executor.deleteMany(filter, null);

        StepVerifier.create(result).expectNext(deleteResult).verifyComplete();
        verify(mockCollection).deleteMany(filter);
    }

    // bulkInsert & bulkWrite

    @Test
    public void testBulkInsert() {
        final List<Document> entities = Arrays.asList(new Document("name", "doc1"), new Document("name", "doc2"));
        final BulkWriteResult bulkResult = mock(BulkWriteResult.class);
        final Publisher<BulkWriteResult> publisher = Mono.just(bulkResult);
        when(mockCollection.bulkWrite(anyList())).thenReturn(publisher);

        final Mono<BulkWriteResult> result = executor.bulkInsert(entities);

        StepVerifier.create(result).expectNext(bulkResult).verifyComplete();
    }

    @Test
    public void testBulkInsertWithOptions() {
        final List<Document> entities = Arrays.asList(new Document("name", "doc1"), new Document("name", "doc2"));
        final BulkWriteOptions options = new BulkWriteOptions();
        final BulkWriteResult bulkResult = mock(BulkWriteResult.class);
        final Publisher<BulkWriteResult> publisher = Mono.just(bulkResult);
        when(mockCollection.bulkWrite(anyList(), eq(options))).thenReturn(publisher);

        final Mono<BulkWriteResult> result = executor.bulkInsert(entities, options);

        StepVerifier.create(result).expectNext(bulkResult).verifyComplete();
    }

    @Test
    public void testBulkInsertWithNonDocumentEntities() {
        final List<Map<String, Object>> entities = new ArrayList<>();
        final Map<String, Object> entity1 = new HashMap<>();
        entity1.put("name", "entity1");
        final Map<String, Object> entity2 = new HashMap<>();
        entity2.put("name", "entity2");
        entities.add(entity1);
        entities.add(entity2);

        final BulkWriteResult bulkResult = mock(BulkWriteResult.class);
        final Publisher<BulkWriteResult> publisher = Mono.just(bulkResult);
        when(mockCollection.bulkWrite(anyList())).thenReturn(publisher);

        final Mono<BulkWriteResult> result = executor.bulkInsert(entities);

        StepVerifier.create(result).expectNext(bulkResult).verifyComplete();
    }

    @Test
    public void testBulkInsertRejectsNullEntities() {
        assertThrows(IllegalArgumentException.class, () -> executor.bulkInsert(null));
    }

    @Test
    public void testBulkInsertRejectsEmptyEntities() {
        assertThrows(IllegalArgumentException.class, () -> executor.bulkInsert(List.of()));
    }

    @Test
    public void testBulkWrite() {
        final List<WriteModel<Document>> requests = Arrays.asList(new InsertOneModel<>(new Document("name", "doc1")));
        final BulkWriteResult bulkResult = mock(BulkWriteResult.class);
        final Publisher<BulkWriteResult> publisher = Mono.just(bulkResult);
        when(mockCollection.bulkWrite(requests)).thenReturn(publisher);

        final Mono<BulkWriteResult> result = executor.bulkWrite(requests);

        StepVerifier.create(result).expectNext(bulkResult).verifyComplete();
    }

    @Test
    public void testBulkWriteWithOptions() {
        final List<WriteModel<Document>> requests = Arrays.asList(new InsertOneModel<>(new Document("name", "doc1")));
        final BulkWriteOptions options = new BulkWriteOptions();
        final BulkWriteResult bulkResult = mock(BulkWriteResult.class);
        final Publisher<BulkWriteResult> publisher = Mono.just(bulkResult);
        when(mockCollection.bulkWrite(requests, options)).thenReturn(publisher);

        final Mono<BulkWriteResult> result = executor.bulkWrite(requests, options);

        StepVerifier.create(result).expectNext(bulkResult).verifyComplete();
    }

    @Test
    public void testBulkWriteRejectsNullRequests() {
        assertThrows(IllegalArgumentException.class, () -> executor.bulkWrite(null));
    }

    @Test
    public void testBulkWriteRejectsEmptyRequests() {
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
                        assertThrows(IllegalArgumentException.class, () -> executor.insertMany(Arrays.asList(doc, pipelineEntity(), null))).getMessage()),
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

    // findOneAndUpdate

    @Test
    public void testFindOneAndUpdateWithFilter() {
        final Bson filter = new Document("name", "test");
        final Document update = new Document("status", "updated");
        final Document resultDoc = new Document("name", "test").append("status", "updated");
        final Publisher<Document> publisher = Mono.just(resultDoc);
        when(mockCollection.findOneAndUpdate(eq(filter), any(Bson.class))).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndUpdate(filter, update);

        StepVerifier.create(result).expectNext(resultDoc).verifyComplete();
    }

    @Test
    public void testFindOneAndUpdateWithFilterAndRowType() {
        final Bson filter = new Document("name", "test");
        final Document update = new Document("value", 123);
        final Document resultDoc = new Document("value", 123);
        final Publisher<Document> publisher = Mono.just(resultDoc);
        when(mockCollection.findOneAndUpdate(eq(filter), any(Bson.class))).thenReturn(publisher);

        final Mono<Integer> result = executor.findOneAndUpdate(filter, update, Integer.class);

        StepVerifier.create(result).expectNext(123).verifyComplete();
    }

    @Test
    public void testFindOneAndUpdateWithFilterUpdateAndOptions() {
        final Bson filter = new Document("name", "test");
        final Document update = new Document("status", "updated");
        final FindOneAndUpdateOptions options = new FindOneAndUpdateOptions();
        final Document resultDoc = new Document("name", "test").append("status", "updated");
        final Publisher<Document> publisher = Mono.just(resultDoc);
        when(mockCollection.findOneAndUpdate(eq(filter), any(Bson.class), eq(options))).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndUpdate(filter, update, options);

        StepVerifier.create(result).expectNext(resultDoc).verifyComplete();
    }

    @Test
    public void testFindOneAndUpdateWithAllParameters() {
        final Bson filter = new Document("name", "test");
        final Document update = new Document("status", "updated");
        final FindOneAndUpdateOptions options = new FindOneAndUpdateOptions();
        final Document resultDoc = new Document("name", "test").append("status", "updated");
        final Publisher<Document> publisher = Mono.just(resultDoc);
        when(mockCollection.findOneAndUpdate(eq(filter), any(Bson.class), eq(options))).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndUpdate(filter, update, options, Document.class);

        StepVerifier.create(result).expectNext(resultDoc).verifyComplete();
    }

    @Test
    public void testFindOneAndUpdateWithNullUpdateThrowsIAE() {
        final Document filter = new Document("id", 1);
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(filter, (Object) null));
    }

    @Test
    public void testFindOneAndUpdateWithFilterAndList() {
        final Bson filter = new Document("name", "test");
        final List<Bson> updates = Arrays.asList(new Document("$set", new Document("status", "active")));
        final Document resultDoc = new Document("name", "test").append("status", "active");
        final Publisher<Document> publisher = Mono.just(resultDoc);
        when(mockCollection.findOneAndUpdate(eq(filter), eq(updates))).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndUpdate(filter, updates);

        StepVerifier.create(result).expectNext(resultDoc).verifyComplete();
    }

    @Test
    public void testFindOneAndUpdateWithFilterListAndRowType() {
        final Bson filter = new Document("name", "test");
        final List<Bson> updates = Arrays.asList(new Document("$set", new Document("status", "active")));
        final Document resultDoc = new Document("name", "test").append("status", "active");
        final Publisher<Document> publisher = Mono.just(resultDoc);
        when(mockCollection.findOneAndUpdate(eq(filter), eq(updates))).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndUpdate(filter, updates, Document.class);

        StepVerifier.create(result).expectNext(resultDoc).verifyComplete();
    }

    @Test
    public void testFindOneAndUpdateWithFilterListAndOptions() {
        final Bson filter = new Document("name", "test");
        final List<Bson> updates = Arrays.asList(new Document("$set", new Document("status", "active")));
        final FindOneAndUpdateOptions options = new FindOneAndUpdateOptions();
        final Document resultDoc = new Document("name", "test").append("status", "active");
        final Publisher<Document> publisher = Mono.just(resultDoc);
        when(mockCollection.findOneAndUpdate(eq(filter), eq(updates), eq(options))).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndUpdate(filter, updates, options);

        StepVerifier.create(result).expectNext(resultDoc).verifyComplete();
    }

    @Test
    public void testFindOneAndUpdateWithFilterListOptionsAndRowType() {
        final Bson filter = new Document("name", "test");
        final List<Bson> updates = Arrays.asList(new Document("$set", new Document("status", "active")));
        final FindOneAndUpdateOptions options = new FindOneAndUpdateOptions();
        final Document resultDoc = new Document("name", "test").append("status", "active");
        final Publisher<Document> publisher = Mono.just(resultDoc);
        when(mockCollection.findOneAndUpdate(eq(filter), eq(updates), eq(options))).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndUpdate(filter, updates, options, Document.class);

        StepVerifier.create(result).expectNext(resultDoc).verifyComplete();
    }

    @Test
    public void testFindOneAndUpdateWithNonBsonCollection() {
        final Bson filter = new Document("name", "test");
        final List<Map<String, Object>> updates = new ArrayList<>();
        final Map<String, Object> update = new HashMap<>();
        update.put("$set", new Document("status", "active"));
        updates.add(update);

        final Document resultDoc = new Document("name", "test").append("status", "active");
        final Publisher<Document> publisher = Mono.just(resultDoc);
        when(mockCollection.findOneAndUpdate(eq(filter), anyList())).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndUpdate(filter, updates);

        StepVerifier.create(result).expectNext(resultDoc).verifyComplete();
    }

    @Test
    public void testFindOneAndUpdateWithFilterAndListRejectsEmptyUpdates() {
        final Bson filter = new Document("name", "test");

        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(filter, List.of()));
    }

    @Test
    public void testFindOneAndUpdateWithFilterAndListRejectsNullFilter() {
        final List<Bson> updates = Arrays.asList(new Document("$set", new Document("status", "active")));

        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(null, updates));
    }

    // findOneAndReplace

    @Test
    public void testFindOneAndReplace() {
        final Bson filter = new Document("name", "oldName");
        final Document replacement = new Document("name", "newName");
        final Publisher<Document> publisher = Mono.just(replacement);
        when(mockCollection.findOneAndReplace(filter, replacement)).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndReplace(filter, replacement);

        StepVerifier.create(result).expectNext(replacement).verifyComplete();
    }

    @Test
    public void testFindOneAndReplaceWithRowType() {
        final Bson filter = new Document("name", "oldName");
        final Document replacement = new Document("name", "newName");
        final Publisher<Document> publisher = Mono.just(replacement);
        when(mockCollection.findOneAndReplace(filter, replacement)).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndReplace(filter, replacement, Document.class);

        StepVerifier.create(result).expectNext(replacement).verifyComplete();
    }

    @Test
    public void testFindOneAndReplaceWithOptions() {
        final Bson filter = new Document("name", "oldName");
        final Document replacement = new Document("name", "newName");
        final FindOneAndReplaceOptions options = new FindOneAndReplaceOptions();
        final Publisher<Document> publisher = Mono.just(replacement);
        when(mockCollection.findOneAndReplace(filter, replacement, options)).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndReplace(filter, replacement, options);

        StepVerifier.create(result).expectNext(replacement).verifyComplete();
    }

    @Test
    public void testFindOneAndReplaceWithOptionsAndRowType() {
        final Bson filter = new Document("name", "oldName");
        final Document replacement = new Document("name", "newName");
        final FindOneAndReplaceOptions options = new FindOneAndReplaceOptions();
        final Publisher<Document> publisher = Mono.just(replacement);
        when(mockCollection.findOneAndReplace(filter, replacement, options)).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndReplace(filter, replacement, options, Document.class);

        StepVerifier.create(result).expectNext(replacement).verifyComplete();
    }

    @Test
    public void testFindOneAndReplaceWithNullReplacementThrowsIAE() {
        final Document filter = new Document("id", 1);
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndReplace(filter, (Object) null));
    }

    // findOneAndDelete & typed findOneAnd* null rowType validation

    @Test
    public void testFindOneAndDelete() {
        final Bson filter = new Document("name", "test");
        final Document deletedDoc = new Document("name", "test").append("_id", new ObjectId());
        final Publisher<Document> publisher = Mono.just(deletedDoc);
        when(mockCollection.findOneAndDelete(filter)).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndDelete(filter);

        StepVerifier.create(result).expectNext(deletedDoc).verifyComplete();
    }

    @Test
    public void testFindOneAndDeleteWithRowType() {
        final Bson filter = new Document("value", 123);
        final Document deletedDoc = new Document("value", 123);
        final Publisher<Document> publisher = Mono.just(deletedDoc);
        when(mockCollection.findOneAndDelete(filter)).thenReturn(publisher);

        final Mono<Integer> result = executor.findOneAndDelete(filter, Integer.class);

        StepVerifier.create(result).expectNext(123).verifyComplete();
    }

    @Test
    public void testFindOneAndDeleteWithObjectRowTypePreservesMultiFieldDocument() {
        final Document rawDoc = new Document("_id", 1).append("a", "v1").append("b", "v2");
        when(mockCollection.findOneAndDelete(any(Bson.class))).thenReturn(Mono.just(rawDoc));

        assertSame(rawDoc, executor.findOneAndDelete(new Document("_id", 1), Object.class).block());
    }

    @Test
    public void testFindOneAndDeleteWithOptions() {
        final Bson filter = new Document("name", "test");
        final FindOneAndDeleteOptions options = new FindOneAndDeleteOptions();
        final Document deletedDoc = new Document("name", "test");
        final Publisher<Document> publisher = Mono.just(deletedDoc);
        when(mockCollection.findOneAndDelete(filter, options)).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndDelete(filter, options);

        StepVerifier.create(result).expectNext(deletedDoc).verifyComplete();
    }

    @Test
    public void testFindOneAndDeleteWithOptionsAndRowType() {
        final Bson filter = new Document("name", "test");
        final FindOneAndDeleteOptions options = new FindOneAndDeleteOptions();
        final Document deletedDoc = new Document("name", "test");
        final Publisher<Document> publisher = Mono.just(deletedDoc);
        when(mockCollection.findOneAndDelete(filter, options)).thenReturn(publisher);

        final Mono<Document> result = executor.findOneAndDelete(filter, options, Document.class);

        StepVerifier.create(result).expectNext(deletedDoc).verifyComplete();
    }

    @Test
    public void testFindOneAndDeleteWithNullFilterThrowsIAE() {
        final FindOneAndDeleteOptions options = new FindOneAndDeleteOptions();

        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete((Bson) null, Integer.class));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete((Bson) null, options));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete((Bson) null, options, Document.class));
    }

    @Test
    public void testFindOneAndXxxTypedWithNullRowTypeThrowsIAE() {
        final Bson filter = new Document("_id", "x");
        final Document update = new Document("$set", new Document("a", 1));

        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(filter, update, (FindOneAndUpdateOptions) null, null));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(filter, Arrays.asList(update), (FindOneAndUpdateOptions) null, null));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndReplace(filter, new Document("a", 1), (FindOneAndReplaceOptions) null, null));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete(filter, (FindOneAndDeleteOptions) null, null));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete(filter, (Class<Document>) null));
    }

    // Helpers & fixture types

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

    private static final class CodecAccess extends MongoDBBase {
        static BsonDocument encoded(final Object stage) {
            return ((Bson) stage).toBsonDocument(BsonDocument.class, codecRegistry);
        }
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
