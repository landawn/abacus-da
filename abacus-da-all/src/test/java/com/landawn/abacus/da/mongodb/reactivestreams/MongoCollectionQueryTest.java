package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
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

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.bson.BsonDocument;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;

import com.landawn.abacus.da.mongodb.MongoCollectionSupport;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableBoolean;
import com.landawn.abacus.util.MutableInt;
import com.landawn.abacus.util.Pair;
import com.landawn.abacus.util.Triple;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.EstimatedDocumentCountOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import com.mongodb.reactivestreams.client.AggregatePublisher;
import com.mongodb.reactivestreams.client.FindPublisher;
import com.mongodb.reactivestreams.client.MongoCollection;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

public class MongoCollectionQueryTest extends MongoCollectionExecutorTestSupport {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Document EMPTY_FILTER = new Document();
    private static final Bson ANY_FILTER = Filters.exists("_id");
    private static final Bson VALUE_PROJECTION = new Document("v", 1).append("_id", 0);
    private static final Binary BIN_1 = new Binary(new byte[] { 1, 2 });
    private static final Binary BIN_4 = new Binary(new byte[] { 4 });

    // exists

    @Test
    public void testExistsWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        final Publisher<Long> countPublisher = Mono.just(1L);
        when(mockCollection.countDocuments(any(Bson.class), any(CountOptions.class))).thenReturn(countPublisher);

        final Mono<Boolean> result = executor.exists(objectId);

        StepVerifier.create(result).expectNext(true).verifyComplete();
    }

    @Test
    public void testExistsWithNullStringObjectId() {
        assertThrows(IllegalArgumentException.class, () -> executor.exists((String) null));
    }

    @Test
    public void testExistsWithEmptyStringObjectId() {
        assertThrows(IllegalArgumentException.class, () -> executor.exists(""));
    }

    @Test
    public void testExistsWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final Publisher<Long> countPublisher = Mono.just(0L);
        when(mockCollection.countDocuments(any(Bson.class), any(CountOptions.class))).thenReturn(countPublisher);

        final Mono<Boolean> result = executor.exists(objectId);

        StepVerifier.create(result).expectNext(false).verifyComplete();
    }

    @Test
    public void testExistsWithFilter() {
        final Bson filter = new Document("name", "test");
        final Publisher<Long> countPublisher = Mono.just(2L);
        when(mockCollection.countDocuments(any(Bson.class), any(CountOptions.class))).thenReturn(countPublisher);

        final Mono<Boolean> result = executor.exists(filter);

        StepVerifier.create(result).expectNext(true).verifyComplete();
    }

    @Test
    public void testExistsUsesIsolatedLimitOneAndZeroCountUsesEmptyResultFilter() {
        final Bson filter = Filters.eq("status", "active");
        when(mockCollection.countDocuments(eq(filter), any(CountOptions.class))).thenAnswer(inv -> {
            final CountOptions options = inv.getArgument(1);
            assertEquals(1, options.getLimit());
            assertEquals(0, options.getSkip());
            options.skip(1); // A decorator mutating one request must not affect the next one.
            return Mono.just(1L);
        });
        StepVerifier.create(executor.exists(filter)).expectNext(true).verifyComplete();
        StepVerifier.create(executor.exists(filter)).expectNext(true).verifyComplete();

        when(mockCollection.find(same(MongoCollectionSupport.EMPTY_RESULT_FILTER))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher);

        StepVerifier.create(executor.list(filter, 0, 0, Document.class)).verifyComplete();
        verify(mockCollection).find(same(MongoCollectionSupport.EMPTY_RESULT_FILTER));
    }

    // count & estimatedDocumentCount

    @Test
    public void testCount() {
        final Publisher<Long> countPublisher = Mono.just(100L);
        when(mockCollection.countDocuments()).thenReturn(countPublisher);

        final Mono<Long> result = executor.count();

        StepVerifier.create(result).expectNext(100L).verifyComplete();
    }

    @Test
    public void testCountWithFilter() {
        final Bson filter = new Document("status", "active");
        final Publisher<Long> countPublisher = Mono.just(50L);
        when(mockCollection.countDocuments(filter)).thenReturn(countPublisher);

        final Mono<Long> result = executor.count(filter);

        StepVerifier.create(result).expectNext(50L).verifyComplete();
    }

    @Test
    public void testCountWithFilterAndOptions() {
        final Bson filter = new Document("status", "active");
        final CountOptions options = new CountOptions().limit(10);
        final Publisher<Long> countPublisher = Mono.just(10L);
        when(mockCollection.countDocuments(filter, options)).thenReturn(countPublisher);

        final Mono<Long> result = executor.count(filter, options);

        StepVerifier.create(result).expectNext(10L).verifyComplete();
    }

    @Test
    public void testCountWithFilterAndNullOptions() {
        final Bson filter = new Document("status", "active");
        final Publisher<Long> countPublisher = Mono.just(25L);
        when(mockCollection.countDocuments(filter)).thenReturn(countPublisher);

        final Mono<Long> result = executor.count(filter, null);

        StepVerifier.create(result).expectNext(25L).verifyComplete();
    }

    @Test
    public void testEstimatedDocumentCount() {
        final Publisher<Long> countPublisher = Mono.just(1000L);
        when(mockCollection.estimatedDocumentCount()).thenReturn(countPublisher);

        final Mono<Long> result = executor.estimatedDocumentCount();

        StepVerifier.create(result).expectNext(1000L).verifyComplete();
    }

    @Test
    public void testEstimatedDocumentCountWithOptions() {
        final EstimatedDocumentCountOptions options = new EstimatedDocumentCountOptions();
        final Publisher<Long> countPublisher = Mono.just(2000L);
        when(mockCollection.estimatedDocumentCount(options)).thenReturn(countPublisher);

        final Mono<Long> result = executor.estimatedDocumentCount(options);

        StepVerifier.create(result).expectNext(2000L).verifyComplete();
    }

    @Test
    public void testEstimatedDocumentCountWithNullOptionsUsesDefaults() {
        final Publisher<Long> countPublisher = Mono.just(42L);
        when(mockCollection.estimatedDocumentCount()).thenReturn(countPublisher);

        final Mono<Long> result = executor.estimatedDocumentCount((EstimatedDocumentCountOptions) null);

        StepVerifier.create(result).expectNext(42L).verifyComplete();
    }

    // get

    @Test
    public void testGetWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        final Document doc = new Document("_id", new ObjectId(objectId)).append("name", "test");

        when(mockCollection.find(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Document> result = executor.get(objectId);

        StepVerifier.create(result).expectNext(doc).verifyComplete();
    }

    @Test
    public void testGetWithInvalidObjectIdString() {
        assertThrows(IllegalArgumentException.class, () -> executor.get("invalid"));
    }

    @Test
    public void testGetWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final Document doc = new Document("_id", objectId).append("name", "test");

        when(mockCollection.find(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Document> result = executor.get(objectId);

        StepVerifier.create(result).expectNext(doc).verifyComplete();
    }

    @Test
    public void testGetWithStringObjectIdAndRowType() {
        final String objectId = "507f1f77bcf86cd799439011";
        final Document doc = new Document("_id", new ObjectId(objectId)).append("value", "test");

        when(mockCollection.find(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<String> result = executor.get(objectId, String.class);

        StepVerifier.create(result).expectNext("test").verifyComplete();
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testGetWithObjectIdAndRowType() {
        final ObjectId objectId = new ObjectId();
        final Document doc = new Document("_id", objectId).append("name", "test");

        when(mockCollection.find(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Map> result = executor.get(objectId, Map.class);

        StepVerifier.create(result).expectNextMatches(map -> "test".equals(map.get("name"))).verifyComplete();
    }

    @Test
    public void testGetWithStringObjectIdSelectPropNamesAndRowType() {
        final String objectId = "507f1f77bcf86cd799439011";
        final Collection<String> selectPropNames = Arrays.asList("name", "status");
        final Document doc = new Document("name", "test").append("status", "active");

        when(mockCollection.find(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Document> result = executor.get(objectId, selectPropNames, Document.class);

        StepVerifier.create(result).expectNext(doc).verifyComplete();
    }

    @Test
    public void testGetWithObjectIdSelectPropNamesAndRowType() {
        final ObjectId objectId = new ObjectId();
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Document doc = new Document("name", "test");

        when(mockCollection.find(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Document> result = executor.get(objectId, selectPropNames, Document.class);

        StepVerifier.create(result).expectNext(doc).verifyComplete();
    }

    // findFirst

    @Test
    public void testFindFirstWithFilter() {
        final Bson filter = new Document("name", "test");
        final Document doc = new Document("name", "test");

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Document> result = executor.findFirst(filter);

        StepVerifier.create(result).expectNext(doc).verifyComplete();
    }

    @Test
    public void testFindFirstWithFilterAndRowType() {
        final Bson filter = new Document("value", 123);
        final Document doc = new Document("value", 123);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Integer> result = executor.findFirst(filter, Integer.class);

        StepVerifier.create(result).expectNext(123).verifyComplete();
    }

    @Test
    public void testFindFirstTypedWithEmptyDocumentDoesNotProduceDefaultValue() {
        final Bson filter = new Document("id", 999);
        final Document emptyDoc = new Document();

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, emptyDoc);

        final Mono<Integer> result = executor.findFirst(filter, Integer.class);

        StepVerifier.create(result).verifyComplete();
    }

    @Test
    public void testFindFirstTypedWithNonEmptyDocumentStillMaps() {
        final Bson filter = new Document("id", 1);
        final Document doc = new Document("value", 42);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Integer> result = executor.findFirst(filter, Integer.class);

        StepVerifier.create(result).expectNext(42).verifyComplete();
    }

    @Test
    public void testFindFirstWithSelectPropNamesFilterAndRowType() {
        final Collection<String> selectPropNames = Arrays.asList("name", "age");
        final Bson filter = new Document("active", true);
        final Document doc = new Document("name", "John").append("age", 30);

        stubSingleValueFind(filter);
        stubEmits(mockFindPublisher, doc);

        final Mono<Document> result = executor.findFirst(selectPropNames, filter, Document.class);

        StepVerifier.create(result).expectNext(doc).verifyComplete();
    }

    @Test
    public void testFindFirstWithEmptyDocumentReturnsDocument() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson filter = new Document("active", true);
        final Document emptyDoc = new Document();

        stubSingleValueFind(filter);
        stubEmits(mockFindPublisher, emptyDoc);

        final Mono<Document> result = executor.findFirst(selectPropNames, filter, Document.class);

        StepVerifier.create(result).expectNext(emptyDoc).verifyComplete();
    }

    @Test
    public void testFindFirstSingleScalarProjectionDoesNotFallBackToObjectId() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson filter = new Document("active", true);

        stubSingleValueFind(filter);
        stubEmits(mockFindPublisher, new Document("_id", new ObjectId()));

        StepVerifier.create(executor.findFirst(selectPropNames, filter, String.class)).verifyComplete();
    }

    @Test
    public void testFindFirstSingleDottedScalarProjectionReadsNestedValue() {
        final Collection<String> selectPropNames = Arrays.asList("address.city");
        final Bson filter = new Document("active", true);

        stubSingleValueFind(filter);
        stubEmits(mockFindPublisher, new Document("_id", new ObjectId()).append("address", new Document("city", "Paris")));

        StepVerifier.create(executor.findFirst(selectPropNames, filter, String.class)).expectNext("Paris").verifyComplete();
    }

    @Test
    public void testFindFirstSingleProjectionObjectRowTypeReturnsRawDocument() {
        final Collection<String> selectPropNames = Arrays.asList("email");
        final Bson filter = new Document("active", true);
        final Document doc = new Document("_id", new ObjectId()).append("email", "a@b.c");

        stubSingleValueFind(filter);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.findFirst(selectPropNames, filter, Object.class)).expectNext(doc).verifyComplete();
    }

    @Test
    public void testFindFirstWithAllParameters() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("createdAt", -1);
        final Document doc = new Document("name", "test");

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Document> result = executor.findFirst(selectPropNames, filter, sort, Document.class);

        StepVerifier.create(result).expectNext(doc).verifyComplete();
    }

    @Test
    public void testFindFirstWithProjection() {
        final Bson projection = Projections.include("name", "status");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("name", 1);
        final Document doc = new Document("name", "test").append("status", "active");

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(projection)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Document> result = executor.findFirst(projection, filter, sort, Document.class);

        StepVerifier.create(result).expectNext(doc).verifyComplete();
    }

    @Test
    public void testFindFirstBsonProjectionObjectRowTypeReturnsRawDocument() {
        final Bson projection = Projections.include("email");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("name", 1);
        final Document doc = new Document("_id", new ObjectId()).append("email", "a@b.c").append("name", "John");

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(projection)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.findFirst(projection, filter, sort, Object.class)).expectNext(doc).verifyComplete();
    }

    @Test
    public void testFindFirstWithNullRowTypeThrowsIAE() {
        final Bson filter = new Document("_id", "x");

        assertThrows(IllegalArgumentException.class, () -> executor.findFirst(Arrays.asList("name"), filter, (Bson) null, (Class<Document>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst((Bson) new Document(), filter, (Bson) null, (Class<Document>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst(filter, (Class<Document>) null));
    }

    // list

    @Test
    public void testExecutorNoFilterListOverloads() {
        assertThrows(IllegalArgumentException.class, () -> executor.list((Class<Document>) null));
        verifyNoInteractions(mockCollection);

        final Document row1 = new Document("department", "eng").append("count", 5);
        final Document row2 = new Document("department", "ops").append("count", 3);
        when(mockCollection.find()).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, row1, row2);

        StepVerifier.create(executor.list()).expectNext(row1, row2).verifyComplete();
        StepVerifier.create(executor.list(Document.class)).expectNext(row1, row2).verifyComplete();
        StepVerifier.create(executor.list(GroupRow.class)).assertNext(r -> {
            assertEquals("eng", r.getDepartment());
            assertEquals(5, r.getCount());
        }).assertNext(r -> {
            assertEquals("ops", r.getDepartment());
            assertEquals(3, r.getCount());
        }).verifyComplete();
    }

    @Test
    public void testListWithFilter() {
        final Bson filter = new Document("status", "active");
        final List<Document> docs = Arrays.asList(new Document("name", "doc1"), new Document("name", "doc2"));

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, docs.get(0), docs.get(1));

        final Flux<Document> result = executor.list(filter);

        StepVerifier.create(result).expectNext(docs.get(0)).expectNext(docs.get(1)).verifyComplete();
    }

    @Test
    public void testListWithFilterAndRowType() {
        final Bson filter = new Document("type", "number");
        final List<Document> docs = Arrays.asList(new Document("value", 1), new Document("value", 2));

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, docs.get(0), docs.get(1));

        final Flux<Integer> result = executor.list(filter, Integer.class);

        StepVerifier.create(result).expectNext(1).expectNext(2).verifyComplete();
    }

    @Test
    public void testListWithFilterOffsetCountAndRowType() {
        final Bson filter = new Document("active", true);
        final int offset = 10;
        final int count = 5;
        final List<Document> docs = Arrays.asList(new Document("name", "doc1"), new Document("name", "doc2"));

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.skip(offset)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(count)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, docs.get(0), docs.get(1));

        final Flux<Document> result = executor.list(filter, offset, count, Document.class);

        StepVerifier.create(result).expectNext(docs.get(0)).expectNext(docs.get(1)).verifyComplete();
    }

    @Test
    public void testListIncludesEmptyDocumentForDocumentRowType() {
        final Bson filter = new Document("active", true);
        final int offset = 10;
        final int count = 5;
        final Document populated = new Document("name", "doc1");
        final Document emptyDoc = new Document();

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.skip(offset)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(count)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, populated, emptyDoc);

        final Flux<Document> result = executor.list(filter, offset, count, Document.class);

        StepVerifier.create(result).expectNext(populated).expectNext(emptyDoc).verifyComplete();
    }

    @Test
    public void testListWithZeroCountReturnsEmptyAndDoesNotUseLimitZero() {
        final Bson filter = new Document("status", "active");
        final Bson alwaysFalse = MongoCollectionSupport.EMPTY_RESULT_FILTER;
        when(mockCollection.find(eq(alwaysFalse))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher);

        final Flux<Document> result = executor.list(filter, 0, 0, Document.class);

        StepVerifier.create(result).verifyComplete();
        verify(mockCollection).find(eq(alwaysFalse));
        verify(mockFindPublisher, never()).limit(0);
    }

    @Test
    public void testListWithNegativeOffset() {
        final Bson filter = new Document("name", "test");
        assertThrows(IllegalArgumentException.class, () -> executor.list(filter, -1, 10, Document.class));
    }

    @Test
    public void testListWithNegativeCount() {
        final Bson filter = new Document("name", "test");
        assertThrows(IllegalArgumentException.class, () -> executor.list(filter, 0, -1, Document.class));
    }

    @Test
    public void testListWithNullRowTypeThrowsIAE() {
        final Bson filter = new Document("active", true);

        assertThrows(IllegalArgumentException.class, () -> executor.list(filter, (Class<Document>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.list(Arrays.asList("name"), filter, null, 0, 1, (Class<Document>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.list((Bson) new Document("name", 1), filter, null, 0, 1, (Class<Document>) null));
    }

    @Test
    public void testListWithEmptySelectPropNames() {
        final Collection<String> selectPropNames = Collections.emptyList();
        final Bson filter = new Document("active", true);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);

        final Flux<Document> result = executor.list(selectPropNames, filter, Document.class);

        assertNotNull(result);
    }

    @Test
    public void testListWithSelectPropNamesAsList() {
        final List<String> selectPropNames = Arrays.asList("name", "value");
        final Bson filter = new Document("active", true);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);

        final Flux<Document> result = executor.list(selectPropNames, filter, Document.class);

        assertNotNull(result);
    }

    @Test
    public void testListWithSelectPropNamesAsNonListCollection() {
        final Collection<String> selectPropNames = new LinkedHashSet<>(Arrays.asList("name", "value"));
        final Bson filter = new Document("active", true);
        final Document doc = new Document("name", "x").append("value", 1);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Flux<Document> result = executor.list(selectPropNames, filter, Document.class);

        StepVerifier.create(result).expectNext(doc).verifyComplete();
    }

    @Test
    public void testListWithSelectPropNamesFilterAndRowType() {
        final Collection<String> selectPropNames = Arrays.asList("name", "email");
        final Bson filter = new Document("active", true);
        final List<Document> docs = Arrays.asList(new Document("name", "John").append("email", "john@example.com"),
                new Document("name", "Jane").append("email", "jane@example.com"));

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, docs.get(0), docs.get(1));

        final Flux<Document> result = executor.list(selectPropNames, filter, Document.class);

        StepVerifier.create(result).expectNext(docs.get(0)).expectNext(docs.get(1)).verifyComplete();
    }

    @Test
    public void testListWithSelectPropNamesFilterSortAndRowType() {
        final Collection<String> selectPropNames = Arrays.asList("name", "score");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("score", -1);
        final List<Document> docs = Arrays.asList(new Document("name", "a").append("score", 10), new Document("name", "b").append("score", 5));

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, docs.get(0), docs.get(1));

        final Flux<Document> result = executor.list(selectPropNames, filter, sort, Document.class);

        StepVerifier.create(result).expectNext(docs.get(0)).expectNext(docs.get(1)).verifyComplete();
    }

    @Test
    public void testListWithAllParameters() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("createdAt", -1);
        final int offset = 5;
        final int count = 10;

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.skip(offset)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(count)).thenReturn(mockFindPublisher);

        final Flux<Document> result = executor.list(selectPropNames, filter, sort, offset, count, Document.class);

        assertNotNull(result);
    }

    @Test
    public void testListWithDocumentRowTypeReturnsRawDocumentInstances() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("name", 1);
        final int offset = 2;
        final int count = 10;
        final Document doc1 = new Document("name", "a").append("value", 1).append("extra", true);
        final Document doc2 = new Document("name", "b").append("value", 2).append("extra", false);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.skip(offset)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(count)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc1, doc2);

        final Flux<Document> result = executor.list(selectPropNames, filter, sort, offset, count, Document.class);

        StepVerifier.create(result).assertNext(d -> assertSame(doc1, d)).assertNext(d -> assertSame(doc2, d)).verifyComplete();
    }

    @Test
    public void testListWithProjection() {
        final Bson projection = Projections.include("name", "status");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("name", 1);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(projection)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);

        final Flux<Document> result = executor.list(projection, filter, sort, Document.class);

        assertNotNull(result);
    }

    @Test
    public void testListWithProjectionAndOffsetCount() {
        final Bson projection = Projections.include("name");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("name", 1);
        final int offset = 5;
        final int count = 10;
        final Document doc = new Document("name", "test");

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(projection)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.skip(offset)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(count)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Flux<Document> result = executor.list(projection, filter, sort, offset, count, Document.class);

        StepVerifier.create(result).expectNext(doc).verifyComplete();
    }

    @Test
    public void testListWithObjectRowTypeNoLongerThrowsForWideDocuments() {
        final Bson projection = Projections.include("a", "b", "c");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("a", 1);
        final Document wideDoc = new Document("a", 1).append("b", 2).append("c", 3);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(projection)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(10)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, wideDoc);

        final Flux<Object> result = executor.list(projection, filter, sort, 0, 10, Object.class);

        StepVerifier.create(result).assertNext(o -> assertSame(wideDoc, o)).verifyComplete();
    }

    @Test
    public void testRepeatedSingleSelectPropNameAndNonListProjectionAndZeroCountShortCircuit() {
        final Bson filter = new Document("k", 1);
        final Document missingFieldDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439011"));
        final Document dottedDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439012")).append("address", new Document("city", "Berlin"));

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, missingFieldDoc);
        assertEquals(Collections.emptyList(), executor.list(List.of("name", "name"), filter, String.class).collectList().block());

        final Set<String> setPropNames = new LinkedHashSet<>(List.of("address.city"));
        stubEmits(mockFindPublisher, dottedDoc);
        assertEquals(List.of("Berlin"), executor.list(setPropNames, filter, String.class).collectList().block());

        final Bson emptyResultFilter = MongoCollectionSupport.EMPTY_RESULT_FILTER;
        when(mockCollection.find(emptyResultFilter)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher);
        assertEquals(Collections.emptyList(), executor.list(setPropNames, filter, 0, 0, String.class).collectList().block());
        verify(mockCollection).find(emptyResultFilter);
    }

    @Test
    public void testSplitPathPreservesEmptySegmentsAcrossQueryForSingleValueListAndDataset() {
        final Bson filter = new Document("active", true);
        final Document doc = new Document("_id", 1).append("address", new Document("", "trailingValue")).append("", new Document("", "dotOnlyValue"));

        stubSingleValueFind(filter);
        stubEmits(mockFindPublisher, doc);
        assertEquals("trailingValue", executor.queryForSingleValue("address.", filter, String.class).block());
        assertEquals("dotOnlyValue", executor.queryForSingleValue(".", filter, String.class).block());
        assertEquals(List.of("trailingValue"), executor.list(List.of("address."), filter, String.class).collectList().block());

        final Dataset ds = executor.query(List.of("address.", "."), filter, Map.class).block();
        assertEquals(1, ds.size());
        assertEquals("trailingValue", ds.get(0, 0));
        assertEquals("dotOnlyValue", ds.get(0, 1));
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    @Test
    public void testBsonValueRowTypesReadSelectedFieldAsSingleValue() {
        final Bson filter = new Document("k", 1);
        stubSingleValueFind(filter);
        final Code code = new Code("x");
        final Binary binary = new Binary(new byte[] { 1, 2 });

        stubEmits(mockFindPublisher, new Document("_id", 1).append("c", code), new Document("_id", 2));
        final Object codes = resultOrFailure(() -> executor.list(Arrays.asList("c"), filter, Code.class).collectList().block());

        stubEmits(mockFindPublisher, new Document("_id", 1).append("bin", binary), new Document("_id", 2));
        final Object binaries = resultOrFailure(() -> executor.list(Arrays.asList("bin"), filter, Binary.class).collectList().block());

        stubEmits(mockFindPublisher, new Document("_id", 1).append("a", new Document("b", code)));
        final Object nested = resultOrFailure(() -> executor.findFirst(Arrays.asList("a.b"), filter, Code.class).block());

        stubEmits(mockFindPublisher, new Document("_id", 2));
        final Object missing = resultOrFailure(() -> executor.findFirst(Arrays.asList("c"), filter, Code.class).block());

        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);
        stubEmits(mockAggregatePublisher, new Document("_id", code), new Document("_id", null));
        final Object groups = resultOrFailure(() -> executor.groupBy("a.b", Code.class).collectList().block());
        executor.groupBy("a.b", String.class);
        final ArgumentCaptor<List> pipelines = ArgumentCaptor.forClass(List.class);
        verify(mockCollection, times(2)).aggregate(pipelines.capture(), eq(Document.class));

        assertAll(() -> assertEquals(Arrays.asList(code), codes, "missing field skipped, as for String"),
                () -> assertEquals(Arrays.asList(binary), binaries, "missing field skipped, as for String"),
                () -> assertEquals(code, nested, "dotted field value"), () -> assertNull(missing, "missing field completes empty"),
                () -> assertEquals(pipelines.getAllValues().get(1), pipelines.getAllValues().get(0), "groupBy pipeline as for String"),
                () -> assertEquals(Arrays.asList(code), groups, "group keys, null key not emitted"));
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    @Test
    public void testEveryBsonValueRowTypeAndGroupRouteFollowsSingleValueRules() {
        final Bson filter = new Document("k", 1);
        stubSingleValueFind(filter);
        final Symbol symbol = new Symbol("s");
        final BsonRegularExpression regex = new BsonRegularExpression("^a", "i");
        final Code code = new Code("x");

        stubEmits(mockFindPublisher, new Document("_id", 1).append("s", symbol), new Document("_id", 2));
        final Object symbols = resultOrFailure(() -> executor.list(Arrays.asList("s"), filter, Symbol.class).collectList().block());

        stubEmits(mockFindPublisher, new Document("_id", 1).append("re", regex), new Document("_id", 2));
        final Object regexes = resultOrFailure(() -> executor.list(Arrays.asList("re"), filter, BsonRegularExpression.class).collectList().block());

        stubEmits(mockFindPublisher, new Document("_id", 2));
        final Object missing = resultOrFailure(() -> executor.findFirst(Arrays.asList("re"), filter, BsonRegularExpression.class).block());

        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenReturn(mockAggregatePublisher);
        stubEmits(mockAggregatePublisher, new Document("_id", code));
        final Object groups = resultOrFailure(() -> executor.groupBy(Arrays.asList("a.b"), Code.class).collectList().block());
        executor.groupBy(Arrays.asList("a.b"), String.class);
        executor.groupBy("a.b", BsonDocument.class);
        executor.groupBy("a.b", Map.class);
        final ArgumentCaptor<List> pipelines = ArgumentCaptor.forClass(List.class);
        verify(mockCollection, times(4)).aggregate(pipelines.capture(), eq(Document.class));

        assertAll(() -> assertEquals(Arrays.asList(symbol), symbols, "Symbol: missing field skipped, as for String"),
                () -> assertEquals(Arrays.asList(regex), regexes, "BsonRegularExpression: missing field skipped, as for String"),
                () -> assertNull(missing, "BsonRegularExpression: missing field completes empty"),
                () -> assertEquals(Arrays.asList(code), groups, "groupBy([a.b], Code) group keys"),
                () -> assertEquals(pipelines.getAllValues().get(1), pipelines.getAllValues().get(0), "groupBy([a.b], Code): pipeline as for String"),
                () -> assertEquals(pipelines.getAllValues().get(3), pipelines.getAllValues().get(2), "groupBy(a.b, BsonDocument): pipeline as for Map"),
                () -> assertEquals(2, pipelines.getAllValues().get(2).size(), "$group and $project: " + pipelines.getAllValues().get(2)));
    }

    // query (Dataset)

    @Test
    public void testQueryWithFilter() {
        final Bson filter = new Document("status", "active");
        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);

        final Mono<Dataset> result = executor.query(filter);

        assertNotNull(result);
    }

    @Test
    public void testQueryWithFilterAndRowType() {
        final Bson filter = new Document("type", "test");
        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);

        final Mono<Dataset> result = executor.query(filter, Document.class);

        assertNotNull(result);
    }

    @Test
    public void testQueryWithFilterOffsetCountForDataset() {
        final Bson filter = new Document("status", "active");
        final int offset = 0;
        final int count = 5;
        final Document doc = new Document("name", "x").append("value", 1);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(count)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Dataset> result = executor.query(filter, offset, count, Document.class);

        StepVerifier.create(result).expectNextMatches(ds -> ds.size() == 1).verifyComplete();
    }

    @Test
    public void testQueryWithNegativeOffset() {
        final Bson filter = new Document("name", "test");
        assertThrows(IllegalArgumentException.class, () -> executor.query(filter, -1, 10, Document.class));
    }

    @Test
    public void testQueryWithNegativeCount() {
        final Bson filter = new Document("name", "test");
        assertThrows(IllegalArgumentException.class, () -> executor.query(filter, 0, -1, Document.class));
    }

    @Test
    public void testQueryWithSelectPropNamesAndFilterForDataset() {
        final Collection<String> selectPropNames = Arrays.asList("name", "value");
        final Bson filter = new Document("active", true);
        final Document doc = new Document("name", "x").append("value", 1);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Dataset> result = executor.query(selectPropNames, filter, Document.class);

        StepVerifier.create(result).expectNextMatches(ds -> ds.size() == 1).verifyComplete();
    }

    @Test
    public void testQueryWithSelectPropNamesEmptyResults() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson filter = new Document("active", true);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher);

        final Mono<Dataset> result = executor.query(selectPropNames, filter, Document.class);

        StepVerifier.create(result).expectNextMatches(ds -> ds.size() == 0).verifyComplete();
    }

    @Test
    public void testQueryWithSelectPropNamesFilterOffsetCountForDataset() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson filter = new Document("active", true);
        final int offset = 0;
        final int count = 10;
        final Document doc = new Document("name", "x");

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(count)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Dataset> result = executor.query(selectPropNames, filter, offset, count, Document.class);

        StepVerifier.create(result).expectNextMatches(ds -> ds.size() == 1).verifyComplete();
    }

    @Test
    public void testQueryWithSelectPropNamesFilterSortForDataset() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("name", 1);
        final Document doc = new Document("name", "x");

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Dataset> result = executor.query(selectPropNames, filter, sort, Document.class);

        StepVerifier.create(result).expectNextMatches(ds -> ds.size() == 1).verifyComplete();
    }

    @Test
    public void testQueryWithAllParametersForDataset() {
        final Collection<String> selectPropNames = Arrays.asList("name", "value");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("createdAt", -1);
        final int offset = 10;
        final int count = 20;

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.skip(offset)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(count)).thenReturn(mockFindPublisher);

        final Mono<Dataset> result = executor.query(selectPropNames, filter, sort, offset, count, Document.class);

        assertNotNull(result);
    }

    @Test
    public void testQueryWithProjectionFilterSortForDataset() {
        final Bson projection = Projections.include("name");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("name", 1);
        final Document doc = new Document("name", "x");

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(projection)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Dataset> result = executor.query(projection, filter, sort, Document.class);

        StepVerifier.create(result).expectNextMatches(ds -> ds.size() == 1).verifyComplete();
    }

    @Test
    public void testQueryWithProjectionEmptyResults() {
        final Bson projection = Projections.include("name");
        final Bson filter = new Document("active", true);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(projection)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher);

        final Mono<Dataset> result = executor.query(projection, filter, null, Document.class);

        StepVerifier.create(result).expectNextMatches(ds -> ds.size() == 0).verifyComplete();
    }

    @Test
    public void testQueryWithProjectionAllParametersForDataset() {
        final Bson projection = Projections.include("name", "value");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("name", 1);
        final int offset = 2;
        final int count = 8;
        final Document doc = new Document("name", "x").append("value", 1);

        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(projection)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.sort(sort)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.skip(offset)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(count)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, doc);

        final Mono<Dataset> result = executor.query(projection, filter, sort, offset, count, Document.class);

        StepVerifier.create(result).expectNextMatches(ds -> ds.size() == 1).verifyComplete();
    }

    @Test
    public void testQueryWithZeroCountReturnsEmpty() {
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("name", 1);

        when(mockCollection.find(any(Bson.class))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher);

        final Mono<Dataset> result = executor.query(Projections.include("name"), filter, sort, 0, 0, Document.class);

        StepVerifier.create(result).expectNextMatches(ds -> ds.size() == 0).verifyComplete();
    }

    @Test
    public void testQueryDatasetWithInvalidRowTypeThrowsIAESynchronously() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson projection = Projections.include("name");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("name", 1);

        assertThrows(IllegalArgumentException.class, () -> executor.query(selectPropNames, filter, sort, 0, 10, String.class));
        assertThrows(IllegalArgumentException.class, () -> executor.query(projection, filter, sort, 0, 10, String.class));

        verify(mockCollection, never()).find(any(Bson.class));
    }

    @Test
    public void testQueryUnsupportedRowTypeRejectedAtCallTime() {
        for (final Class<?> rowType : List.<Class<?>> of(MutableInt.class, Pair.class)) {
            assertIaeContains("The target class must be an entity class", () -> executor.query(EMPTY_FILTER, rowType));
            assertIaeContains("The target class must be an entity class", () -> executor.query(VALUE_PROJECTION, EMPTY_FILTER, null, rowType));
            assertIaeContains("The target class must be an entity class", () -> executor.query(List.of("v"), EMPTY_FILTER, rowType));
            verify(mockCollection, never()).find(any(Bson.class));
        }
    }

    @Test
    public void testQueryDatasetDottedSelectNamesOnEveryOverloadKeepOrderAndRawNestedValues() {
        final Bson filter = new Document("status", "active");
        final Bson sort = new Document("_id", 1);
        stubFindChain(filter);
        stubEmits(mockFindPublisher, new Document("_id", 1).append("department", "eng").append("address", new Document("city", "Paris").append("zip", 75001)),
                new Document("_id", 2).append("department", "ops"),
                new Document("_id", 3).append("department", "hr").append("address", new Document("city", null)),
                new Document("_id", 4).append("department", "qa").append("address", null));
        final List<String> names = Arrays.asList("address.zip", "department", "address.city");

        for (final Class<?> rowType : Arrays.asList(Map.class, LinkedHashMap.class, Document.class, GroupRow.class)) {
            for (final Mono<Dataset> mono : Arrays.asList(executor.query(names, filter, rowType), executor.query(names, filter, 1, 3, rowType),
                    executor.query(names, filter, sort, rowType), executor.query(names, filter, sort, 1, 3, rowType))) {
                final Dataset ds = mono.block();
                assertEquals(names, ds.columnNames(), rowType.getName());
                assertEquals(Arrays.asList("eng", "ops", "hr", "qa"), ds.getColumn("department"), rowType.getName());
                assertEquals(Arrays.asList(75001, null, null, null), ds.getColumn("address.zip"), rowType.getName());
                assertEquals(Arrays.asList("Paris", null, null, null), ds.getColumn("address.city"), rowType.getName());
            }
        }

        final Dataset withId = executor.query(new LinkedHashSet<>(Arrays.asList("_id", "address.city")), filter, Map.class).block();
        assertEquals(Arrays.asList("_id", "address.city"), withId.columnNames());
        assertEquals(Arrays.asList(1, 2, 3, 4), withId.getColumn("_id"));

        stubEmits(mockFindPublisher);
        assertEquals(0, executor.query(names, filter, sort, 0, 10, Map.class).block().size());
    }

    @Test
    public void testQueryDatasetDottedSelectNameThroughArrayFailsOnEveryOverload() {
        final Bson filter = new Document("status", "active");
        final Bson sort = new Document("_id", 1);
        stubFindChain(filter);
        stubEmits(mockFindPublisher, new Document("_id", 1).append("department", "eng").append("address", new Document("city", "Paris")),
                new Document("_id", 2).append("department", "ops").append("address", Arrays.asList(new Document("city", "Rome"))));
        final List<String> names = Arrays.asList("department", "address.city");

        StepVerifier.create(executor.query(names, filter, Map.class)).expectError(ClassCastException.class).verify();
        StepVerifier.create(executor.query(names, filter, 0, 5, Document.class)).expectError(ClassCastException.class).verify();
        StepVerifier.create(executor.query(names, filter, sort, GroupRow.class)).expectError(ClassCastException.class).verify();
        StepVerifier.create(executor.query(names, filter, sort, 1, 5, Map.class)).expectError(ClassCastException.class).verify();

        final Dataset plain = executor.query(Arrays.asList("department", "address"), filter, Map.class).block();
        assertEquals(Arrays.asList("eng", "ops"), plain.getColumn("department"));
        assertEquals(Arrays.asList(new Document("city", "Rome")), plain.getColumn("address").get(1));
    }

    @Test
    public void testQueryDottedSelectNamesResultStaysMutableAndKeepsDeepPathsAndPlainColumns() {
        final Bson filter = new Document("status", "active");
        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher,
                new Document("_id", 1).append("name", "n1")
                        .append("a", new Document("b", new Document("c", 7)))
                        .append("address", new Document("city", "Paris")),
                new Document("_id", 2).append("name", "n2").append("a", new Document("b", new Document())));

        final Dataset ds = executor.query(Arrays.asList("a.b.c", "name", "address.city"), filter, Map.class).block();

        assertEquals(Arrays.asList("a.b.c", "name", "address.city"), ds.columnNames());
        assertEquals(2, ds.size());
        assertEquals(Arrays.asList(7, null), ds.getColumn("a.b.c"));
        assertEquals(Arrays.asList("n1", "n2"), ds.getColumn("name"));
        assertEquals(Arrays.asList("Paris", null), ds.getColumn("address.city"));
        assertEquals(false, ds.isFrozen());

        stubEmits(mockFindPublisher, new Document("_id", 1).append("a", new Document("b", 8)));
        StepVerifier.create(executor.query(Arrays.asList("a.b.c"), filter, Map.class)).expectError(ClassCastException.class).verify();

        stubEmits(mockFindPublisher, new Document("_id", 1).append("name", "n1").append("a", new Document("b", new Document("c", 7))));
        final Dataset single = executor.query(Arrays.asList("a.b.c", "name"), filter, Map.class).block();
        assertEquals(Arrays.asList(7), single.getColumn("a.b.c"));

        single.set(0, single.getColumnIndex("a.b.c"), 9);
        single.set(0, single.getColumnIndex("name"), "renamed");
        assertEquals(Arrays.asList(9), single.getColumn("a.b.c"));
        assertEquals(Arrays.asList("renamed"), single.getColumn("name"));
    }

    @Test
    public void testDottedSelectNameCheckToleratesNullNames() {
        final MongoCollectionExecutor exec = executorReturning(new Document("_id", 1).append("address", new Document("city", "Paris")));

        for (final List<String> names : Arrays.asList(Arrays.asList(null, "address.city"), Arrays.asList("address.city", null),
                Arrays.asList("department", null))) {
            StepVerifier.create(exec.query(names, EMPTY_FILTER, Map.class)).expectError(IllegalArgumentException.class).verify();
        }
    }

    @Test
    public void testQueryDatasetKeepsSelectNamesAsOfCallWhenCallerChangesThemBeforeSubscribing() {
        final Bson filter = new Document("status", "active");
        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, new Document("_id", 1).append("department", "eng").append("address", new Document("city", "Paris")),
                new Document("_id", 2).append("department", "ops"));

        final List<String> dottedNames = new ArrayList<>(Arrays.asList("department", "address.city"));
        final Mono<Dataset> dotted = executor.query(dottedNames, filter, Map.class);
        dottedNames.set(1, "address.zip");
        dottedNames.add("extra");

        final Set<String> plainNames = new LinkedHashSet<>(Arrays.asList("department"));
        final Mono<Dataset> plain = executor.query(plainNames, filter, GroupRow.class);
        plainNames.add("status");

        final Dataset dottedResult = dotted.block();
        final Dataset dottedAgain = dotted.block();
        final Dataset plainResult = plain.block();

        assertAll(() -> assertEquals(Arrays.asList("department", "address.city"), dottedResult.columnNames()),
                () -> assertEquals(Arrays.asList("Paris", null), dottedResult.getColumn("address.city")),
                () -> assertEquals(Arrays.asList("department", "address.city"), dottedAgain.columnNames()),
                () -> assertEquals(Arrays.asList("Paris", null), dottedAgain.getColumn("address.city")),
                () -> assertEquals(Arrays.asList("department"), plainResult.columnNames()),
                () -> assertEquals(Arrays.asList("eng", "ops"), plainResult.getColumn("department")));
    }

    @Test
    public void testSingleColumnSingleValueDatasetQueryHandlesMissingAndDottedBsonValueFields() {
        final Binary bin = new Binary(new byte[] { 4, 5, 6 });
        final Document presentDoc = new Document("_id", new ObjectId()).append("payload", bin);
        final Document missingDoc = new Document("_id", new ObjectId());

        when(mockCollection.find(EMPTY_FILTER)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, presentDoc, missingDoc);
        final Dataset flatDs = executor.query(List.of("payload"), EMPTY_FILTER, Binary.class).block();
        assertEquals(2, flatDs.size());
        assertEquals(bin, flatDs.get(0, 0));
        assertNull(flatDs.get(1, 0));

        final Document dottedDoc = new Document("_id", new ObjectId()).append("nested", new Document("script", new Code("x + 1")));
        stubEmits(mockFindPublisher, dottedDoc, missingDoc);
        final Dataset dottedDs = executor.query(List.of("nested.script"), EMPTY_FILTER, Code.class).block();
        assertEquals(2, dottedDs.size());
        assertEquals(new Code("x + 1"), dottedDs.get(0, 0));
        assertNull(dottedDs.get(1, 0));
    }

    @Test
    public void testSingleColumnBeanLikeSingleValueDatasetQueryYieldsNullForMissingField() {
        final Document presentDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439011")).append("a", "x");
        final Document datedDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439013")).append("t", new Date(0L));
        final Document missingDoc = new Document("_id", new ObjectId("507f1f77bcf86cd799439012"));

        when(mockCollection.find(EMPTY_FILTER)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, presentDoc, missingDoc);
        final Dataset holderDs = executor.query(List.of("a"), EMPTY_FILTER, Holder.class).block();
        assertEquals(List.of("a"), holderDs.columnNames());
        assertEquals("x", ((Holder<?>) holderDs.get(0, 0)).value());
        assertNull(holderDs.get(1, 0));

        stubEmits(mockFindPublisher, datedDoc, missingDoc);
        final Dataset calendarDs = executor.query(List.of("t"), EMPTY_FILTER, GregorianCalendar.class).block();
        assertEquals(0L, ((GregorianCalendar) calendarDs.get(0, 0)).getTimeInMillis());
        assertNull(calendarDs.get(1, 0));
    }

    @Test
    public void testQuerySingleSelectedFieldSingleValueRowTypeBuildsColumn() {
        final List<String> names = List.of("b");

        assertBinaryColumn(executorReturning(binaryRows()).query(names, EMPTY_FILTER, Binary.class).block(TIMEOUT));
        assertBinaryColumn(executorReturning(binaryRows()).query(names, EMPTY_FILTER, 0, 10, Binary.class).block(TIMEOUT));
        assertBinaryColumn(executorReturning(binaryRows()).query(names, EMPTY_FILTER, null, Binary.class).block(TIMEOUT));
        assertBinaryColumn(executorReturning(binaryRows()).query(names, EMPTY_FILTER, null, 0, 10, Binary.class).block(TIMEOUT));
        assertBinaryColumn(executorReturning(binaryRows()).query(new LinkedHashSet<>(names), EMPTY_FILTER, Binary.class).block(TIMEOUT));
        assertBinaryColumn(new MongoCollectionMapper<>(executorReturning(binaryRows()), Binary.class).query(names, EMPTY_FILTER).block(TIMEOUT));

        // The Dataset owns mutable storage: a column can be added and a cell set.
        final Dataset dataset = executorReturning(binaryRows()).query(names, EMPTY_FILTER, Binary.class).block(TIMEOUT);
        dataset.addColumn("c", new ArrayList<>(Arrays.asList(1, 2, 3, 4)));
        dataset.set(1, 0, BIN_4);
        assertEquals(List.of("b", "c"), dataset.columnNames());
        assertEquals(BIN_4, dataset.get(1, 0));

        // No match: the selected column is kept, with no rows.
        final Dataset empty = executorReturning(List.of()).query(names, EMPTY_FILTER, Binary.class).block(TIMEOUT);
        assertEquals(List.of("b"), empty.columnNames());
        assertEquals(0, empty.size());

        // Dotted single field: the leaf is read, a missing or null parent is a null cell.
        final List<Document> nested = Arrays.asList(new Document("a", new Document("b", BIN_1)), new Document("a", null), new Document("_id", 3));
        final Dataset dotted = executorReturning(nested).query(List.of("a.b"), EMPTY_FILTER, Binary.class).block(TIMEOUT);
        assertEquals(List.of("a.b"), dotted.columnNames());
        assertEquals(Arrays.asList(BIN_1, null, null), dotted.getColumn("a.b"));

        // A value that cannot be converted fails the Mono with the first failure.
        final ObjectId oid = new ObjectId("507f1f77bcf86cd799439011");
        assertIaeContains(oid.toHexString(),
                () -> executorReturning(Arrays.asList(new Document("b", BIN_1), new Document("b", oid), new Document("b", new ObjectId())))
                        .query(names, EMPTY_FILTER, Binary.class)
                        .block(TIMEOUT));
    }

    @Test
    public void testReadDatasetSingleColumnFastPathWrapsUnconvertibleValuesAsIllegalArgumentException() {
        final Bson filter = Filters.empty();
        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, new Document("_id", 1).append("payload", "not-binary"));

        StepVerifier.create(executor.query(List.of("payload"), filter, Binary.class)).expectErrorSatisfies(err -> {
            assertTrue(err instanceof IllegalArgumentException, String.valueOf(err));
            assertTrue(err.getMessage().contains("Binary"), err.getMessage());
        }).verify();

        stubEmits(mockFindPublisher, new Document("_id", 1).append("tz", "Not/A_Real_Zone"));

        StepVerifier.create(executor.query(List.of("tz"), filter, TimeZone.class)).expectErrorSatisfies(err -> {
            assertTrue(err instanceof IllegalArgumentException, String.valueOf(err));
            assertTrue(err.getMessage().contains("Not/A_Real_Zone") || err.getMessage().contains("tz"), err.getMessage());
        }).verify();
    }

    @Test
    public void testQuerySingleValueRowTypeNamesColumnAfterField() {
        for (final SingleValueCase c : singleValueCases()) {
            final List<Document> projected = List.of(new Document("v", c.stored()));
            final List<Document> stored = List.of(new Document("_id", 1).append("v", c.stored()));

            assertSingleColumn(c, "v", executorReturning(projected).query(VALUE_PROJECTION, EMPTY_FILTER, null, c.rowType()).block(TIMEOUT));
            assertSingleColumn(c, "v", executorReturning(projected).query(VALUE_PROJECTION, EMPTY_FILTER, null, 0, 10, c.rowType()).block(TIMEOUT));
            assertSingleColumn(c, "v",
                    new MongoCollectionMapper<>(executorReturning(projected), c.rowType()).query(VALUE_PROJECTION, EMPTY_FILTER, null).block(TIMEOUT));
            assertSingleColumn(c, "v", executorReturning(stored).query(List.of("v"), EMPTY_FILTER, c.rowType()).block(TIMEOUT));
            assertSingleColumn(c, "v", executorReturning(stored).query(List.of("v"), EMPTY_FILTER, null, 0, 10, c.rowType()).block(TIMEOUT));
        }
    }

    @Test
    public void testQuerySingleValueRowTypeRejectsDocumentsWithMoreThanOneField() {
        for (final SingleValueCase c : singleValueCases()) {
            final List<Document> stored = List.of(new Document("_id", 1).append("v", c.stored()));

            assertIaeContains("against the columns [_id, v]: a scalar row needs exactly one column",
                    () -> executorReturning(stored).query(EMPTY_FILTER, c.rowType()).block(TIMEOUT));
            assertIaeContains("against the columns [_id, v]: a scalar row needs exactly one column",
                    () -> executorReturning(stored).query(EMPTY_FILTER, 0, 10, c.rowType()).block(TIMEOUT));
            assertIaeContains("against the columns [_id, v]: a scalar row needs exactly one column",
                    () -> executorReturning(stored).query(List.of(), EMPTY_FILTER, c.rowType()).block(TIMEOUT));
            assertIaeContains("against the columns [_id, v]: a scalar row needs exactly one column",
                    () -> new MongoCollectionMapper<>(executorReturning(stored), c.rowType()).query(EMPTY_FILTER).block(TIMEOUT));
            assertIaeContains("Cannot convert document with multiple non-_id fields to single-value type",
                    () -> executorReturning(stored).query(List.of("v", "w"), EMPTY_FILTER, c.rowType()).block(TIMEOUT));
            assertIaeContains("Cannot convert document with multiple non-_id fields to single-value type",
                    () -> executorReturning(List.of(new Document("v", c.stored()).append("w", c.stored())))
                            .query(new Document("_id", 0), EMPTY_FILTER, null, c.rowType())
                            .block(TIMEOUT));
        }

        final Dataset idOnly = executorReturning(List.of(new Document("_id", 7))).query(EMPTY_FILTER, Holder.class).block(TIMEOUT);
        assertEquals(List.of("_id"), idOnly.columnNames());
        assertEquals(7, ((Holder<?>) idOnly.get(0, 0)).value());
    }

    @Test
    public void testDatasetQueriesAreColdAndEachSubscriptionCollectsItsOwnRows() {
        final Document a = new Document("_id", 1).append("name", "a").append("addr", new Document("city", "x"));
        final Document b = new Document("_id", 2).append("name", "b").append("addr", new Document("city", "y"));

        final FakeCollection inferred = new FakeCollection(a, b);
        final List<Dataset> inferredResults = subscribeTwice(inferred, new MongoCollectionExecutor(inferred.collection()).query(ANY_FILTER));
        assertEquals(Arrays.asList("_id", "name", "addr"), inferredResults.get(1).columnNames());
        assertEquals(2, inferredResults.get(1).size());
        assertEquals(inferredResults.get(0).getColumn("name"), inferredResults.get(1).getColumn("name"));

        final FakeCollection named = new FakeCollection(a, b);
        final List<Dataset> namedResults = subscribeTwice(named,
                new MongoCollectionExecutor(named.collection()).query(Arrays.asList("name", "addr.city"), ANY_FILTER, Document.class));
        assertEquals(Arrays.asList("name", "addr.city"), namedResults.get(1).columnNames());
        assertEquals(Arrays.asList("x", "y"), namedResults.get(1).getColumn("addr.city"));
        assertEquals(namedResults.get(0).getColumn("addr.city"), namedResults.get(1).getColumn("addr.city"));

        final FakeCollection single = new FakeCollection(a, b);
        final List<Dataset> singleResults = subscribeTwice(single,
                new MongoCollectionExecutor(single.collection()).query(Arrays.asList("name"), ANY_FILTER, Holder.class));
        assertEquals(Arrays.asList("name"), singleResults.get(1).columnNames());
        assertEquals(2, singleResults.get(0).size());
        assertEquals(2, singleResults.get(1).size());

        final FakeCollection beans = new FakeCollection(a, b);
        final List<Dataset> beanResults = subscribeTwice(beans,
                new MongoCollectionExecutor(beans.collection()).query(Arrays.asList("name"), ANY_FILTER, Item.class));
        assertEquals(Arrays.asList("a", "b"), beanResults.get(0).getColumn("name"));
        assertEquals(Arrays.asList("a", "b"), beanResults.get(1).getColumn("name"));

        final FakeCollection dotted = new FakeCollection(a, b);
        final List<Dataset> dottedResults = subscribeTwice(dotted,
                new MongoCollectionExecutor(dotted.collection()).query(Arrays.asList("name", "addr.city"), ANY_FILTER, Item.class));
        assertEquals(Arrays.asList("x", "y"), dottedResults.get(0).getColumn("addr.city"));
        assertEquals(Arrays.asList("x", "y"), dottedResults.get(1).getColumn("addr.city"));
    }

    @Test
    public void testNullSelectedNameSignalsOnSubscriptionAlsoForZeroCount() {
        for (final Class<?> rowType : Arrays.<Class<?>> asList(Document.class, Item.class)) {
            final FakeCollection fake = new FakeCollection();
            final Mono<Dataset> mono = new MongoCollectionExecutor(fake.collection()).query(Arrays.asList((String) null), ANY_FILTER, null, 0, 0, rowType);

            assertEquals(0, fake.subscriptions);
            final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> mono.block(TIMEOUT), rowType::getName);
            assertTrue(error.getMessage().contains("column name"), error.getMessage());
        }
    }

    @Test
    public void testQueryWithNullColumnNameShortCircuitsBeforeHittingCollection() {
        final Bson filter = Filters.eq("active", true);
        final Mono<Dataset> mono = executor.query(Arrays.asList("a", null), filter, Document.class);
        final Mono<Dataset> singleNullMono = executor.query(Arrays.asList((String) null), filter, Document.class);

        final IllegalArgumentException first = assertThrows(IllegalArgumentException.class, mono::block);
        final IllegalArgumentException second = assertThrows(IllegalArgumentException.class, mono::block);
        final IllegalArgumentException third = assertThrows(IllegalArgumentException.class, singleNullMono::block);

        assertTrue(first.getMessage().contains("column name"), first.getMessage());
        assertTrue(third.getMessage().contains("column name"), third.getMessage());
        assertNotSame(first, second);
        verifyNoInteractions(mockCollection);
    }

    @Test
    public void testQueryDuplicatedSelectedNamesSingleValueRowTypeSignalsDuplicate() {
        final List<String> names = List.of("b", "b");
        final Document row = new Document("_id", new ObjectId("507f1f77bcf86cd799439011")).append("b", BIN_1);

        for (final Class<?> rowType : List.of(Binary.class, Holder.class)) {
            assertIaeContains("Duplicated column names found in: [b, b]",
                    () -> executorReturning(List.of(row)).query(names, EMPTY_FILTER, rowType).block(TIMEOUT));
            assertIaeContains("Duplicated column names found in: [b, b]",
                    () -> executorReturning(List.of()).query(names, EMPTY_FILTER, rowType).block(TIMEOUT));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testQueryDuplicatedSelectedNamesRejectedWithoutSubscribing() {
        for (final List<String> names : List.of(List.of("b", "b"), List.of("a.b", "a.b"), List.of("b", "a.b", "b"))) {
            final String expected = "Duplicated column names found in: " + names;

            for (final Class<?> rowType : List.of(Binary.class, Holder.class, Map.class, Document.class)) {
                final MongoCollection<Document> collection = mock(MongoCollection.class);
                final MongoCollectionExecutor exec = new MongoCollectionExecutor(collection);
                final List<Mono<Dataset>> monos = List.of(exec.query(names, EMPTY_FILTER, rowType), exec.query(names, EMPTY_FILTER, 0, 10, rowType),
                        exec.query(names, EMPTY_FILTER, null, rowType), exec.query(names, EMPTY_FILTER, null, 0, 10, rowType),
                        exec.query(names, EMPTY_FILTER, null, 0, 0, rowType));

                for (final Mono<Dataset> mono : monos) {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mono.block(TIMEOUT));
                    assertEquals(expected, e.getMessage());
                }

                verifyNoInteractions(collection);
            }

            final MongoCollection<Document> collection = mock(MongoCollection.class);
            final MongoCollectionMapper<Document> mapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection), Document.class);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mapper.query(names, EMPTY_FILTER).block(TIMEOUT));
            assertEquals(expected, e.getMessage());
            verifyNoInteractions(collection);
        }

        // Neighbours: distinct names still run the query, and a Set can hold no duplicate.
        assertEquals(List.of("b", "a.b"),
                executorReturning(List.of(new Document("b", 1))).query(List.of("b", "a.b"), EMPTY_FILTER, Map.class).block(TIMEOUT).columnNames());
        assertEquals(List.of("b"),
                executorReturning(binaryRows()).query(new LinkedHashSet<>(List.of("b", "b")), EMPTY_FILTER, Binary.class).block(TIMEOUT).columnNames());
    }

    @Test
    public void testQueryDuplicatedNamesSignalsFreshExceptionPerSubscriptionWithoutReachingCollection() {
        final Mono<Dataset> mono = executor.query(List.of("a", "a"), EMPTY_FILTER, Map.class);

        final IllegalArgumentException first = assertThrows(IllegalArgumentException.class, () -> mono.block(TIMEOUT));
        final IllegalArgumentException second = assertThrows(IllegalArgumentException.class, () -> mono.block(TIMEOUT));

        assertNotSame(first, second);
        assertTrue(second.getMessage().contains("Duplicated column names found in: [a, a]"), second.getMessage());
        assertTrue(second.getSuppressed().length <= 1, "suppressed: " + List.of(second.getSuppressed()));
        assertEquals(first.getSuppressed().length, second.getSuppressed().length);
        verifyNoInteractions(mockCollection);
    }

    // Helpers & fixture types

    private static List<Document> binaryRows() {
        return Arrays.asList(new Document("_id", 1).append("b", BIN_1), new Document("_id", 2), new Document("_id", 3).append("b", null),
                new Document("_id", 4).append("b", BIN_4));
    }

    private static void assertBinaryColumn(final Dataset dataset) {
        assertEquals(List.of("b"), dataset.columnNames());
        assertEquals(Arrays.asList(BIN_1, null, null, BIN_4), dataset.getColumn("b"));
    }

    private static List<SingleValueCase> singleValueCases() {
        final Binary binary = new Binary(new byte[] { 1, 2 });

        return List.of(new SingleValueCase(Holder.class, "x", cell -> assertEquals("x", ((Holder<?>) cell).value())),
                new SingleValueCase(MutableBoolean.class, true, cell -> assertTrue(((MutableBoolean) cell).value())),
                new SingleValueCase(Triple.class, List.of(1, 2, 3), cell -> assertEquals(Triple.of(1, 2, 3), cell)),
                new SingleValueCase(Binary.class, binary, cell -> assertEquals(binary, cell)),
                new SingleValueCase(BsonString.class, "s", cell -> assertEquals(new BsonString("s"), cell)),
                new SingleValueCase(GregorianCalendar.class, new Date(86_400_000L), cell -> {
                    final GregorianCalendar calendar = (GregorianCalendar) cell;
                    assertEquals(86_400_000L, calendar.getTimeInMillis());
                    assertEquals("UTC", calendar.getTimeZone().getID());
                }),
                new SingleValueCase(ByteBuffer.class, new Binary(new byte[] { 1, 2, 3 }), cell -> assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, 3 }), cell)),
                new SingleValueCase(TimeZone.class, "Asia/Tokyo", cell -> assertEquals("Asia/Tokyo", ((TimeZone) cell).getID())));
    }

    private static void assertSingleColumn(final SingleValueCase c, final String column, final Dataset dataset) {
        assertEquals(List.of(column), dataset.columnNames(), c.rowType().getName());
        assertEquals(1, dataset.size(), c.rowType().getName());
        assertInstanceOf(c.rowType(), dataset.get(0, 0), c.rowType().getName());
        c.cellCheck().accept(dataset.get(0, 0));
    }

    private static <T> List<T> subscribeTwice(final FakeCollection fake, final Mono<T> mono) {
        assertEquals(0, fake.subscriptions, "nothing may be fetched before subscription");

        final List<T> results = Arrays.asList(mono.block(TIMEOUT), mono.block(TIMEOUT));
        assertEquals(2, fake.subscriptions, "each subscription runs the query again");
        return results;
    }

    private static Object resultOrFailure(final Supplier<?> call) {
        try {
            return call.get();
        } catch (final RuntimeException e) {
            return e;
        }
    }

    private record SingleValueCase(Class<?> rowType, Object stored, Consumer<Object> cellCheck) {
    }

    public static class Item {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    private static final class FakeCollection {
        final List<Document> rows;
        final List<String> calls = new ArrayList<>();
        int subscriptions;

        FakeCollection(final Document... rows) {
            this.rows = Arrays.asList(rows);
        }

        @SuppressWarnings("unchecked")
        MongoCollection<Document> collection() {
            final InvocationHandler handler = (proxy, method, args) -> {
                final String name = method.getName();
                calls.add(name);

                switch (name) {
                    case "find":
                        return publisher(FindPublisher.class);
                    case "aggregate":
                        return publisher(AggregatePublisher.class);
                    case "toString":
                        return "FakeCollection";
                    case "hashCode":
                        return System.identityHashCode(proxy);
                    case "equals":
                        return proxy == args[0];
                    default:
                        throw new UnsupportedOperationException(name);
                }
            };

            return (MongoCollection<Document>) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { MongoCollection.class }, handler);
        }

        @SuppressWarnings("unchecked")
        <P extends Publisher<Document>> P publisher(final Class<P> type) {
            final Object[] self = new Object[1];
            final InvocationHandler handler = (proxy, method, args) -> {
                final String name = method.getName();

                if ("subscribe".equals(name)) {
                    subscriptions++;
                    Flux.fromIterable(rows).subscribe((Subscriber<? super Document>) args[0]);
                    return null;
                } else if ("toString".equals(name)) {
                    return type.getSimpleName();
                } else if ("hashCode".equals(name)) {
                    return System.identityHashCode(proxy);
                } else if ("equals".equals(name)) {
                    return proxy == args[0];
                } else if (method.getReturnType().isInstance(self[0])) {
                    calls.add(type.getSimpleName() + "." + name);
                    return self[0];
                }

                throw new UnsupportedOperationException(name);
            };

            self[0] = Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { type }, handler);
            return (P) self[0];
        }
    }
}
