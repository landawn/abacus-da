package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.Map;
import java.util.SimpleTimeZone;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.mongodb.MongoCollectionSupport;
import com.landawn.abacus.da.mongodb.MongoDBBase;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableBoolean;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Triple;
import com.landawn.abacus.util.function.Function;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.model.Updates;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

public class MongoCollectionExecutorTest extends MongoCollectionExecutorTestSupport {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private static final List<Class<?>> ROW_TYPES = Arrays.asList(String.class, int.class, Integer.class, boolean.class, Date.class, byte[].class,
            ObjectId.class, Decimal128.class, Binary.class, Code.class, CodeWithScope.class, Symbol.class, BsonString.class, BsonInt32.class, BsonBinary.class,
            BsonRegularExpression.class, BsonNull.class, BsonValue.class, BsonArray.class, BsonDocument.class, RawBsonDocument.class, Document.class, Map.class,
            Object.class, Bson.class, Object[].class, String[].class, List.class, Holder.class, MutableBoolean.class, Triple.class, GregorianCalendar.class,
            ByteBuffer.class, TimeZone.class, SimpleTimeZone.class, SimpleItem.class);

    // Construction & coll()

    @Test
    public void testConstructorAcceptsCollection() {
        final MongoCollectionExecutor exec = new MongoCollectionExecutor(mockCollection);
        assertSame(mockCollection, exec.coll());
    }

    @Test
    public void testNullConstructorValidationOnExecutorAndMapper() {
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionExecutor(null));
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(null, SimpleItem.class));
        assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(executor, null));
    }

    // Eager argument validation & validation order

    @Test
    public void testReactiveDriverFactoriesRejectNullArgumentsSynchronously() {
        assertThrows(IllegalArgumentException.class, () -> executor.watch((Class<Document>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.watch((List<? extends Bson>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.watch(List.of(), null));
        assertThrows(IllegalArgumentException.class, () -> executor.distinct("category", (Class<String>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.aggregate(null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.mapReduce("", "function(k, v) { return 1; }", Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.mapReduce("function() { emit(1, 1); }", "", Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.query(Arrays.asList("name"), new Document(), null, 0, 1, null));

        verify(mockCollection, never()).aggregate(anyList(), eq(Document.class));
        verify(mockCollection, never()).find(any(Bson.class));
    }

    @Test
    public void testReadMethodsRejectNullFilterWithIAE() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson sort = new Document("name", 1);
        final Bson projection = new Document("name", 1);

        // findFirst family
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst((Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst(selectPropNames, (Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst(selectPropNames, (Bson) null, sort, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst(projection, (Bson) null, sort, Document.class));

        // list family
        assertThrows(IllegalArgumentException.class, () -> executor.list((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.list((Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.list((Bson) null, 0, 10, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.list(selectPropNames, (Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.list(selectPropNames, (Bson) null, sort, 0, 10, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.list(projection, (Bson) null, sort, 0, 10, Document.class));

        // query family
        assertThrows(IllegalArgumentException.class, () -> executor.query((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.query((Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.query((Bson) null, 0, 10, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.query(selectPropNames, (Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.query(selectPropNames, (Bson) null, sort, 0, 10, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.query(projection, (Bson) null, sort, 0, 10, Document.class));

        // count / exists / queryForSingleValue / distinct
        assertThrows(IllegalArgumentException.class, () -> executor.count((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.count((Bson) null, new CountOptions()));
        assertThrows(IllegalArgumentException.class, () -> executor.exists((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue("name", (Bson) null, String.class));
        assertThrows(IllegalArgumentException.class, () -> executor.distinct("name", (Bson) null, String.class));

        verify(mockCollection, never()).find(any(Bson.class));
        verify(mockCollection, never()).countDocuments(any(Bson.class));
    }

    @Test
    public void testValidatesReadArgumentsBeforeCreatingPublisher() {
        assertIaeContains("filter", () -> executor.list((Bson) null, -1, -1, null));
        assertIaeContains("offset", () -> executor.list(new Document(), -1, -1, null));
        assertIaeContains("count", () -> executor.list(new Document(), 0, -1, null));
        assertIaeContains("rowType", () -> executor.list(new Document(), 0, 0, null));
        verifyNoInteractions(mockCollection);
    }

    @Test
    public void testValidatesAllBatchElementsBeforeConvertingBeansOrCreatingPublisher() {
        final CountingBean bean = new CountingBean();

        assertThrows(IllegalArgumentException.class, () -> executor.insertMany(Arrays.asList(bean, null)));
        assertThrows(IllegalArgumentException.class, () -> executor.bulkInsert(Arrays.asList(bean, null)));
        assertThrows(IllegalArgumentException.class, () -> executor.updateMany(new Document(), Arrays.asList(bean, null)));
        assertThrows(IllegalArgumentException.class, () -> executor.bulkWrite(Arrays.asList(new InsertOneModel<>(new Document()), null)));

        assertEquals(0, bean.readCount);
        verifyNoInteractions(mockCollection);
    }

    @Test
    public void testValidatesWritePayloadBeforeResultType() {
        assertIaeContains("filter", () -> executor.findOneAndDelete(null, (Class<?>) null));
        assertIaeContains("update", () -> executor.findOneAndUpdate(new Document(), (Object) null, (Class<?>) null));
        assertIaeContains("objList", () -> executor.findOneAndUpdate(new Document(), (Collection<?>) null, (Class<?>) null));
        assertIaeContains("replacement", () -> executor.findOneAndReplace(new Document(), null, (Class<?>) null));
        verifyNoInteractions(mockCollection);
    }

    // Deferred null property validation & internal row-mapping helpers

    @Test
    public void testSelectedNullPropertyFailureIsDeferredUntilScalarRowIsEmitted() {
        final Document row = new Document("value", "test");
        when(mockCollection.find(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any())).thenReturn(mockFindPublisher);
        when(mockFindPublisher.limit(1)).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, row);

        final Mono<String> result = executor.findFirst(Collections.singletonList(null), new Document(), String.class);
        assertIaeContains("propName", result::block);
        assertSame(row, executor.findFirst(Collections.singletonList(null), new Document(), Document.class).block());

        stubEmits(mockFindPublisher);
        assertNull(executor.findFirst(Collections.singletonList(null), new Document(), String.class).block());
    }

    @Test
    public void testDeferredNullPropNameInListThrowsOnlyWhenMappingNonNullRow() {
        final Bson filter = new Document();
        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, new Document("_id", 1));

        // Building the cold Flux with a singleton null propName must not throw eagerly at call time.
        final Flux<String> coldFlux = executor.list(Collections.singletonList(null), filter, String.class);
        StepVerifier.create(coldFlux).expectError(IllegalArgumentException.class).verify();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testProjectionMappersDistinguishMissingRowsFromInvalidPropertyNames() throws Exception {
        final Method selected = MongoCollectionExecutor.class.getDeclaredMethod("toEntity", Class.class, Collection.class);
        selected.setAccessible(true);
        final Function<Document, String> invalid = (Function<Document, String>) selected.invoke(null, String.class, Collections.singletonList(null));
        final Function<Document, String> nested = (Function<Document, String>) selected.invoke(null, String.class, List.of("person.name"));
        final Document row = new Document("person", new Document("name", "Ada"));

        assertNull(invalid.apply(null));
        assertIaeContains("propName", () -> invalid.apply(row));
        assertNull(nested.apply(null));
        assertNull(nested.apply(new Document()));
        assertEquals("Ada", nested.apply(row));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testObjectTargetPreservesEntireDocumentEvenForSingleField() throws Exception {
        final Method plain = MongoCollectionExecutor.class.getDeclaredMethod("toEntity", Class.class);
        plain.setAccessible(true);
        final Function<Document, Object> mapper = (Function<Document, Object>) plain.invoke(null, Object.class);
        final Document row = new Document("name", "Ada");

        assertSame(row, mapper.apply(row));
        row.append("age", 35);
        assertSame(row, mapper.apply(row));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testNullDocumentMappersReturnNull() throws Exception {
        final Method selected = MongoCollectionExecutor.class.getDeclaredMethod("toEntity", Class.class, Collection.class);
        final Method plain = MongoCollectionExecutor.class.getDeclaredMethod("toEntity", Class.class);
        selected.setAccessible(true);
        plain.setAccessible(true);

        final Function<Document, String> selectedMapper = (Function<Document, String>) selected.invoke(null, String.class, List.of("name"));
        final Function<Document, String> plainMapper = (Function<Document, String>) plain.invoke(null, String.class);

        assertNull(selectedMapper.apply(null));
        assertNull(plainMapper.apply(null));
        assertNull(plainMapper.apply(new Document()));
    }

    @Test
    public void testSingleValueRoutingMatchesReadRowAndExecutorRules() throws Exception {
        final Method isSingleValueType = MongoCollectionExecutor.class.getDeclaredMethod("isSingleValueType", Class.class);
        isSingleValueType.setAccessible(true);

        for (final Class<?> type : ROW_TYPES) {
            final boolean oneValue = readAsOneValue(type);
            final boolean executorSingleValue = (Boolean) isSingleValueType.invoke(null, type);

            assertEquals(oneValue, executorSingleValue, type::getName);
            assertEquals(!type.isAssignableFrom(Document.class) && oneValue, MongoCollectionSupport.isSingleValueRowType(type), type::getName);
        }

        assertTrue((Boolean) isSingleValueType.invoke(null, TimeZone.class));
        assertTrue((Boolean) isSingleValueType.invoke(null, SimpleTimeZone.class));
        assertTrue(MongoCollectionSupport.isSingleValueRowType(TimeZone.class));
        assertTrue(MongoCollectionSupport.isSingleValueRowType(SimpleTimeZone.class));
    }

    // Projection & subscription boundaries

    @Test
    public void testEachSubscriptionReadsCellsAsRowsArriveAndOwnsItsResult() {
        final Binary first = new Binary(new byte[] { 1 });
        final Binary last = new Binary(new byte[] { 2 });
        // Reuse one document to ensure the previous row's value has already been extracted before the next signal.
        final Flux<Document> rows = Flux.defer(() -> {
            final Document row = new Document("_id", 17);
            return Flux.range(0, 3).map(index -> {
                row.put("a", index == 1 ? null : new Document("b", index == 0 ? first : last));
                return row;
            });
        });

        final Mono<Dataset> result = projectedBinaryColumn(rows);
        final Dataset one = result.block(TIMEOUT);
        assertEquals(Arrays.asList(first, null, last), one.getColumn("a.b"));
        one.set(0, 0, null);
        assertEquals(Arrays.asList(first, null, last), result.block(TIMEOUT).getColumn("a.b"));
    }

    @Test
    public void testDriverFailuresStillTakePrecedenceOverConversionErrors() {
        final Document invalid = new Document("a", new Document("b", new ObjectId()));
        final IllegalStateException failure = new IllegalStateException("fetch failed");
        final Mono<Dataset> result = projectedBinaryColumn(Flux.concat(Flux.just(invalid), Flux.error(failure)));

        StepVerifier.create(result).expectErrorMatches(error -> error == failure).verify(TIMEOUT);
    }

    @Test
    public void testRetryStartsWithFreshColumnsAfterAnEmbeddedPathFails() {
        final Document filter = new Document();
        final AtomicInteger subscriptions = new AtomicInteger();
        final Binary binary = new Binary(new byte[] { 7 });
        final Document valid = new Document("a", new Document("b", binary));
        // The first read has already accumulated one row when the malformed parent arrives.
        stubRows(filter, Flux.defer(() -> subscriptions.getAndIncrement() % 2 == 0 ? Flux.just(valid, new Document("a", 42)) : Flux.just(valid)));
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);

        for (final Class<?> type : List.of(Document.class, Map.class, Binary.class)) {
            final Mono<Dataset> result = executor.query(List.of("a.b"), filter, type);
            final Dataset recovered = result.retry(1).block(TIMEOUT);
            assertEquals(List.of(binary), recovered.getColumn("a.b"));
        }
        assertEquals(6, subscriptions.get());
    }

    @Test
    public void testInaccessibleSubtypeReportsRequestedTypeInsteadOfEmittingSuperclass() {
        final Document filter = new Document();
        stubRows(filter, Flux.just(new Document("data", new Binary(new byte[] { 1 }))));
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);

        final Flux<InternalBinary> rows = executor.list(List.of("data"), filter, InternalBinary.class);
        StepVerifier.create(rows)
                .expectErrorMatches(error -> error instanceof IllegalArgumentException && error.getMessage().contains(InternalBinary.class.getSimpleName()))
                .verify(TIMEOUT);
    }

    @Test
    public void testRawColumnsUseEachSignalOnceAndEverySubscriberGetsFreshStorage() {
        final Document filter = new Document("active", true);
        final Flux<Document> rows = Flux.defer(() -> {
            final Document row = new Document();
            return Flux.range(0, 3).map(index -> {
                row.clear();
                return index == 1 ? row.append("nested", new Document("v", 8)) : row.append("x", index);
            });
        });
        stubRows(filter, rows);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);

        final Mono<Dataset> inferred = executor.query(filter);
        final Mono<Dataset> selected = executor.query(List.of("nested.v", "x"), filter, Map.class);
        for (int i = 0; i < 2; i++) {
            final Dataset full = inferred.block(TIMEOUT);
            final Dataset projection = selected.block(TIMEOUT);
            assertEquals(List.of("x", "nested"), full.columnNames());
            assertEquals(Arrays.asList(0, null, 2), full.getColumn("x"));
            assertEquals(Arrays.asList(null, new Document("v", 8), null), full.getColumn("nested"));
            assertEquals(Arrays.asList(null, 8, null), projection.getColumn("nested.v"));
            assertEquals(full.getColumn("x"), projection.getColumn("x"));
            full.set(0, 0, 10);
            projection.set(1, 0, 12);
        }
    }

    @Test
    public void testProjectedRecordColumnsKeepIdentifierPrecedenceAndColumnCaseAcrossSubscriptions() {
        final Document filter = new Document();
        final ObjectId id = new ObjectId();
        final Document row = new Document("_id", id).append("UPC", "5").append("upc", "6");
        stubRows(filter, Flux.just(row, new Document(row).append("productId", "stored"), new Document("productId", null).append("_id", id)));
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);

        final List<String> names = List.of("_id", "UPC", "upc");
        final Mono<Dataset> result = executor.query(names, filter, Product.class);
        for (int i = 0; i < 2; i++) {
            final Dataset dataset = result.block(TIMEOUT);
            assertEquals(names, dataset.columnNames());
            assertEquals(Arrays.asList(id.toHexString(), "stored", null), dataset.getColumn("_id"));
            assertEquals(Arrays.asList(5, 5, null), dataset.getColumn("UPC"));
            assertEquals(Arrays.asList(6, 6, null), dataset.getColumn("upc"));
            dataset.set(0, 0, null);
        }
    }

    // Offline codec timing

    @Test
    public void testCodecFailureDriverBuiltExpressionThrowsAtCallTimeDocumentDoesNot() {
        final MongoClientSettings settings = MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString("mongodb://localhost:1/?serverSelectionTimeoutMS=200&connectTimeoutMS=200"))
                .build();

        try (MongoClient client = MongoClients.create(settings)) {
            final MongoCollectionExecutor ex = new MongoDB(client.getDatabase("test")).collectionExecutor("codec_timing");
            final UUID uuid = UUID.randomUUID();

            assertThrows(CodecConfigurationException.class, () -> ex.count(Filters.eq("u", uuid)));
            assertThrows(CodecConfigurationException.class, () -> ex.exists(Filters.eq("u", uuid)));
            assertThrows(CodecConfigurationException.class, () -> ex.deleteMany(Filters.eq("u", uuid)));
            assertThrows(CodecConfigurationException.class, () -> ex.updateOne(Filters.eq("a", 1), Updates.set("u", uuid)));

            assertNotNull(ex.count(new Document("u", uuid)));
            assertNotNull(ex.exists(new Document("u", uuid)));
            assertNotNull(ex.insertOne(new Document("u", uuid)));
            assertNotNull(ex.updateOne(Filters.eq("a", 1), new Document("u", uuid)));
            assertNotNull(ex.bulkInsert(List.of(new Document("u", uuid))));
        }
    }

    // Helpers & fixture types

    private static boolean readAsOneValue(final Class<?> type) throws Exception {
        final Method isBeanRowType = MongoDBBase.class.getDeclaredMethod("isBeanRowType", Class.class);
        isBeanRowType.setAccessible(true);
        final Type<?> t = N.typeOf(type);

        return !(t.isObjectArray() || t.isCollection() || t.isMap() || (Boolean) isBeanRowType.invoke(null, type));
    }

    private Mono<Dataset> projectedBinaryColumn(final Flux<Document> rows) {
        final Document filter = new Document();
        stubRows(filter, rows);
        when(mockFindPublisher.projection(any(Bson.class))).thenReturn(mockFindPublisher);

        return executor.query(List.of("a.b"), filter, Binary.class);
    }

    @SuppressWarnings("unchecked")
    private void stubRows(final Document filter, final Flux<Document> rows) {
        when(mockCollection.find(filter)).thenReturn(mockFindPublisher);
        doAnswer(call -> {
            rows.subscribe((Subscriber<? super Document>) call.getArgument(0));
            return null;
        }).when(mockFindPublisher).subscribe(any());
    }

    public static class SimpleItem {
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

    public record Product(@Id String productId, @Column(name = "UPC") Integer high, @Column(name = "upc") Integer low) {
    }

    // The public constructor belongs to a class that the codec in the parent package cannot access.
    private static final class InternalBinary extends Binary {
        private static final long serialVersionUID = 1L;

        public InternalBinary(final byte[] data) {
            super(data);
        }
    }
}
