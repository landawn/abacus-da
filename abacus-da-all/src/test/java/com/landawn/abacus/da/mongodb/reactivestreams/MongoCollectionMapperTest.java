package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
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
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.quality.Strictness;
import org.reactivestreams.Subscriber;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.da.mongodb.MongoMappingFixtures;
import com.landawn.abacus.da.mongodb.NullGroupKeyStages;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.u.Nullable;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.DeleteOptions;
import com.mongodb.client.model.EstimatedDocumentCountOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndDeleteOptions;
import com.mongodb.client.model.FindOneAndReplaceOptions;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.InsertManyOptions;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.model.InsertOneOptions;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.WriteModel;
import com.mongodb.client.result.DeleteResult;
import com.mongodb.client.result.UpdateResult;
import com.mongodb.reactivestreams.client.AggregatePublisher;
import com.mongodb.reactivestreams.client.ChangeStreamPublisher;
import com.mongodb.reactivestreams.client.FindPublisher;
import com.mongodb.reactivestreams.client.MongoCollection;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

public class MongoCollectionMapperTest extends MockitoTestBase {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final Bson KEY_FILTER = Filters.eq("k", 1);
    private static final String HEX_ID = "507f1f77bcf86cd799439011";
    private static final ObjectId ID1 = new ObjectId("507f1f77bcf86cd799439011");
    private static final ObjectId ID2 = new ObjectId("507f1f77bcf86cd799439012");
    private static final ObjectId ID3 = new ObjectId("507f1f77bcf86cd799439013");
    private static final Date UTC_MIDNIGHT = new Date(LocalDate.of(2024, 3, 5).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());

    @Mock
    private MongoCollectionExecutor mockExecutor;

    private MongoCollectionMapper<TestEntity> mapper;

    @BeforeEach
    public void setUp() {
        mapper = new MongoCollectionMapper<>(mockExecutor, TestEntity.class);
    }

    // collectionExecutor()

    @Test
    public void testCollExecutor() {
        assertEquals(mockExecutor, mapper.collectionExecutor());
    }

    // exists

    @Test
    public void testExistsWithStringObjectId() {
        when(mockExecutor.exists(HEX_ID)).thenReturn(Mono.just(true));

        StepVerifier.create(mapper.exists(HEX_ID)).expectNext(true).verifyComplete();

        verify(mockExecutor).exists(HEX_ID);
    }

    @Test
    public void testExistsWithObjectId() {
        final ObjectId objectId = new ObjectId();
        when(mockExecutor.exists(objectId)).thenReturn(Mono.just(false));

        StepVerifier.create(mapper.exists(objectId)).expectNext(false).verifyComplete();

        verify(mockExecutor).exists(objectId);
    }

    @Test
    public void testExistsWithFilter() {
        final Bson filter = new Document("status", "active");
        when(mockExecutor.exists(filter)).thenReturn(Mono.just(true));

        StepVerifier.create(mapper.exists(filter)).expectNext(true).verifyComplete();

        verify(mockExecutor).exists(filter);
    }

    // count & estimatedDocumentCount

    @Test
    public void testCount() {
        when(mockExecutor.count()).thenReturn(Mono.just(100L));

        StepVerifier.create(mapper.count()).expectNext(100L).verifyComplete();

        verify(mockExecutor).count();
    }

    @Test
    public void testCountWithFilter() {
        final Bson filter = new Document("type", "premium");
        when(mockExecutor.count(filter)).thenReturn(Mono.just(25L));

        StepVerifier.create(mapper.count(filter)).expectNext(25L).verifyComplete();

        verify(mockExecutor).count(filter);
    }

    @Test
    public void testCountWithFilterAndOptions() {
        final Bson filter = new Document("active", true);
        final CountOptions options = new CountOptions().limit(50);
        when(mockExecutor.count(filter, options)).thenReturn(Mono.just(50L));

        StepVerifier.create(mapper.count(filter, options)).expectNext(50L).verifyComplete();

        verify(mockExecutor).count(filter, options);
    }

    @Test
    public void testEstimatedDocumentCountDelegations() {
        final Mono<Long> expectedEst = Mono.just(42L);
        final EstimatedDocumentCountOptions options = new EstimatedDocumentCountOptions();
        final Mono<Long> expectedEstOpts = Mono.just(7L);

        when(mockExecutor.estimatedDocumentCount()).thenReturn(expectedEst);
        when(mockExecutor.estimatedDocumentCount(options)).thenReturn(expectedEstOpts);

        assertSame(expectedEst, mapper.estimatedDocumentCount());
        assertSame(expectedEstOpts, mapper.estimatedDocumentCount(options));

        verify(mockExecutor).estimatedDocumentCount();
        verify(mockExecutor).estimatedDocumentCount(options);
    }

    // get

    @Test
    public void testGetWithStringObjectId() {
        final TestEntity entity = new TestEntity();
        entity.setId(HEX_ID);

        when(mockExecutor.get(HEX_ID, TestEntity.class)).thenReturn(Mono.just(entity));

        StepVerifier.create(mapper.get(HEX_ID)).expectNext(entity).verifyComplete();

        verify(mockExecutor).get(HEX_ID, TestEntity.class);
    }

    @Test
    public void testGetWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final TestEntity entity = new TestEntity();
        entity.setId(objectId.toString());

        when(mockExecutor.get(objectId, TestEntity.class)).thenReturn(Mono.just(entity));

        StepVerifier.create(mapper.get(objectId)).expectNext(entity).verifyComplete();

        verify(mockExecutor).get(objectId, TestEntity.class);
    }

    @Test
    public void testGetWithStringObjectIdAndSelectPropNames() {
        final Collection<String> selectPropNames = Arrays.asList("name", "value");
        final TestEntity entity = new TestEntity();

        when(mockExecutor.get(HEX_ID, selectPropNames, TestEntity.class)).thenReturn(Mono.just(entity));

        StepVerifier.create(mapper.get(HEX_ID, selectPropNames)).expectNext(entity).verifyComplete();

        verify(mockExecutor).get(HEX_ID, selectPropNames, TestEntity.class);
    }

    @Test
    public void testGetWithObjectIdAndSelectPropNames() {
        final ObjectId objectId = new ObjectId();
        final Collection<String> selectPropNames = Arrays.asList("field1", "field2");
        final TestEntity entity = new TestEntity();

        when(mockExecutor.get(objectId, selectPropNames, TestEntity.class)).thenReturn(Mono.just(entity));

        StepVerifier.create(mapper.get(objectId, selectPropNames)).expectNext(entity).verifyComplete();

        verify(mockExecutor).get(objectId, selectPropNames, TestEntity.class);
    }

    // findFirst

    @Test
    public void testFindFirstWithFilter() {
        final Bson filter = new Document("status", "active");
        final TestEntity entity = new TestEntity();

        when(mockExecutor.findFirst(filter, TestEntity.class)).thenReturn(Mono.just(entity));

        StepVerifier.create(mapper.findFirst(filter)).expectNext(entity).verifyComplete();

        verify(mockExecutor).findFirst(filter, TestEntity.class);
    }

    @Test
    public void testFindFirstWithSelectPropNamesAndFilter() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson filter = new Document("type", "special");
        final TestEntity entity = new TestEntity();

        when(mockExecutor.findFirst(selectPropNames, filter, TestEntity.class)).thenReturn(Mono.just(entity));

        StepVerifier.create(mapper.findFirst(selectPropNames, filter)).expectNext(entity).verifyComplete();

        verify(mockExecutor).findFirst(selectPropNames, filter, TestEntity.class);
    }

    @Test
    public void testFindFirstWithSelectPropNamesFilterAndSort() {
        final Collection<String> selectPropNames = Arrays.asList("id", "name");
        final Bson filter = new Document("active", true);
        final Bson sort = new Document("createdAt", -1);
        final TestEntity entity = new TestEntity();

        when(mockExecutor.findFirst(selectPropNames, filter, sort, TestEntity.class)).thenReturn(Mono.just(entity));

        StepVerifier.create(mapper.findFirst(selectPropNames, filter, sort)).expectNext(entity).verifyComplete();

        verify(mockExecutor).findFirst(selectPropNames, filter, sort, TestEntity.class);
    }

    @Test
    public void testFindFirstWithProjectionFilterAndSort() {
        final Bson projection = Projections.include("field1", "field2");
        final Bson filter = new Document("status", "pending");
        final Bson sort = Sorts.ascending("priority");
        final TestEntity entity = new TestEntity();

        when(mockExecutor.findFirst(projection, filter, sort, TestEntity.class)).thenReturn(Mono.just(entity));

        StepVerifier.create(mapper.findFirst(projection, filter, sort)).expectNext(entity).verifyComplete();

        verify(mockExecutor).findFirst(projection, filter, sort, TestEntity.class);
    }

    // list

    @Test
    public void testListNoFilterDelegation() {
        final Flux<TestEntity> expectedList = Flux.empty();
        when(mockExecutor.list(TestEntity.class)).thenReturn(expectedList);

        assertSame(expectedList, mapper.list());
        verify(mockExecutor).list(TestEntity.class);
    }

    @Test
    public void testListWithFilter() {
        final Bson filter = new Document("category", "electronics");
        final List<TestEntity> entities = Arrays.asList(new TestEntity(), new TestEntity());

        when(mockExecutor.list(filter, TestEntity.class)).thenReturn(Flux.fromIterable(entities));

        StepVerifier.create(mapper.list(filter)).expectNextSequence(entities).verifyComplete();

        verify(mockExecutor).list(filter, TestEntity.class);
    }

    @Test
    public void testListWithFilterOffsetAndCount() {
        final Bson filter = new Document("active", true);
        final int offset = 10;
        final int count = 5;
        final List<TestEntity> entities = Arrays.asList(new TestEntity());

        when(mockExecutor.list(filter, offset, count, TestEntity.class)).thenReturn(Flux.fromIterable(entities));

        StepVerifier.create(mapper.list(filter, offset, count)).expectNextSequence(entities).verifyComplete();

        verify(mockExecutor).list(filter, offset, count, TestEntity.class);
    }

    @Test
    public void testListWithSelectPropNamesAndFilter() {
        final Collection<String> selectPropNames = Arrays.asList("id", "name");
        final Bson filter = new Document("type", "user");
        final List<TestEntity> entities = Arrays.asList(new TestEntity());

        when(mockExecutor.list(selectPropNames, filter, TestEntity.class)).thenReturn(Flux.fromIterable(entities));

        StepVerifier.create(mapper.list(selectPropNames, filter)).expectNextSequence(entities).verifyComplete();

        verify(mockExecutor).list(selectPropNames, filter, TestEntity.class);
    }

    @Test
    public void testListWithSelectPropNamesFilterOffsetAndCount() {
        final Collection<String> selectPropNames = Arrays.asList("field1");
        final Bson filter = new Document("status", "active");
        final int offset = 5;
        final int count = 10;
        final List<TestEntity> entities = Arrays.asList(new TestEntity());

        when(mockExecutor.list(selectPropNames, filter, offset, count, TestEntity.class)).thenReturn(Flux.fromIterable(entities));

        StepVerifier.create(mapper.list(selectPropNames, filter, offset, count)).expectNextSequence(entities).verifyComplete();

        verify(mockExecutor).list(selectPropNames, filter, offset, count, TestEntity.class);
    }

    @Test
    public void testListWithSelectPropNamesFilterAndSort() {
        final Collection<String> selectPropNames = Arrays.asList("name", "date");
        final Bson filter = new Document("published", true);
        final Bson sort = new Document("date", -1);
        final List<TestEntity> entities = Arrays.asList(new TestEntity());

        when(mockExecutor.list(selectPropNames, filter, sort, TestEntity.class)).thenReturn(Flux.fromIterable(entities));

        StepVerifier.create(mapper.list(selectPropNames, filter, sort)).expectNextSequence(entities).verifyComplete();

        verify(mockExecutor).list(selectPropNames, filter, sort, TestEntity.class);
    }

    @Test
    public void testListWithSelectPropNamesFilterSortOffsetAndCount() {
        final Collection<String> selectPropNames = Arrays.asList("id", "title");
        final Bson filter = new Document("category", "books");
        final Bson sort = new Document("rating", -1);
        final int offset = 20;
        final int count = 15;
        final List<TestEntity> entities = Arrays.asList(new TestEntity());

        when(mockExecutor.list(selectPropNames, filter, sort, offset, count, TestEntity.class)).thenReturn(Flux.fromIterable(entities));

        StepVerifier.create(mapper.list(selectPropNames, filter, sort, offset, count)).expectNextSequence(entities).verifyComplete();

        verify(mockExecutor).list(selectPropNames, filter, sort, offset, count, TestEntity.class);
    }

    @Test
    public void testListWithProjectionFilterAndSort() {
        final Bson projection = Projections.exclude("_id");
        final Bson filter = new Document("visible", true);
        final Bson sort = Sorts.descending("createdAt");
        final List<TestEntity> entities = Arrays.asList(new TestEntity());

        when(mockExecutor.list(projection, filter, sort, TestEntity.class)).thenReturn(Flux.fromIterable(entities));

        StepVerifier.create(mapper.list(projection, filter, sort)).expectNextSequence(entities).verifyComplete();

        verify(mockExecutor).list(projection, filter, sort, TestEntity.class);
    }

    @Test
    public void testListWithProjectionFilterSortOffsetAndCount() {
        final Bson projection = Projections.include("name", "value");
        final Bson filter = new Document("active", true);
        final Bson sort = Sorts.ascending("name");
        final int offset = 0;
        final int count = 100;
        final List<TestEntity> entities = Arrays.asList(new TestEntity());

        when(mockExecutor.list(projection, filter, sort, offset, count, TestEntity.class)).thenReturn(Flux.fromIterable(entities));

        StepVerifier.create(mapper.list(projection, filter, sort, offset, count)).expectNextSequence(entities).verifyComplete();

        verify(mockExecutor).list(projection, filter, sort, offset, count, TestEntity.class);
    }

    // Single-value projection & row mapping across read paths

    @Test
    public void testDecodedValueConversionsOnMapperReadPaths() {
        final var entityMapper = mapperReturning(MongoMappingFixtures.MappedEntity.class, MongoMappingFixtures.entityDoc());
        final var recordMapper = mapperReturning(MongoMappingFixtures.MappedRecord.class, MongoMappingFixtures.recordDoc());
        final var boxMapper = mapperReturning(MongoMappingFixtures.LongBox.class, MongoMappingFixtures.longBoxDoc());
        final Bson filter = new Document();
        final List<Document> pipeline = Arrays.asList(new Document("$match", new Document()));
        final ObjectId oid = new ObjectId(MongoMappingFixtures.OID_HEX);
        final Object expectedRecord = MongoMappingFixtures.expectedRecord();

        assertAll(() -> MongoMappingFixtures.assertEntity("list", entityMapper.list(filter).blockFirst()),
                () -> MongoMappingFixtures.assertEntity("list(Collection)", entityMapper.list(Arrays.asList("nums", "day"), filter).blockFirst()),
                () -> MongoMappingFixtures.assertEntity("findFirst", entityMapper.findFirst(filter).block()),
                () -> MongoMappingFixtures.assertEntity("get(ObjectId)", entityMapper.get(oid).block()),
                () -> MongoMappingFixtures.assertEntity("aggregate", entityMapper.aggregate(pipeline).blockFirst()),
                () -> MongoMappingFixtures.assertEntity("findOneAndDelete", entityMapper.findOneAndDelete(filter).block()),
                () -> MongoMappingFixtures.assertEntityDataset("query(Bson)", entityMapper.query(filter).block()),
                () -> assertEquals(MongoMappingFixtures.LOCAL_DAY, entityMapper.queryForSingleValue("day", filter, LocalDate.class).block(),
                        "queryForSingleValue LocalDate"),
                () -> assertEquals(expectedRecord, recordMapper.get(oid).block(), "record get(ObjectId)"),
                () -> assertEquals(expectedRecord, recordMapper.list(filter).blockFirst(), "record list"),
                () -> assertEquals((Object) 9L, boxMapper.list(filter).blockFirst().getValue(), "LongBox list"),
                () -> assertEquals((Object) 9L, boxMapper.findFirst(filter).block().getValue(), "LongBox findFirst"));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testContainerEntityTypeReceivesFieldValuesPositionally() {
        final Document row = new Document("_id", 7).append("a", 1);
        final MongoCollectionMapper<Object[]> arrays = mapperReturning(Object[].class, row);
        final MongoCollectionMapper<List> lists = mapperReturning(List.class, row);
        final List<Bson> pipeline = Arrays.asList(new Document("$match", new Document()));
        final Object[] expected = { 7, 1 };

        assertAll(() -> assertArrayEquals(expected, arrays.list(KEY_FILTER).blockFirst(), "list"),
                () -> assertArrayEquals(expected, arrays.list(Arrays.asList("a"), KEY_FILTER).blockFirst(), "list(one field)"),
                () -> assertArrayEquals(expected, arrays.findFirst(Arrays.asList("a"), KEY_FILTER).block(), "findFirst(one field)"),
                () -> assertArrayEquals(expected, arrays.get(new ObjectId(HEX_ID), Arrays.asList("a")).block(), "get(one field)"),
                () -> assertArrayEquals(expected, arrays.aggregate(pipeline).blockFirst(), "aggregate"),
                () -> assertArrayEquals(expected, arrays.findOneAndDelete(KEY_FILTER).block(), "findOneAndDelete"),
                () -> assertEquals(Arrays.asList(7, 1), lists.list(Arrays.asList("a"), KEY_FILTER).blockFirst(), "List list(one field)"));
    }

    @Test
    public void testSelectedFieldReadsSkipMissingAndNullValues() {
        final Document present = new Document("_id", ID1).append("name", "a");
        final Document nullValue = new Document("_id", ID2).append("name", null);
        final Document missing = new Document("_id", ID3);
        final List<String> name = List.of("name");

        assertAll(
                () -> assertEquals(List.of("a"),
                        mapperReturning(String.class, present, nullValue, missing).list(name, Filters.empty()).collectList().block(TIMEOUT)),
                () -> assertEquals(List.of("X"),
                        mapperReturning(String.class, new Document("_id", ID1).append("address", new Document("city", "X")))
                                .list(List.of("address.city"), Filters.empty())
                                .collectList()
                                .block(TIMEOUT)),
                () -> assertEquals(List.of("a"),
                        mapperReturning(String.class, present, nullValue, missing).list(name, Filters.empty(), null, 0, 10).collectList().block(TIMEOUT)),
                () -> assertFalse(mapperReturning(String.class, missing).findFirst(name, Filters.empty()).blockOptional(TIMEOUT).isPresent(),
                        "a matched document without the selected value completes empty"),
                () -> assertFalse(mapperReturning(String.class, nullValue).findFirst(name, Filters.empty(), null).blockOptional(TIMEOUT).isPresent()),
                () -> assertFalse(mapperReturning(String.class, nullValue).get(ID2, name).blockOptional(TIMEOUT).isPresent()),
                () -> assertFalse(mapperReturning(String.class, missing).get(ID3.toHexString(), name).blockOptional(TIMEOUT).isPresent()));
    }

    @Test
    public void testBsonProjectionReadsFallBackToIdForDocumentsLackingTheField() {
        final Bson projection = Projections.include("name");
        final Document present = new Document("_id", ID1).append("name", "a");
        final Document nullValue = new Document("_id", ID2).append("name", null);
        final Document idOnly = new Document("_id", ID3);

        assertAll(
                () -> assertEquals(Arrays.asList("a", ID3.toHexString()),
                        mapperReturning(String.class, present, nullValue, idOnly).list(projection, Filters.empty(), null).collectList().block(TIMEOUT)),
                () -> assertEquals(Arrays.asList("a", ID3.toHexString()),
                        mapperReturning(String.class, present, nullValue, idOnly).list(projection, Filters.empty(), null, 0, 10).collectList().block(TIMEOUT)),
                () -> assertEquals(Optional.of(ID3.toHexString()),
                        mapperReturning(String.class, idOnly).findFirst(projection, Filters.empty(), null).blockOptional(TIMEOUT)),
                () -> assertFalse(mapperReturning(String.class, nullValue).findFirst(projection, Filters.empty(), null).blockOptional(TIMEOUT).isPresent(),
                        "a null projected value completes empty"),
                () -> assertEquals(List.of("a"),
                        mapperReturning(String.class, new Document("name", "a"), new Document("name", null), new Document())
                                .list(Projections.fields(projection, Projections.excludeId()), Filters.empty(), null)
                                .collectList()
                                .block(TIMEOUT)));
    }

    @Test
    public void testBsonProjectionNullValueEmitsPrimitiveDefaultForPrimitiveMapper() {
        final Bson projection = Projections.include("n");
        final Document one = new Document("_id", ID1).append("n", 1);
        final Document nullValue = new Document("_id", ID2).append("n", null);

        assertAll(
                () -> assertEquals(List.of(1, 0),
                        mapperReturning(int.class, one, nullValue).list(projection, Filters.empty(), null).collectList().block(TIMEOUT)),
                () -> assertEquals(List.of(1, 0),
                        mapperReturning(int.class, one, nullValue).list(projection, Filters.empty(), null, 0, 10).collectList().block(TIMEOUT)),
                () -> assertEquals(Optional.of(0), mapperReturning(int.class, nullValue).findFirst(projection, Filters.empty(), null).blockOptional(TIMEOUT)),
                () -> assertEquals(List.of(1),
                        mapperReturning(Integer.class, one, nullValue).list(projection, Filters.empty(), null).collectList().block(TIMEOUT)),
                () -> assertFalse(mapperReturning(Integer.class, nullValue).findFirst(projection, Filters.empty(), null).blockOptional(TIMEOUT).isPresent()),
                () -> assertEquals(List.of(1), mapperReturning(int.class, one, nullValue).list(List.of("n"), Filters.empty()).collectList().block(TIMEOUT)),
                () -> assertFalse(mapperReturning(int.class, nullValue).findFirst(List.of("n"), Filters.empty()).blockOptional(TIMEOUT).isPresent()));
    }

    @Test
    public void testDottedSelectedFieldThroughArraySignalsClassCastException() {
        final Document arrayRow = new Document("_id", ID1).append("inners", Arrays.asList(new Document("city", "c1"), new Document("city", "c2")));
        final List<String> path = List.of("inners.city");

        final Flux<String> listed = mapperReturning(String.class, arrayRow).list(path, Filters.empty());

        StepVerifier.create(listed).expectError(ClassCastException.class).verify(TIMEOUT);
        StepVerifier.create(mapperReturning(String.class, arrayRow).findFirst(path, Filters.empty())).expectError(ClassCastException.class).verify(TIMEOUT);
        StepVerifier.create(mapperReturning(String.class, arrayRow).get(ID1, path)).expectError(ClassCastException.class).verify(TIMEOUT);
    }

    // queryForBoolean .. queryForSingleValue

    @Test
    public void testQueryForBoolean() {
        final String propName = "isActive";
        final Bson filter = new Document("id", 1);

        when(mockExecutor.queryForBoolean(propName, filter)).thenReturn(Mono.just(true));

        StepVerifier.create(mapper.queryForBoolean(propName, filter)).expectNext(true).verifyComplete();

        verify(mockExecutor).queryForBoolean(propName, filter);
    }

    @ParameterizedTest(name = "mapper accepted boolean: {0} -> {1}")
    @MethodSource("strictBooleanAcceptedValues")
    @SuppressWarnings("rawtypes")
    public void testMapperQueryForBooleanConvertsDocumentedValues(final Object storedValue, final boolean expected) {
        final MongoCollectionMapper<Map> mapMapper = mapperReturning(Map.class, new Document("v", storedValue));

        StepVerifier.create(mapMapper.queryForBoolean("v", new Document("id", 1))).expectNext(expected).verifyComplete();
    }

    @ParameterizedTest(name = "mapper rejected boolean: {0}")
    @MethodSource("strictBooleanRejectedValues")
    @SuppressWarnings("rawtypes")
    public void testMapperQueryForBooleanRejectsUndocumentedValues(final Object storedValue) {
        final MongoCollectionMapper<Map> mapMapper = mapperReturning(Map.class, new Document("v", storedValue));

        StepVerifier.create(mapMapper.queryForBoolean("v", new Document("id", 1))).expectError(IllegalArgumentException.class).verify();
    }

    static Stream<Arguments> strictBooleanAcceptedValues() {
        return Stream.of(Arguments.of("", false), Arguments.of("  ", false), Arguments.of(" Y ", true), Arguments.of("TRUE", true), Arguments.of("n", false),
                Arguments.of(-1, false), Arguments.of(1, true), Arguments.of(0, false), Arguments.of(true, true), Arguments.of(false, false));
    }

    static Stream<Object> strictBooleanRejectedValues() {
        return Stream.of("yes", 2, 1L, 1.0d, Decimal128.parse("1"), "1.0", "2");
    }

    @Test
    public void testQueryForChar() {
        final String propName = "grade";
        final Bson filter = new Document("studentId", 123);

        when(mockExecutor.queryForChar(propName, filter)).thenReturn(Mono.just('A'));

        StepVerifier.create(mapper.queryForChar(propName, filter)).expectNext('A').verifyComplete();

        verify(mockExecutor).queryForChar(propName, filter);
    }

    @Test
    public void testQueryForByte() {
        final String propName = "level";
        final Bson filter = new Document("userId", 456);

        when(mockExecutor.queryForByte(propName, filter)).thenReturn(Mono.just((byte) 5));

        StepVerifier.create(mapper.queryForByte(propName, filter)).expectNext((byte) 5).verifyComplete();

        verify(mockExecutor).queryForByte(propName, filter);
    }

    @Test
    public void testQueryForShort() {
        final String propName = "score";
        final Bson filter = new Document("gameId", 789);

        when(mockExecutor.queryForShort(propName, filter)).thenReturn(Mono.just((short) 100));

        StepVerifier.create(mapper.queryForShort(propName, filter)).expectNext((short) 100).verifyComplete();

        verify(mockExecutor).queryForShort(propName, filter);
    }

    @Test
    public void testQueryForInt() {
        final String propName = "count";
        final Bson filter = new Document("category", "electronics");

        when(mockExecutor.queryForInt(propName, filter)).thenReturn(Mono.just(42));

        StepVerifier.create(mapper.queryForInt(propName, filter)).expectNext(42).verifyComplete();

        verify(mockExecutor).queryForInt(propName, filter);
    }

    @Test
    public void testQueryForLong() {
        final String propName = "timestamp";
        final Bson filter = new Document("eventId", "evt123");

        when(mockExecutor.queryForLong(propName, filter)).thenReturn(Mono.just(1234567890L));

        StepVerifier.create(mapper.queryForLong(propName, filter)).expectNext(1234567890L).verifyComplete();

        verify(mockExecutor).queryForLong(propName, filter);
    }

    @Test
    public void testQueryForFloat() {
        final String propName = "price";
        final Bson filter = new Document("productId", "prod123");

        when(mockExecutor.queryForFloat(propName, filter)).thenReturn(Mono.just(19.99f));

        StepVerifier.create(mapper.queryForFloat(propName, filter)).expectNext(19.99f).verifyComplete();

        verify(mockExecutor).queryForFloat(propName, filter);
    }

    @Test
    public void testQueryForDouble() {
        final String propName = "latitude";
        final Bson filter = new Document("locationId", "loc123");

        when(mockExecutor.queryForDouble(propName, filter)).thenReturn(Mono.just(37.7749));

        StepVerifier.create(mapper.queryForDouble(propName, filter)).expectNext(37.7749).verifyComplete();

        verify(mockExecutor).queryForDouble(propName, filter);
    }

    @Test
    public void testQueryForString() {
        final String propName = "name";
        final Bson filter = new Document("userId", 123);

        when(mockExecutor.queryForString(propName, filter)).thenReturn(Mono.just("John Doe"));

        StepVerifier.create(mapper.queryForString(propName, filter)).expectNext("John Doe").verifyComplete();

        verify(mockExecutor).queryForString(propName, filter);
    }

    @Test
    public void testIdPropertyIsAddressedAsUnderscoreIdInPropNames() {
        final MongoCollectionMapper<TestEntity> idMapper = mapperReturning(TestEntity.class, new Document("_id", ID1));

        StepVerifier.create(idMapper.queryForString("id", new Document())).verifyComplete();
        StepVerifier.create(idMapper.queryForString("_id", new Document())).expectNext(ID1.toHexString()).verifyComplete();
    }

    @Test
    public void testQueryForDate() {
        final String propName = "createdAt";
        final Bson filter = new Document("orderId", "order123");
        final Date date = new Date();

        when(mockExecutor.queryForDate(propName, filter)).thenReturn(Mono.just(date));

        StepVerifier.create(mapper.queryForDate(propName, filter)).expectNext(date).verifyComplete();

        verify(mockExecutor).queryForDate(propName, filter);
    }

    @Test
    public void testQueryForDateWithValueType() throws Exception {
        final String propName = "modifiedAt";
        final Bson filter = new Document("docId", "doc123");
        final Date date = new Date();

        when(mockExecutor.queryForDate(propName, filter, Date.class)).thenReturn(Mono.just(date));

        StepVerifier.create(mapper.queryForDate(propName, filter, Date.class)).expectNext(date).verifyComplete();

        verify(mockExecutor).queryForDate(propName, filter, Date.class);
        assertNotNull(MongoCollectionExecutor.class.getMethod("queryForDate", String.class, Bson.class, Class.class));
        assertNotNull(MongoCollectionMapper.class.getMethod("queryForDate", String.class, Bson.class, Class.class));
    }

    @Test
    public void testWrapperReadersCompleteEmptyWhileExplicitPrimitiveTargetsEmitTheirDefault() {
        final Document filter = new Document();
        for (final Document row : List.of(new Document("_id", 1), new Document("v", null))) {
            final MongoCollectionMapper<ProductRecord> productMapper = mapperReturning(ProductRecord.class, row);
            StepVerifier.create(productMapper.queryForBoolean("v", filter)).verifyComplete();
            StepVerifier.create(productMapper.queryForChar("v", filter)).verifyComplete();
            StepVerifier.create(productMapper.queryForByte("v", filter)).verifyComplete();
            StepVerifier.create(productMapper.queryForShort("v", filter)).verifyComplete();
            StepVerifier.create(productMapper.queryForInt("v", filter)).verifyComplete();
            StepVerifier.create(productMapper.queryForLong("v", filter)).verifyComplete();
            StepVerifier.create(productMapper.queryForFloat("v", filter)).verifyComplete();
            StepVerifier.create(productMapper.queryForDouble("v", filter)).verifyComplete();
            StepVerifier.create(productMapper.queryForSingleValue("v", filter, int.class)).expectNext(0).verifyComplete();
        }
    }

    @Test
    public void testQueryForSingleValue() {
        final String propName = "customField";
        final Bson filter = new Document("key", "value");
        final String value = "custom value";

        when(mockExecutor.queryForSingleValue(propName, filter, String.class)).thenReturn(Mono.just(value));

        StepVerifier.create(mapper.queryForSingleValue(propName, filter, String.class)).expectNext(value).verifyComplete();

        verify(mockExecutor).queryForSingleValue(propName, filter, String.class);
    }

    @Test
    public void testQueryForSingleValueCompletesEmptyForTextThatConvertsToNull() {
        final Document emptyText = new Document("_id", ID1).append("n", "");

        assertAll(
                () -> assertFalse(
                        mapperReturning(String.class, emptyText).queryForSingleValue("n", Filters.empty(), Integer.class).blockOptional(TIMEOUT).isPresent(),
                        "empty text read as Integer converts to null, so the Mono completes empty"),
                () -> assertFalse(mapperReturning(String.class, emptyText).queryForInt("n", Filters.empty()).blockOptional(TIMEOUT).isPresent()),
                () -> assertEquals(Optional.of(0),
                        mapperReturning(String.class, emptyText).queryForSingleValue("n", Filters.empty(), int.class).blockOptional(TIMEOUT),
                        "a primitive value type emits its default instead"),
                () -> assertEquals(Optional.of(""), mapperReturning(String.class, emptyText).queryForString("n", Filters.empty()).blockOptional(TIMEOUT)));
    }

    @Test
    public void testQueryForSingleValueReadsEmbeddedDocumentAsBeanProperty() {
        final Document row = new Document("_id", 1).append("inner", innerDocument("own"))
                .append("outer", new Document("inner", innerDocument("dotted")))
                .append("items", Arrays.asList(innerDocument("a"), innerDocument("b")));
        final MongoCollectionMapper<Document> docMapper = mapperReturning(Document.class, row);

        final Inner[] items = docMapper.queryForSingleValue("items", KEY_FILTER, Inner[].class).block();

        assertAll(() -> assertInner("queryForSingleValue", "own", docMapper.queryForSingleValue("inner", KEY_FILTER, Inner.class).block()),
                () -> assertInner("dotted path", "dotted", docMapper.queryForSingleValue("outer.inner", KEY_FILTER, Inner.class).block()),
                () -> assertEquals(2, items.length), () -> assertInner("bean array element 0", "a", items[0]),
                () -> assertInner("bean array element 1", "b", items[1]),
                () -> assertNull(docMapper.queryForSingleValue("absent", KEY_FILTER, Inner.class).block(), "a missing field completes empty"));
    }

    // query (Dataset)

    @Test
    public void testQueryWithFilter() {
        final Bson filter = new Document("active", true);
        final Dataset mockDataset = Dataset.empty();

        when(mockExecutor.query(filter, TestEntity.class)).thenReturn(Mono.just(mockDataset));

        StepVerifier.create(mapper.query(filter)).expectNext(mockDataset).verifyComplete();

        verify(mockExecutor).query(filter, TestEntity.class);
    }

    @Test
    public void testQueryWithFilterOffsetAndCount() {
        final Bson filter = new Document("type", "premium");
        final int offset = 10;
        final int count = 20;
        final Dataset mockDataset = Dataset.empty();

        when(mockExecutor.query(filter, offset, count, TestEntity.class)).thenReturn(Mono.just(mockDataset));

        StepVerifier.create(mapper.query(filter, offset, count)).expectNext(mockDataset).verifyComplete();

        verify(mockExecutor).query(filter, offset, count, TestEntity.class);
    }

    @Test
    public void testQueryWithSelectPropNamesAndFilter() {
        final Collection<String> selectPropNames = Arrays.asList("id", "name");
        final Bson filter = new Document("status", "active");
        final Dataset mockDataset = Dataset.empty();

        when(mockExecutor.query(selectPropNames, filter, TestEntity.class)).thenReturn(Mono.just(mockDataset));

        StepVerifier.create(mapper.query(selectPropNames, filter)).expectNext(mockDataset).verifyComplete();

        verify(mockExecutor).query(selectPropNames, filter, TestEntity.class);
    }

    @Test
    public void testQueryWithSelectPropNamesFilterOffsetAndCount() {
        final Collection<String> selectPropNames = Arrays.asList("field1", "field2");
        final Bson filter = new Document("category", "books");
        final int offset = 5;
        final int count = 15;
        final Dataset mockDataset = Dataset.empty();

        when(mockExecutor.query(selectPropNames, filter, offset, count, TestEntity.class)).thenReturn(Mono.just(mockDataset));

        StepVerifier.create(mapper.query(selectPropNames, filter, offset, count)).expectNext(mockDataset).verifyComplete();

        verify(mockExecutor).query(selectPropNames, filter, offset, count, TestEntity.class);
    }

    @Test
    public void testQueryWithSelectPropNamesFilterAndSort() {
        final Collection<String> selectPropNames = Arrays.asList("title", "author");
        final Bson filter = new Document("published", true);
        final Bson sort = new Document("date", -1);
        final Dataset mockDataset = Dataset.empty();

        when(mockExecutor.query(selectPropNames, filter, sort, TestEntity.class)).thenReturn(Mono.just(mockDataset));

        StepVerifier.create(mapper.query(selectPropNames, filter, sort)).expectNext(mockDataset).verifyComplete();

        verify(mockExecutor).query(selectPropNames, filter, sort, TestEntity.class);
    }

    @Test
    public void testQueryWithSelectPropNamesFilterSortOffsetAndCount() {
        final Collection<String> selectPropNames = Arrays.asList("id", "value");
        final Bson filter = new Document("type", "special");
        final Bson sort = new Document("priority", 1);
        final int offset = 0;
        final int count = 50;
        final Dataset mockDataset = Dataset.empty();

        when(mockExecutor.query(selectPropNames, filter, sort, offset, count, TestEntity.class)).thenReturn(Mono.just(mockDataset));

        StepVerifier.create(mapper.query(selectPropNames, filter, sort, offset, count)).expectNext(mockDataset).verifyComplete();

        verify(mockExecutor).query(selectPropNames, filter, sort, offset, count, TestEntity.class);
    }

    @Test
    public void testQueryWithProjectionFilterAndSort() {
        final Bson projection = Projections.include("name", "description");
        final Bson filter = new Document("visible", true);
        final Bson sort = Sorts.ascending("name");
        final Dataset mockDataset = Dataset.empty();

        when(mockExecutor.query(projection, filter, sort, TestEntity.class)).thenReturn(Mono.just(mockDataset));

        StepVerifier.create(mapper.query(projection, filter, sort)).expectNext(mockDataset).verifyComplete();

        verify(mockExecutor).query(projection, filter, sort, TestEntity.class);
    }

    @Test
    public void testQueryWithProjectionFilterSortOffsetAndCount() {
        final Bson projection = Projections.fields(Projections.include("field1"), Projections.excludeId());
        final Bson filter = new Document("active", true);
        final Bson sort = Sorts.descending("createdAt");
        final int offset = 10;
        final int count = 25;
        final Dataset mockDataset = Dataset.empty();

        when(mockExecutor.query(projection, filter, sort, offset, count, TestEntity.class)).thenReturn(Mono.just(mockDataset));

        StepVerifier.create(mapper.query(projection, filter, sort, offset, count)).expectNext(mockDataset).verifyComplete();

        verify(mockExecutor).query(projection, filter, sort, offset, count, TestEntity.class);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testQueryDottedSelectNameThroughMapperFillsNestedColumn() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindPublisher<Document> findPublisher = mock(FindPublisher.class);
        when(collection.find(any(Bson.class))).thenReturn(findPublisher);
        when(findPublisher.projection(any())).thenReturn(findPublisher);
        when(findPublisher.sort(any())).thenReturn(findPublisher);
        when(findPublisher.skip(anyInt())).thenReturn(findPublisher);
        when(findPublisher.limit(anyInt())).thenReturn(findPublisher);
        final List<Document> rows = new ArrayList<>(Arrays.asList(
                new Document("_id", "1").append("name", "n1").append("address", new Document("city", "Paris")), new Document("_id", "2").append("name", "n2")));
        doAnswer(invocation -> {
            Flux.fromIterable(new ArrayList<>(rows)).subscribe((Subscriber<? super Document>) invocation.getArgument(0));
            return null;
        }).when(findPublisher).subscribe(any());

        final MongoCollectionMapper<TestEntity> entityMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection), TestEntity.class);
        final List<String> names = Arrays.asList("name", "address.city");
        final Bson filter = new Document();
        final Bson sort = new Document("_id", 1);

        for (final Mono<Dataset> mono : Arrays.asList(entityMapper.query(names, filter), entityMapper.query(names, filter, 1, 5),
                entityMapper.query(names, filter, sort), entityMapper.query(names, filter, sort, 1, 5))) {
            final Dataset ds = mono.block();
            assertEquals(names, ds.columnNames());
            assertEquals(Arrays.asList("n1", "n2"), ds.getColumn("name"));
            assertEquals(Arrays.asList("Paris", null), ds.getColumn("address.city"));
        }

        rows.add(new Document("_id", "3").append("name", "n3").append("address", Arrays.asList(new Document("city", "Rome"))));
        StepVerifier.create(entityMapper.query(names, filter)).expectError(ClassCastException.class).verify();
        StepVerifier.create(entityMapper.query(names, filter, sort, 1, 5)).expectError(ClassCastException.class).verify();
    }

    // watch

    @Test
    @SuppressWarnings("unchecked")
    public void testWatchDelegations() {
        final ChangeStreamPublisher<TestEntity> expectedWatch = mock(ChangeStreamPublisher.class);
        final List<Bson> pipeline = List.of(new Document("$match", new Document()));

        when(mockExecutor.watch(TestEntity.class)).thenReturn(expectedWatch);
        when(mockExecutor.watch(pipeline, TestEntity.class)).thenReturn(expectedWatch);

        assertSame(expectedWatch, mapper.watch());
        assertSame(expectedWatch, mapper.watch(pipeline));

        verify(mockExecutor).watch(TestEntity.class);
        verify(mockExecutor).watch(pipeline, TestEntity.class);
    }

    // insertOne & insertMany

    @Test
    public void testInsertOne() {
        final TestEntity entity = new TestEntity();

        mapper.insertOne(entity);

        verify(mockExecutor).insertOne(entity);
    }

    @Test
    public void testInsertOneWithOptions() {
        final TestEntity entity = new TestEntity();
        final InsertOneOptions options = new InsertOneOptions();

        mapper.insertOne(entity, options);

        verify(mockExecutor).insertOne(entity, options);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testRecordIdComponentIsStoredUnderItsOwnNameNotAsId() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.insertOne(any(Document.class))).thenReturn(Mono.empty());
        final MongoCollectionMapper<UserRecord> recordMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection), UserRecord.class);

        recordMapper.insertOne(new UserRecord(HEX_ID, "a"));

        final ArgumentCaptor<Document> inserted = ArgumentCaptor.forClass(Document.class);
        verify(collection).insertOne(inserted.capture());
        final Document doc = inserted.getValue();

        final Document stored = new Document("_id", new ObjectId("65aaaaaaaaaaaaaaaaaaaaaa")).append("id", HEX_ID).append("name", "a");
        final MongoCollectionMapper<UserRecord> reader = mapperReturning(UserRecord.class, stored);

        assertAll(() -> assertEquals(HEX_ID, doc.get("id")), () -> assertEquals("a", doc.get("name")), () -> assertFalse(doc.containsKey("_id")),
                () -> assertEquals(new UserRecord(HEX_ID, "a"), reader.list(KEY_FILTER).blockFirst(), "read back from its own field"));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testNullIdRecordReadsBackGeneratedIdOnlyIntoStringOrObjectIdComponent() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.insertOne(any(Document.class))).thenReturn(Mono.empty());
        new MongoCollectionMapper<>(new MongoCollectionExecutor(collection), UserRecord.class).insertOne(new UserRecord(null, "n"));

        final ArgumentCaptor<Document> inserted = ArgumentCaptor.forClass(Document.class);
        verify(collection).insertOne(inserted.capture());
        final Document doc = inserted.getValue();

        final ObjectId generated = new ObjectId("65cccccccccccccccccccccc");
        final Document stored = new Document("_id", generated).append("name", "n");

        assertAll(() -> assertFalse(doc.containsKey("id")), () -> assertFalse(doc.containsKey("_id")),
                () -> assertEquals(new UserRecord(generated.toHexString(), "n"), mapperReturning(UserRecord.class, stored).list(KEY_FILTER).blockFirst()),
                () -> assertEquals(new UserRecord(generated.toHexString(), "n"), mapperReturning(UserRecord.class, stored).findFirst(KEY_FILTER).block()),
                () -> assertEquals(new LongIdRecord(null, "n"), mapperReturning(LongIdRecord.class, stored).list(KEY_FILTER).blockFirst()));
    }

    @Test
    public void testInsertMany() {
        final Collection<TestEntity> entities = Arrays.asList(new TestEntity(), new TestEntity());

        mapper.insertMany(entities);

        verify(mockExecutor).insertMany(entities);
    }

    @Test
    public void testInsertManyWithOptions() {
        final Collection<TestEntity> entities = Arrays.asList(new TestEntity(), new TestEntity());
        final InsertManyOptions options = new InsertManyOptions().ordered(false);

        mapper.insertMany(entities, options);

        verify(mockExecutor).insertMany(entities, options);
    }

    // updateOne & updateMany

    @Test
    public void testUpdateOneWithStringObjectId() {
        final TestEntity update = new TestEntity();
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.updateOne(HEX_ID, update)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.updateOne(HEX_ID, update)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).updateOne(HEX_ID, update);
    }

    @Test
    public void testUpdateOneWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final TestEntity update = new TestEntity();
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.updateOne(objectId, update)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.updateOne(objectId, update)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).updateOne(objectId, update);
    }

    @Test
    public void testUpdateOneWithFilter() {
        final Bson filter = new Document("name", "test");
        final TestEntity update = new TestEntity();
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.updateOne(filter, update)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.updateOne(filter, update)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).updateOne(filter, update);
    }

    @Test
    public void testUpdateOneWithFilterAndOptions() {
        final Bson filter = new Document("id", 123);
        final TestEntity update = new TestEntity();
        final UpdateOptions options = new UpdateOptions().upsert(true);
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.updateOne(filter, update, options)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.updateOne(filter, update, options)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).updateOne(filter, update, options);
    }

    @Test
    public void testUpdateOneWithFilterAndCollection() {
        final Bson filter = new Document("key", "value");
        final Collection<TestEntity> objList = Arrays.asList(new TestEntity());
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.updateOne(filter, objList)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.updateOne(filter, objList)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).updateOne(filter, objList);
    }

    @Test
    public void testUpdateOneWithFilterCollectionAndOptions() {
        final Bson filter = new Document("status", "pending");
        final Collection<TestEntity> objList = Arrays.asList(new TestEntity());
        final UpdateOptions options = new UpdateOptions();
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.updateOne(filter, objList, options)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.updateOne(filter, objList, options)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).updateOne(filter, objList, options);
    }

    @Test
    public void testUpdateMany() {
        final Bson filter = new Document("status", "old");
        final TestEntity update = new TestEntity();
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.updateMany(filter, update)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.updateMany(filter, update)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).updateMany(filter, update);
    }

    @Test
    public void testUpdateManyWithOptions() {
        final Bson filter = new Document("category", "temp");
        final TestEntity update = new TestEntity();
        final UpdateOptions options = new UpdateOptions();
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.updateMany(filter, update, options)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.updateMany(filter, update, options)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).updateMany(filter, update, options);
    }

    @Test
    public void testUpdateManyWithCollection() {
        final Bson filter = new Document("type", "batch");
        final Collection<TestEntity> objList = Arrays.asList(new TestEntity(), new TestEntity());
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.updateMany(filter, objList)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.updateMany(filter, objList)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).updateMany(filter, objList);
    }

    @Test
    public void testUpdateManyWithCollectionAndOptions() {
        final Bson filter = new Document("expired", true);
        final Collection<TestEntity> objList = Arrays.asList(new TestEntity());
        final UpdateOptions options = new UpdateOptions().upsert(false);
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.updateMany(filter, objList, options)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.updateMany(filter, objList, options)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).updateMany(filter, objList, options);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testPipelineUpdatesWriteEntityValuesLiterallyAndDocumentValuesAsExpressions() {
        final MongoCollection<Document> coll = mock(MongoCollection.class);
        when(coll.updateOne(any(Bson.class), anyList())).thenReturn(Mono.empty());
        when(coll.updateMany(any(Bson.class), anyList())).thenReturn(Mono.empty());
        when(coll.findOneAndUpdate(any(Bson.class), anyList())).thenReturn(Mono.empty());

        final MongoCollectionExecutor executor = new MongoCollectionExecutor(coll);
        final MongoCollectionMapper<LiteralNoteEntity> entityMapper = new MongoCollectionMapper<>(executor, LiteralNoteEntity.class);
        final LiteralNoteEntity entity = new LiteralNoteEntity();
        entity.setNote("$other");
        final Bson filter = new Document("k", 1);

        entityMapper.updateOne(filter, List.of(entity));
        entityMapper.updateMany(filter, List.of(entity));
        entityMapper.findOneAndUpdate(filter, List.of(entity));
        new MongoCollectionMapper<>(executor, Document.class).updateOne(filter, List.of(new Document("ref", "$other")));

        final ArgumentCaptor<List<Bson>> updateOneStages = ArgumentCaptor.forClass(List.class);
        final ArgumentCaptor<List<Bson>> updateManyStages = ArgumentCaptor.forClass(List.class);
        final ArgumentCaptor<List<Bson>> findOneAndUpdateStages = ArgumentCaptor.forClass(List.class);
        verify(coll, times(2)).updateOne(any(Bson.class), updateOneStages.capture());
        verify(coll).updateMany(any(Bson.class), updateManyStages.capture());
        verify(coll).findOneAndUpdate(any(Bson.class), findOneAndUpdateStages.capture());

        final Document literalStage = new Document("$set", new Document("note", new Document("$literal", "$other")));

        assertAll(() -> assertEquals(List.of(literalStage), updateOneStages.getAllValues().get(0), "updateOne"),
                () -> assertEquals(List.of(literalStage), updateManyStages.getValue(), "updateMany"),
                () -> assertEquals(List.of(literalStage), findOneAndUpdateStages.getValue(), "findOneAndUpdate"),
                () -> assertEquals(List.of(new Document("$set", new Document("ref", "$other"))), updateOneStages.getAllValues().get(1),
                        "a Document element keeps its values as expressions"));
    }

    // replaceOne

    @Test
    public void testReplaceOneWithStringObjectId() {
        final TestEntity replacement = new TestEntity();
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.replaceOne(HEX_ID, replacement)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.replaceOne(HEX_ID, replacement)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).replaceOne(HEX_ID, replacement);
    }

    @Test
    public void testReplaceOneWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final TestEntity replacement = new TestEntity();
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.replaceOne(objectId, replacement)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.replaceOne(objectId, replacement)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).replaceOne(objectId, replacement);
    }

    @Test
    public void testReplaceOneWithFilter() {
        final Bson filter = new Document("id", 456);
        final TestEntity replacement = new TestEntity();
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.replaceOne(filter, replacement)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.replaceOne(filter, replacement)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).replaceOne(filter, replacement);
    }

    @Test
    public void testReplaceOneWithFilterAndOptions() {
        final Bson filter = new Document("key", "value");
        final TestEntity replacement = new TestEntity();
        final ReplaceOptions options = new ReplaceOptions().upsert(true);
        final UpdateResult mockResult = mock(UpdateResult.class);

        when(mockExecutor.replaceOne(filter, replacement, options)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.replaceOne(filter, replacement, options)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).replaceOne(filter, replacement, options);
    }

    // deleteOne & deleteMany

    @Test
    public void testDeleteOneWithStringObjectId() {
        final DeleteResult mockResult = mock(DeleteResult.class);

        when(mockExecutor.deleteOne(HEX_ID)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.deleteOne(HEX_ID)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).deleteOne(HEX_ID);
    }

    @Test
    public void testDeleteOneWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final DeleteResult mockResult = mock(DeleteResult.class);

        when(mockExecutor.deleteOne(objectId)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.deleteOne(objectId)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).deleteOne(objectId);
    }

    @Test
    public void testDeleteOneWithFilter() {
        final Bson filter = new Document("status", "deleted");
        final DeleteResult mockResult = mock(DeleteResult.class);

        when(mockExecutor.deleteOne(filter)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.deleteOne(filter)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).deleteOne(filter);
    }

    @Test
    public void testDeleteOneWithFilterAndOptions() {
        final Bson filter = new Document("expired", true);
        final DeleteOptions options = new DeleteOptions();
        final DeleteResult mockResult = mock(DeleteResult.class);

        when(mockExecutor.deleteOne(filter, options)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.deleteOne(filter, options)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).deleteOne(filter, options);
    }

    @Test
    public void testDeleteMany() {
        final Bson filter = new Document("obsolete", true);
        final DeleteResult mockResult = mock(DeleteResult.class);

        when(mockExecutor.deleteMany(filter)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.deleteMany(filter)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).deleteMany(filter);
    }

    @Test
    public void testDeleteManyWithOptions() {
        final Bson filter = new Document("category", "archived");
        final DeleteOptions options = new DeleteOptions();
        final DeleteResult mockResult = mock(DeleteResult.class);

        when(mockExecutor.deleteMany(filter, options)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.deleteMany(filter, options)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).deleteMany(filter, options);
    }

    // bulkInsert & bulkWrite

    @Test
    public void testBulkInsert() {
        final Collection<TestEntity> entities = Arrays.asList(new TestEntity(), new TestEntity());
        final BulkWriteResult bulkResult = mock(BulkWriteResult.class);

        when(mockExecutor.bulkInsert(entities)).thenReturn(Mono.just(bulkResult));

        StepVerifier.create(mapper.bulkInsert(entities)).expectNext(bulkResult).verifyComplete();

        verify(mockExecutor).bulkInsert(entities);
    }

    @Test
    public void testBulkInsertWithOptions() {
        final Collection<TestEntity> entities = Arrays.asList(new TestEntity(), new TestEntity());
        final BulkWriteOptions options = new BulkWriteOptions().ordered(false);
        final BulkWriteResult bulkResult = mock(BulkWriteResult.class);

        when(mockExecutor.bulkInsert(entities, options)).thenReturn(Mono.just(bulkResult));

        StepVerifier.create(mapper.bulkInsert(entities, options)).expectNext(bulkResult).verifyComplete();

        verify(mockExecutor).bulkInsert(entities, options);
    }

    @Test
    public void testBulkWrite() {
        final List<WriteModel<Document>> requests = Arrays.asList(new InsertOneModel<>(new Document("id", 1)));
        final BulkWriteResult mockResult = mock(BulkWriteResult.class);

        when(mockExecutor.bulkWrite(requests)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.bulkWrite(requests)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).bulkWrite(requests);
    }

    @Test
    public void testBulkWriteWithOptions() {
        final List<WriteModel<Document>> requests = Arrays.asList(new InsertOneModel<>(new Document("name", "test")));
        final BulkWriteOptions options = new BulkWriteOptions();
        final BulkWriteResult mockResult = mock(BulkWriteResult.class);

        when(mockExecutor.bulkWrite(requests, options)).thenReturn(Mono.just(mockResult));

        StepVerifier.create(mapper.bulkWrite(requests, options)).expectNext(mockResult).verifyComplete();

        verify(mockExecutor).bulkWrite(requests, options);
    }

    // findOneAndUpdate, findOneAndReplace, findOneAndDelete

    @Test
    public void testFindOneAndUpdate() {
        final Bson filter = new Document("id", 123);
        final TestEntity update = new TestEntity();
        final TestEntity result = new TestEntity();

        when(mockExecutor.findOneAndUpdate(filter, update, TestEntity.class)).thenReturn(Mono.just(result));

        StepVerifier.create(mapper.findOneAndUpdate(filter, update)).expectNext(result).verifyComplete();

        verify(mockExecutor).findOneAndUpdate(filter, update, TestEntity.class);
    }

    @Test
    public void testFindOneAndUpdateWithOptions() {
        final Bson filter = new Document("key", "value");
        final TestEntity update = new TestEntity();
        final FindOneAndUpdateOptions options = new FindOneAndUpdateOptions().upsert(true);
        final TestEntity result = new TestEntity();

        when(mockExecutor.findOneAndUpdate(filter, update, options, TestEntity.class)).thenReturn(Mono.just(result));

        StepVerifier.create(mapper.findOneAndUpdate(filter, update, options)).expectNext(result).verifyComplete();

        verify(mockExecutor).findOneAndUpdate(filter, update, options, TestEntity.class);
    }

    @Test
    public void testFindOneAndUpdateWithCollection() {
        final Bson filter = new Document("name", "test");
        final Collection<TestEntity> objList = Arrays.asList(new TestEntity());
        final TestEntity result = new TestEntity();

        when(mockExecutor.findOneAndUpdate(filter, objList, TestEntity.class)).thenReturn(Mono.just(result));

        StepVerifier.create(mapper.findOneAndUpdate(filter, objList)).expectNext(result).verifyComplete();

        verify(mockExecutor).findOneAndUpdate(filter, objList, TestEntity.class);
    }

    @Test
    public void testFindOneAndUpdateWithCollectionAndOptions() {
        final Bson filter = new Document("status", "pending");
        final Collection<TestEntity> objList = Arrays.asList(new TestEntity());
        final FindOneAndUpdateOptions options = new FindOneAndUpdateOptions();
        final TestEntity result = new TestEntity();

        when(mockExecutor.findOneAndUpdate(filter, objList, options, TestEntity.class)).thenReturn(Mono.just(result));

        StepVerifier.create(mapper.findOneAndUpdate(filter, objList, options)).expectNext(result).verifyComplete();

        verify(mockExecutor).findOneAndUpdate(filter, objList, options, TestEntity.class);
    }

    @Test
    public void testFindOneAndReplace() {
        final Bson filter = new Document("id", 789);
        final TestEntity replacement = new TestEntity();
        final TestEntity result = new TestEntity();

        when(mockExecutor.findOneAndReplace(filter, replacement, TestEntity.class)).thenReturn(Mono.just(result));

        StepVerifier.create(mapper.findOneAndReplace(filter, replacement)).expectNext(result).verifyComplete();

        verify(mockExecutor).findOneAndReplace(filter, replacement, TestEntity.class);
    }

    @Test
    public void testFindOneAndReplaceWithOptions() {
        final Bson filter = new Document("key", "oldValue");
        final TestEntity replacement = new TestEntity();
        final FindOneAndReplaceOptions options = new FindOneAndReplaceOptions().upsert(true);
        final TestEntity result = new TestEntity();

        when(mockExecutor.findOneAndReplace(filter, replacement, options, TestEntity.class)).thenReturn(Mono.just(result));

        StepVerifier.create(mapper.findOneAndReplace(filter, replacement, options)).expectNext(result).verifyComplete();

        verify(mockExecutor).findOneAndReplace(filter, replacement, options, TestEntity.class);
    }

    @Test
    public void testFindOneAndDelete() {
        final Bson filter = new Document("toDelete", true);
        final TestEntity result = new TestEntity();

        when(mockExecutor.findOneAndDelete(filter, TestEntity.class)).thenReturn(Mono.just(result));

        StepVerifier.create(mapper.findOneAndDelete(filter)).expectNext(result).verifyComplete();

        verify(mockExecutor).findOneAndDelete(filter, TestEntity.class);
    }

    @Test
    public void testFindOneAndDeleteWithOptions() {
        final Bson filter = new Document("expired", true);
        final FindOneAndDeleteOptions options = new FindOneAndDeleteOptions();
        final TestEntity result = new TestEntity();

        when(mockExecutor.findOneAndDelete(filter, options, TestEntity.class)).thenReturn(Mono.just(result));

        StepVerifier.create(mapper.findOneAndDelete(filter, options)).expectNext(result).verifyComplete();

        verify(mockExecutor).findOneAndDelete(filter, options, TestEntity.class);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testFindOneAndModifyConversionFailureIsSignalledAfterTheWriteAndRetryRunsItAgain() {
        final MongoCollection<Document> coll = mock(MongoCollection.class);
        final AtomicInteger writes = new AtomicInteger();
        final Mono<Document> returnedDocument = Mono.fromCallable(() -> {
            writes.incrementAndGet();
            return new Document("name", "n").append("value", "notANumber");
        });
        when(coll.findOneAndUpdate(any(Bson.class), any(Bson.class))).thenReturn(returnedDocument);
        when(coll.findOneAndReplace(any(Bson.class), any(Document.class))).thenReturn(returnedDocument);
        when(coll.findOneAndDelete(any(Bson.class))).thenReturn(returnedDocument);

        final MongoCollectionMapper<TestEntity> entityMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(coll), TestEntity.class);
        final TestEntity entity = new TestEntity();
        entity.setName("n");
        final Bson filter = new Document("k", 1);

        final List<Supplier<Mono<TestEntity>>> calls = List.of(() -> entityMapper.findOneAndUpdate(filter, entity),
                () -> entityMapper.findOneAndReplace(filter, entity), () -> entityMapper.findOneAndDelete(filter));

        assertAll(calls.stream().map(call -> (Executable) () -> {
            writes.set(0);
            StepVerifier.create(call.get().retry(1)).verifyError(IllegalArgumentException.class);
            assertEquals(2, writes.get(), "the write runs on the first subscription and again on the retry");
        }));
    }

    // distinct

    @Test
    public void testDistinct() {
        final String fieldName = "category";
        final List<TestEntity> distinctValues = Arrays.asList(new TestEntity(), new TestEntity());
        final List<Bson> expectedPipeline = Arrays.asList(new Document("$group", new Document("_id", "$" + fieldName)),
                new Document("$project", new Document("_id", 0).append(fieldName, "$_id")));

        when(mockExecutor.aggregate(expectedPipeline, TestEntity.class)).thenReturn(Flux.fromIterable(distinctValues));

        StepVerifier.create(mapper.distinct(fieldName)).expectNextSequence(distinctValues).verifyComplete();

        verify(mockExecutor).aggregate(expectedPipeline, TestEntity.class);
    }

    @Test
    public void testDistinctNullOrEmptyFieldNameThrowsSynchronously() {
        assertThrows(IllegalArgumentException.class, () -> mapper.distinct(null));
        assertThrows(IllegalArgumentException.class, () -> mapper.distinct(""));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testDistinctWithFilter() {
        final String fieldName = "type";
        final Bson filter = new Document("active", true);
        final List<TestEntity> distinctValues = Arrays.asList(new TestEntity());

        when(mockExecutor.aggregate(anyList(), eq(TestEntity.class))).thenReturn(Flux.fromIterable(distinctValues));

        StepVerifier.create(mapper.distinct(fieldName, filter)).expectNextSequence(distinctValues).verifyComplete();

        final ArgumentCaptor<List> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        verify(mockExecutor).aggregate(pipelineCaptor.capture(), eq(TestEntity.class));

        final List<?> pipeline = pipelineCaptor.getValue();
        assertEquals(3, pipeline.size());
        assertEquals(new Document("$group", new Document("_id", "$" + fieldName)), pipeline.get(1));
        assertEquals(new Document("$project", new Document("_id", 0).append(fieldName, "$_id")), pipeline.get(2));
    }

    @Test
    public void testDistinctWithFilterNullArgsThrowSynchronously() {
        assertThrows(IllegalArgumentException.class, () -> mapper.distinct(null, new Document("active", true)));
        assertThrows(IllegalArgumentException.class, () -> mapper.distinct("type", null));
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testDistinctDottedFieldIntoScalarRowTypeSendsGroupOnlyPipelineAndEmitsValues() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final AggregatePublisher<Document> publisher = mock(AggregatePublisher.class, RETURNS_SELF);
        when(collection.aggregate(anyList(), eq(Document.class))).thenReturn(publisher);
        doAnswer(invocation -> {
            Flux.just(new Document("_id", "Paris"), new Document("_id", "Rome")).subscribe(invocation.<Subscriber<? super Document>> getArgument(0));
            return null;
        }).when(publisher).subscribe(any());

        final MongoCollectionMapper<String> stringMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection), String.class);
        final Bson filter = new Document("active", true);

        StepVerifier.create(stringMapper.distinct("address.city")).expectNext("Paris", "Rome").verifyComplete();
        StepVerifier.create(stringMapper.distinct("address.city", filter)).expectNext("Paris", "Rome").verifyComplete();

        final ArgumentCaptor<List> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        verify(collection, times(2)).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(Arrays.asList(new Document("$group", new Document("_id", "$address.city"))), pipelineCaptor.getAllValues().get(0));
        final List<?> filtered = pipelineCaptor.getAllValues().get(1);
        assertEquals(2, filtered.size());
        assertEquals(new Document("$group", new Document("_id", "$address.city")), filtered.get(1));
    }

    @Test
    public void testDistinctBsonScalarsReadTheGroupKeyDirectly() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        final MongoCollectionExecutor exec = aggregateExecutor(pipelines, List.of());
        final Document group = new Document("$group", new Document("_id", "$a.b"));

        for (final Class<?> type : List.of(Binary.class, Code.class, CodeWithScope.class, Symbol.class, BsonString.class, BsonInt32.class, BsonBinary.class,
                BsonRegularExpression.class, BsonNull.class, BsonValue.class)) {
            new MongoCollectionMapper<>(exec, type).distinct("a.b").blockLast();
            assertEquals(List.of(group), pipelines.getLast(), type::getName);
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testDistinctReadsBsonValueRowTypesAsSingleValues() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        final Binary bin1 = new Binary(new byte[] { 1 });
        final Binary bin2 = new Binary(new byte[] { 2 });
        final Code code1 = new Code("f1");
        final Code code2 = new Code("f2");
        final MongoCollection<Document> coll = mock(MongoCollection.class);
        when(coll.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<Document> pipeline = invocation.getArgument(0);
            pipelines.add(pipeline);
            final String field = ((String) ((Document) pipeline.get(0).get("$group")).get("_id")).substring(1);
            final boolean projected = pipeline.stream().anyMatch(stage -> stage.containsKey("$project"));
            final List<Document> rows = "n.bin".equals(field)
                    ? (projected ? List.of(new Document("n", new Document("bin", bin1)), new Document("n", new Document("bin", bin2)))
                            : List.of(new Document("_id", bin1), new Document("_id", bin2)))
                    : (projected ? List.of(new Document("c", "f1"), new Document("c", "f2")) : List.of(new Document("_id", code1), new Document("_id", code2)));
            final AggregatePublisher<Document> publisher = mock(AggregatePublisher.class);
            doAnswer(subscribe -> {
                Flux.fromIterable(rows).subscribe((Subscriber<? super Document>) subscribe.getArgument(0));
                return null;
            }).when(publisher).subscribe(any());
            return publisher;
        });

        final MongoCollectionExecutor exec = new MongoCollectionExecutor(coll);
        final MongoCollectionMapper<Binary> binaryMapper = new MongoCollectionMapper<>(exec, Binary.class);
        final MongoCollectionMapper<Code> codeMapper = new MongoCollectionMapper<>(exec, Code.class);

        assertAll(() -> assertEquals(List.of(bin1, bin2), binaryMapper.distinct("n.bin").collectList().block(), "dotted path into Binary"),
                () -> assertEquals(List.of(code1, code2), codeMapper.distinct("c").collectList().block(), "Code values"),
                () -> assertEquals(List.of(new Document("$group", new Document("_id", "$c"))), pipelines.get(pipelines.size() - 1),
                        "no $project stage for a BSON value row type, as for String"));
    }

    @Test
    public void testDistinctReadsEveryBsonValueRowTypeFromTheGroupRows() {
        final Object[][] cases = { { Binary.class, new Binary(new byte[] { 1, 2 }) }, { Code.class, new Code("f1") },
                { Code.class, new CodeWithScope("g1", new Document("x", 1)) }, { CodeWithScope.class, new CodeWithScope("g2", new Document("x", 2)) },
                { Symbol.class, new Symbol("s1") }, { BsonTimestamp.class, new BsonTimestamp(10, 1) },
                { BsonRegularExpression.class, new BsonRegularExpression("a+", "i") }, { BsonValue.class, new BsonTimestamp(20, 2) } };
        final List<Executable> checks = new ArrayList<>();

        for (final Object[] c : cases) {
            for (final String field : Arrays.asList("v", "n.v", "_id.part")) {
                for (final boolean filtered : new boolean[] { false, true }) {
                    final String label = ((Class<?>) c[0]).getSimpleName() + " <- " + c[1] + ", distinct(" + field + (filtered ? ", filter)" : ")");
                    final List<List<?>> pipelines = new ArrayList<>();
                    final MongoCollectionMapper<?> distinctMapper = new MongoCollectionMapper<>(
                            new MongoCollectionExecutor(serverLikeDistinctCollection(c[1], pipelines)), (Class<?>) c[0]);

                    checks.add(() -> {
                        final List<?> values = (filtered ? distinctMapper.distinct(field, new Document("ok", true)) : distinctMapper.distinct(field))
                                .collectList()
                                .block();

                        assertEquals(Arrays.asList(c[1]), values, label);
                        assertEquals(new Document("$group", new Document("_id", "$" + field)), pipelines.get(0).get(pipelines.get(0).size() - 1), label);
                    });
                }
            }
        }

        assertAll(checks);
    }

    @Test
    public void testDistinctPipelineShapeOfNonBsonValueRowTypesIsUnchanged() {
        final Object[][] cases = { { String.class, "none" }, { Integer.class, "none" }, { int.class, "match" }, { TestEntity.class, "project" },
                { Map.class, "project" }, { Document.class, "project" }, { Bson.class, "project" }, { Object.class, "project" },
                { BsonDocument.class, "project" }, { BsonArray.class, "project" } };
        final List<Executable> checks = new ArrayList<>();

        for (final Object[] c : cases) {
            for (final String field : Arrays.asList("name", "address.city", "_id.part")) {
                final List<List<?>> pipelines = new ArrayList<>();
                final MongoCollectionMapper<?> distinctMapper = new MongoCollectionMapper<>(
                        new MongoCollectionExecutor(serverLikeDistinctCollection(null, pipelines)), (Class<?>) c[0]);

                checks.add(() -> {
                    distinctMapper.distinct(field).collectList().block();
                    distinctMapper.distinct(field, new Document("ok", true)).collectList().block();

                    for (final List<?> pipeline : pipelines) {
                        final Object last = pipeline.get(pipeline.size() - 1);
                        final String label = ((Class<?>) c[0]).getSimpleName() + " " + field + " " + pipeline;

                        switch ((String) c[1]) {
                            case "none" -> assertEquals(new Document("$group", new Document("_id", "$" + field)), last, label);
                            case "match" -> assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id"), last, label);
                            default -> assertTrue(((Document) last).containsKey("$project"), label);
                        }
                    }

                    assertEquals(2, pipelines.size());
                });
            }
        }

        assertAll(checks);
    }

    @Test
    public void testDistinctIntoBsonDocumentRowTypes() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        final List<Document> rows = List.of(new Document("a", new Document("b", "x")), new Document("a", new Document("b", null)));
        final MongoCollectionExecutor exec = aggregateExecutor(pipelines, rows);

        final List<BsonDocument> bson = new MongoCollectionMapper<>(exec, BsonDocument.class).distinct("a.b").collectList().block();
        final List<RawBsonDocument> raw = new MongoCollectionMapper<>(exec, RawBsonDocument.class).distinct("a.b", new Document("k", 1)).collectList().block();

        final BsonDocument x = new BsonDocument("a", new BsonDocument("b", new BsonString("x")));
        final BsonDocument nullB = new BsonDocument("a", new BsonDocument("b", BsonNull.VALUE));
        assertEquals(List.of(x, nullB), bson);
        assertEquals(2, raw.size());
        assertInstanceOf(RawBsonDocument.class, raw.get(0));
        assertEquals(x, raw.get(0));
        assertEquals(nullB, raw.get(1));

        final Document group = new Document("$group", new Document("_id", "$a.b"));
        assertEquals(List.of(group, projectStage("a.b")), pipelines.get(0));
        assertEquals(3, pipelines.get(1).size());
        assertEquals(group, pipelines.get(1).get(1));
        assertEquals(projectStage("a.b"), pipelines.get(1).get(2));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testDistinctIntoContainerRowTypeHoldsTopLevelValue() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        final MongoCollectionExecutor exec = aggregateExecutor(pipelines, List.of(new Document("a", new Document("b", "x"))));

        final List<Object[]> arrays = new MongoCollectionMapper<>(exec, Object[].class).distinct("a.b").collectList().block();
        final List<List> lists = new MongoCollectionMapper<>(exec, List.class).distinct("a.b").collectList().block();

        assertEquals(1, arrays.size());
        assertArrayEquals(new Object[] { new Document("b", "x") }, arrays.get(0));
        assertEquals(List.of(List.of(new Document("b", "x"))), lists);
        assertEquals(projectStage("a.b"), pipelines.get(0).get(1));
        assertEquals(projectStage("a.b"), pipelines.get(1).get(1));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testDistinctEmbeddedIdPathRetainsProjectedValue() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final Document row = new Document("_id", new Document("part", "x"));
        final MongoCollectionMapper<Map> mapMapper = new MongoCollectionMapper<>(pipelineCapturingExecutor(pipeline, List.of(row)), Map.class);

        assertEquals(List.of(row), mapMapper.distinct("_id.part").collectList().block());
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("part", "$_id")))),
                ((Document) pipeline.get().get(1)).get("$project"));

        mapMapper.distinct("_id.part", new Document("active", true));
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("part", "$_id")))),
                ((Document) pipeline.get().get(2)).get("$project"));
    }

    @Test
    public void testDistinctNullGroupIsRejectedBeforePrimitiveDefaultConversion() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        when(mockExecutor.aggregate(anyList(), eq(int.class))).thenAnswer(invocation -> {
            pipelines.add(invocation.getArgument(0));
            return Flux.empty();
        });

        final MongoCollectionMapper<Integer> intMapper = new MongoCollectionMapper<>(mockExecutor, int.class);
        final Bson filter = new Document("active", true);

        StepVerifier.create(intMapper.distinct("age")).verifyComplete();
        StepVerifier.create(intMapper.distinct("age", filter)).verifyComplete();

        final Document group = new Document("$group", new Document("_id", "$age"));
        final Document nonNullGroup = NullGroupKeyStages.nonNullKeyMatch("_id");
        assertEquals(List.of(group, nonNullGroup), pipelines.get(0));
        assertEquals(3, pipelines.get(1).size());
        assertEquals(group, pipelines.get(1).get(1));
        assertEquals(nonNullGroup, pipelines.get(1).get(2));
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testDistinctExcludesNullGroupForWrapperContainerTypesAndRejectsDollarPaths() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        final MongoCollection<Document> coll = mock(MongoCollection.class);
        final AggregatePublisher<Document> publisher = mock(AggregatePublisher.class);
        when(coll.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            pipelines.add(invocation.getArgument(0));
            return publisher;
        });

        final MongoCollectionExecutor exec = new MongoCollectionExecutor(coll);
        final MongoCollectionMapper<com.landawn.abacus.util.u.Optional> optionalMapper = new MongoCollectionMapper<>(exec,
                com.landawn.abacus.util.u.Optional.class);
        final MongoCollectionMapper<Nullable> nullableMapper = new MongoCollectionMapper<>(exec, Nullable.class);

        MongoCollectionExecutorTestSupport.stubEmits(publisher, new Document("_id", "active"));
        final List<com.landawn.abacus.util.u.Optional> results = optionalMapper.distinct("status").collectList().block();
        assertEquals(List.of(com.landawn.abacus.util.u.Optional.of("active")), results);
        assertEquals(2, pipelines.get(0).size());

        MongoCollectionExecutorTestSupport.stubEmits(publisher, new Document("_id", "pending"));
        assertEquals(List.of(Nullable.of("pending")), nullableMapper.distinct("status").collectList().block());

        for (final String badPath : List.of("$status", "$ROOT", "a.$b")) {
            assertThrows(IllegalArgumentException.class, () -> optionalMapper.distinct(badPath));
        }
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testDistinctKeepsArrayValuesHoldingNull() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        final List<Document> groupOutputs = Arrays.asList(new Document("_id", Arrays.asList(1, null)), new Document("_id", Arrays.asList((Object) null)),
                new Document("_id", null), new Document("_id", List.of(2)));
        final MongoCollection<Document> coll = mock(MongoCollection.class);
        final AggregatePublisher<Document> publisher = mock(AggregatePublisher.class);
        when(coll.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<? extends Bson> pipeline = invocation.getArgument(0);
            pipelines.add(pipeline);
            MongoCollectionExecutorTestSupport.stubEmits(publisher, NullGroupKeyStages.runAfterGroup(pipeline, groupOutputs).toArray(new Document[0]));
            return publisher;
        });

        final MongoCollectionMapper<Optional> optionalMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(coll), Optional.class);
        final Document filter = new Document("enabled", true);

        final List<Optional> unfiltered = optionalMapper.distinct("tags").collectList().block();
        final List<Optional> filtered = optionalMapper.distinct("tags", filter).collectList().block();

        assertEquals(3, unfiltered.size(), unfiltered.toString());
        assertEquals(3, filtered.size(), filtered.toString());
        unfiltered.forEach(opt -> assertTrue(opt.isPresent()));
        filtered.forEach(opt -> assertTrue(opt.isPresent()));

        final Document group = new Document("$group", new Document("_id", "$tags"));
        assertEquals(List.of(group, NullGroupKeyStages.nonNullKeyMatch("_id")), pipelines.get(0));
        assertEquals(3, pipelines.get(1).size());
        assertEquals(List.of(group, NullGroupKeyStages.nonNullKeyMatch("_id")), pipelines.get(1).subList(1, 3));
    }

    // aggregate

    @Test
    public void testAggregate() {
        final List<Bson> pipeline = Arrays.asList(new Document("$match", new Document("status", "active")));
        final List<TestEntity> results = Arrays.asList(new TestEntity());

        when(mockExecutor.aggregate(pipeline, TestEntity.class)).thenReturn(Flux.fromIterable(results));

        StepVerifier.create(mapper.aggregate(pipeline)).expectNextSequence(results).verifyComplete();

        verify(mockExecutor).aggregate(pipeline, TestEntity.class);
    }

    // groupBy & groupByAndCount

    @Test
    public void testGroupBy() {
        final String fieldName = "department";
        final List<TestEntity> results = Arrays.asList(new TestEntity());

        when(mockExecutor.groupBy(fieldName, TestEntity.class)).thenReturn(Flux.fromIterable(results));

        StepVerifier.create(mapper.groupBy(fieldName)).expectNextSequence(results).verifyComplete();

        verify(mockExecutor).groupBy(fieldName, TestEntity.class);
    }

    @Test
    public void testGroupByMultipleFields() {
        final Collection<String> fieldNames = Arrays.asList("category", "status");
        final List<TestEntity> results = Arrays.asList(new TestEntity());

        when(mockExecutor.groupBy(fieldNames, TestEntity.class)).thenReturn(Flux.fromIterable(results));

        StepVerifier.create(mapper.groupBy(fieldNames)).expectNextSequence(results).verifyComplete();

        verify(mockExecutor).groupBy(fieldNames, TestEntity.class);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testMultiFieldGroupByIntoSingleValueTypeSignalsIllegalArgumentException() {
        final org.mockito.MockSettings lenient = Mockito.withSettings().strictness(Strictness.LENIENT);
        final MongoCollection<Document> collection = mock(MongoCollection.class, lenient);
        final AggregatePublisher<Document> aggregatePublisher = mock(AggregatePublisher.class, lenient);
        when(collection.aggregate(anyList(), eq(Document.class))).thenReturn(aggregatePublisher);
        doAnswer(invocation -> {
            Flux.just(new Document("f", "a").append("g", "x")).subscribe((Subscriber<? super Document>) invocation.getArgument(0));
            return null;
        }).when(aggregatePublisher).subscribe(any());

        final MongoCollectionMapper<String> stringMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection), String.class);
        final Flux<String> groups = stringMapper.groupBy(List.of("f", "g"));

        StepVerifier.create(groups)
                .expectErrorSatisfies(e -> assertAll(() -> assertEquals(IllegalArgumentException.class, e.getClass()),
                        () -> assertTrue(e.getMessage().startsWith("Cannot convert document with multiple non-_id fields to single-value type"),
                                e.getMessage())))
                .verify(TIMEOUT);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testSiblingDottedGroupFieldsIntoSingleValueTypeConvertTheNestedDocument() {
        final org.mockito.MockSettings lenient = Mockito.withSettings().strictness(Strictness.LENIENT);
        final MongoCollection<Document> collection = mock(MongoCollection.class, lenient);
        final AggregatePublisher<Document> aggregatePublisher = mock(AggregatePublisher.class, lenient);
        when(collection.aggregate(anyList(), eq(Document.class))).thenReturn(aggregatePublisher);
        doAnswer(invocation -> {
            Flux.just(new Document("a", new Document("b", "x").append("c", "y"))).subscribe((Subscriber<? super Document>) invocation.getArgument(0));
            return null;
        }).when(aggregatePublisher).subscribe(any());

        final MongoCollectionExecutor exec = new MongoCollectionExecutor(collection);
        final List<String> mapperRows = new MongoCollectionMapper<>(exec, String.class).groupBy(List.of("a.b", "a.c")).collectList().block(TIMEOUT);
        final List<String> executorRows = exec.groupBy(List.of("a.b", "a.c"), String.class).collectList().block(TIMEOUT);

        assertAll(() -> assertEquals(1, mapperRows.size()),
                () -> assertTrue(mapperRows.get(0).contains("\"x\"") && mapperRows.get(0).contains("\"y\""), mapperRows.get(0)),
                () -> assertEquals(mapperRows, executorRows));
    }

    @Test
    public void testGroupByAndCount() {
        final String fieldName = "status";
        final List<TestEntity> results = Arrays.asList(new TestEntity());

        when(mockExecutor.groupByAndCount(fieldName, TestEntity.class)).thenReturn(Flux.fromIterable(results));

        StepVerifier.create(mapper.groupByAndCount(fieldName)).expectNextSequence(results).verifyComplete();

        verify(mockExecutor).groupByAndCount(fieldName, TestEntity.class);
    }

    @Test
    public void testGroupByAndCountMultipleFields() {
        final Collection<String> fieldNames = Arrays.asList("type", "region");
        final List<TestEntity> results = Arrays.asList(new TestEntity());

        when(mockExecutor.groupByAndCount(fieldNames, TestEntity.class)).thenReturn(Flux.fromIterable(results));

        StepVerifier.create(mapper.groupByAndCount(fieldNames)).expectNextSequence(results).verifyComplete();

        verify(mockExecutor).groupByAndCount(fieldNames, TestEntity.class);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGroupByAndCountRejectsGroupFieldNamedCountForEntityMapper() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final AggregatePublisher<Document> publisher = mock(AggregatePublisher.class);
        when(collection.aggregate(anyList(), eq(Document.class))).thenReturn(publisher);

        final MongoCollectionExecutor exec = new MongoCollectionExecutor(collection);
        final MongoCollectionMapper<TestEntity> entityMapper = new MongoCollectionMapper<>(exec, TestEntity.class);

        final IllegalArgumentException single = assertThrows(IllegalArgumentException.class, () -> entityMapper.groupByAndCount("count"));
        assertEquals(MongoCollectionExecutorTestSupport.COUNT_COLUMN_CONFLICT, single.getMessage());
        assertThrows(IllegalArgumentException.class, () -> entityMapper.groupByAndCount(Arrays.asList("name", "count")));
        verifyNoInteractions(collection);

        final MongoCollectionMapper<Document> documentMapper = new MongoCollectionMapper<>(exec, Document.class);
        documentMapper.groupByAndCount("count");
        documentMapper.groupByAndCount(Arrays.asList("name", "count"));
        verify(collection, times(2)).aggregate(anyList(), eq(Document.class));
    }

    // mapReduce

    @Test
    public void testMapReduce() {
        final String mapFunction = "function() { emit(this.category, 1); }";
        final String reduceFunction = "function(key, values) { return Array.sum(values); }";
        final List<TestEntity> results = Arrays.asList(new TestEntity());

        when(mockExecutor.mapReduce(mapFunction, reduceFunction, TestEntity.class)).thenReturn(Flux.fromIterable(results));

        StepVerifier.create(mapper.mapReduce(mapFunction, reduceFunction)).expectNextSequence(results).verifyComplete();

        verify(mockExecutor).mapReduce(mapFunction, reduceFunction, TestEntity.class);
    }

    // Helpers & fixture types

    private static <E> MongoCollectionMapper<E> mapperReturning(final Class<E> entityClass, final Document... rows) {
        return MongoCollectionExecutorTestSupport.mapperReturning(entityClass, rows);
    }

    private static Document projectStage(final String fieldName) {
        return new Document("$project", new Document("_id", 0).append(fieldName, "$_id"));
    }

    @SuppressWarnings("unchecked")
    private static MongoCollectionExecutor aggregateExecutor(final List<List<? extends Bson>> pipelines, final List<Document> rows) {
        final MongoCollection<Document> collection = mock(MongoCollection.class);

        when(collection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            pipelines.add(invocation.getArgument(0));
            final AggregatePublisher<Document> publisher = mock(AggregatePublisher.class);
            doAnswer(subscribe -> {
                Flux.fromIterable(rows).subscribe(subscribe.<Subscriber<Document>> getArgument(0));
                return null;
            }).when(publisher).subscribe(any());
            return publisher;
        });

        return new MongoCollectionExecutor(collection);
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
    private static MongoCollection<Document> serverLikeDistinctCollection(final Object value, final List<List<?>> pipelines) {
        final MongoCollection<Document> coll = mock(MongoCollection.class);

        when(coll.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<?> pipeline = invocation.getArgument(0);
            pipelines.add(pipeline);
            final List<Document> rows = new ArrayList<>();

            if (value != null) {
                final Document group = (Document) pipeline.stream()
                        .filter(stage -> stage instanceof Document && ((Document) stage).containsKey("$group"))
                        .findFirst()
                        .get();
                final String[] path = ((String) ((Document) group.get("$group")).get("_id")).substring(1).split("\\.");
                final boolean projected = pipeline.stream().anyMatch(stage -> stage instanceof Document && ((Document) stage).containsKey("$project"));

                if (projected) {
                    final Object shown = value instanceof Code && !(value instanceof CodeWithScope) ? ((Code) value).getCode()
                            : value instanceof Symbol ? ((Symbol) value).getSymbol() : value;
                    rows.add(path.length == 1 ? new Document(path[0], shown) : new Document(path[0], new Document(path[1], shown)));
                } else {
                    rows.add(new Document("_id", value));
                }
            }

            final AggregatePublisher<Document> publisher = mock(AggregatePublisher.class);
            doAnswer(subscribe -> {
                Flux.fromIterable(rows).subscribe((Subscriber<? super Document>) subscribe.getArgument(0));
                return null;
            }).when(publisher).subscribe(any());
            return publisher;
        });

        return coll;
    }

    private static Document innerDocument(final String ownId) {
        return new Document("_id", "embedded-_id").append("id", ownId).append("nums", Arrays.asList(1, 2)).append("day", UTC_MIDNIGHT);
    }

    private static void assertInner(final String label, final String expectedId, final Inner inner) {
        assertAll(label, () -> assertEquals(expectedId, inner.getId()), () -> assertEquals(Arrays.asList(1L, 2L), inner.getNums()),
                () -> assertEquals(Long.class, ((List<?>) inner.getNums()).get(0).getClass()), () -> assertEquals(LocalDate.of(2024, 3, 5), inner.getDay()));
    }

    static class TestEntity {
        private String id;
        private String name;
        private int value;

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

        public int getValue() {
            return value;
        }

        public void setValue(final int value) {
            this.value = value;
        }
    }

    public static class LiteralNoteEntity {
        private String note;

        public String getNote() {
            return note;
        }

        public void setNote(final String note) {
            this.note = note;
        }
    }

    public static class Inner {
        private String id;
        private List<Long> nums;
        private LocalDate day;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<Long> getNums() {
            return nums;
        }

        public void setNums(final List<Long> nums) {
            this.nums = nums;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }
    }

    public record UserRecord(String id, String name) {
    }

    public record LongIdRecord(Long id, String name) {
    }

    public record ProductRecord(@Id String productId, @Column(name = "UPC") Integer high, @Column(name = "upc") Integer low) {
    }
}
