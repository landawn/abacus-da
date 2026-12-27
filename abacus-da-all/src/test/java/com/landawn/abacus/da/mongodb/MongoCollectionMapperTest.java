package com.landawn.abacus.da.mongodb;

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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import org.bson.BsonArray;
import org.bson.BsonDocument;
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
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.invocation.InvocationOnMock;

import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.u.OptionalBoolean;
import com.landawn.abacus.util.u.OptionalByte;
import com.landawn.abacus.util.u.OptionalChar;
import com.landawn.abacus.util.u.OptionalDouble;
import com.landawn.abacus.util.u.OptionalFloat;
import com.landawn.abacus.util.u.OptionalInt;
import com.landawn.abacus.util.u.OptionalLong;
import com.landawn.abacus.util.u.OptionalShort;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.DeleteOptions;
import com.mongodb.client.model.EstimatedDocumentCountOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndDeleteOptions;
import com.mongodb.client.model.FindOneAndReplaceOptions;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.InsertManyOptions;
import com.mongodb.client.model.InsertOneOptions;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.WriteModel;
import com.mongodb.client.result.DeleteResult;
import com.mongodb.client.result.InsertManyResult;
import com.mongodb.client.result.InsertOneResult;
import com.mongodb.client.result.UpdateResult;

public class MongoCollectionMapperTest extends MockitoTestBase {

    private static final Bson FILTER = Filters.eq("k", 1);
    private static final Date UTC_MIDNIGHT = new Date(LocalDate.of(2024, 3, 5).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());
    private static final Document GROUP_A_B = new Document("$group", new Document("_id", "$a.b"));
    private static final Document PROJECT_A_B = new Document("$project", new Document("_id", 0).append("a.b", "$_id"));

    @Mock
    private MongoCollectionExecutor mockCollExecutor;

    private MongoCollectionMapper<TestEntity> mapper;

    @BeforeEach
    public void setUp() {
        mapper = new MongoCollectionMapper<>(mockCollExecutor, TestEntity.class);
    }

    // ---- collectionExecutor ----

    @Test
    public void testCollExecutor() {
        final MongoCollectionExecutor result = mapper.collectionExecutor();
        assertSame(mockCollExecutor, result);
    }

    // ---- Delegation contract of the whole mapper ----

    @Test
    public void testEveryOperationDelegatesItsArgumentsInOrderAndTheMappedType() throws Exception {
        final List<InvocationOnMock> calls = new ArrayList<>();
        final MongoCollectionExecutor executor = mock(MongoCollectionExecutor.class, invocation -> {
            calls.add(invocation);
            return Answers.RETURNS_DEFAULTS.answer(invocation);
        });
        final MongoCollectionMapper<TestEntity> target = new MongoCollectionMapper<>(executor, TestEntity.class);
        int operations = 0;

        for (final Method method : MongoCollectionMapper.class.getDeclaredMethods()) {
            // distinct builds an aggregation instead of delegating to its own twin.
            if (!Modifier.isPublic(method.getModifiers()) || method.isSynthetic() || Set.of("collectionExecutor", "distinct").contains(method.getName())) {
                continue;
            }

            final List<Object> expected = new ArrayList<>();
            for (final Class<?> type : method.getParameterTypes()) {
                expected.add(delegationArgument(type, expected.size()));
            }

            calls.clear();
            method.invoke(target, expected.toArray());
            operations++;

            if (!method.getName().startsWith("queryFor") && hasTypedOverload(method)) {
                expected.add(TestEntity.class); // the overload without a type would return plain documents
            }

            assertEquals(1, calls.size(), method::toGenericString);
            assertEquals(method.getName(), calls.getFirst().getMethod().getName());
            assertEquals(expected, Arrays.asList(calls.getFirst().getArguments()), method::toGenericString);
        }

        assertTrue(operations > 80, "operations: " + operations);
    }

    private static boolean hasTypedOverload(final Method method) {
        final Class<?>[] types = Arrays.copyOf(method.getParameterTypes(), method.getParameterCount() + 1);
        types[types.length - 1] = Class.class;
        return Arrays.stream(MongoCollectionExecutor.class.getDeclaredMethods())
                .anyMatch(candidate -> candidate.getName().equals(method.getName()) && Arrays.equals(candidate.getParameterTypes(), types));
    }

    /** Creates an argument that differs at every position, so that two swapped ones are noticed. */
    private static Object delegationArgument(final Class<?> type, final int index) throws ReflectiveOperationException {
        if (type == int.class) {
            return 10 + index;
        } else if (type == String.class) {
            return "text" + index;
        } else if (type == ObjectId.class) {
            return new ObjectId();
        } else if (type == Class.class) {
            return Date.class;
        } else if (type == Bson.class || type == Object.class) {
            return new Document("field" + index, index);
        } else if (Collection.class.isAssignableFrom(type)) {
            return List.of("element" + index);
        }

        return type.getDeclaredConstructor().newInstance(); // the options classes
    }

    // ---- exists, count, estimatedDocumentCount ----

    @Test
    public void testExistsWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        when(mockCollExecutor.exists(objectId)).thenReturn(true);

        assertTrue(mapper.exists(objectId));
        verify(mockCollExecutor).exists(objectId);
    }

    @Test
    public void testExistsWithObjectId() {
        final ObjectId objectId = new ObjectId();
        when(mockCollExecutor.exists(objectId)).thenReturn(false);

        assertFalse(mapper.exists(objectId));
        verify(mockCollExecutor).exists(objectId);
    }

    @Test
    public void testExistsWithBsonFilter() {
        final Document filter = new Document("name", "test");
        when(mockCollExecutor.exists(filter)).thenReturn(true);

        assertTrue(mapper.exists(filter));
        verify(mockCollExecutor).exists(filter);
    }

    @Test
    public void testCount() {
        when(mockCollExecutor.count()).thenReturn(100L);

        assertEquals(100L, mapper.count());
        verify(mockCollExecutor).count();
    }

    @Test
    public void testCountWithFilter() {
        final Document filter = new Document("status", "active");
        when(mockCollExecutor.count(filter)).thenReturn(50L);

        assertEquals(50L, mapper.count(filter));
        verify(mockCollExecutor).count(filter);
    }

    @Test
    public void testCountWithFilterAndOptions() {
        final Document filter = new Document("status", "active");
        final CountOptions options = new CountOptions();
        when(mockCollExecutor.count(filter, options)).thenReturn(25L);

        assertEquals(25L, mapper.count(filter, options));
        verify(mockCollExecutor).count(filter, options);
    }

    @Test
    public void testEstimatedDocumentCount() {
        final EstimatedDocumentCountOptions options = new EstimatedDocumentCountOptions();
        when(mockCollExecutor.estimatedDocumentCount()).thenReturn(12L);
        when(mockCollExecutor.estimatedDocumentCount(options)).thenReturn(34L);

        assertEquals(12L, mapper.estimatedDocumentCount());
        assertEquals(34L, mapper.estimatedDocumentCount(options));
        verify(mockCollExecutor).estimatedDocumentCount();
        verify(mockCollExecutor).estimatedDocumentCount(options);
    }

    // ---- get, gett, findFirst, list ----

    @Test
    public void testGetWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        final TestEntity entity = new TestEntity();
        when(mockCollExecutor.get(objectId, TestEntity.class)).thenReturn(Optional.of(entity));

        final Optional<TestEntity> result = mapper.get(objectId);
        assertTrue(result.isPresent());
        verify(mockCollExecutor).get(objectId, TestEntity.class);
    }

    @Test
    public void testGetWithObjectId() {
        final ObjectId objectId = new ObjectId();
        when(mockCollExecutor.get(objectId, TestEntity.class)).thenReturn(Optional.empty());

        final Optional<TestEntity> result = mapper.get(objectId);
        assertFalse(result.isPresent());
        verify(mockCollExecutor).get(objectId, TestEntity.class);
    }

    @Test
    public void testGetWithSelectPropNames() {
        final String objectId = "507f1f77bcf86cd799439011";
        final Collection<String> selectPropNames = Arrays.asList("name", "status");
        final TestEntity entity = new TestEntity();
        when(mockCollExecutor.get(objectId, selectPropNames, TestEntity.class)).thenReturn(Optional.of(entity));

        final Optional<TestEntity> result = mapper.get(objectId, selectPropNames);
        assertTrue(result.isPresent());
        verify(mockCollExecutor).get(objectId, selectPropNames, TestEntity.class);
    }

    @Test
    public void testGetWithObjectIdAndSelectPropNames() {
        final ObjectId objectId = new ObjectId();
        final Collection<String> select = Arrays.asList("name");
        when(mockCollExecutor.get(objectId, select, TestEntity.class)).thenReturn(Optional.<TestEntity> empty());

        final Optional<TestEntity> result = mapper.get(objectId, select);
        assertNotNull(result);
        verify(mockCollExecutor).get(objectId, select, TestEntity.class);
    }

    @Test
    public void testGettWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        final TestEntity entity = new TestEntity();
        when(mockCollExecutor.gett(objectId, TestEntity.class)).thenReturn(entity);

        assertNotNull(mapper.gett(objectId));
        verify(mockCollExecutor).gett(objectId, TestEntity.class);
    }

    @Test
    public void testGettWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final TestEntity entity = new TestEntity();
        when(mockCollExecutor.gett(objectId, TestEntity.class)).thenReturn(entity);

        assertSame(entity, mapper.gett(objectId));
        verify(mockCollExecutor).gett(objectId, TestEntity.class);
    }

    @Test
    public void testGettWithStringObjectIdAndSelectPropNames() {
        final String objectId = "507f1f77bcf86cd799439011";
        final Collection<String> select = Arrays.asList("name");
        final TestEntity entity = new TestEntity();
        when(mockCollExecutor.gett(objectId, select, TestEntity.class)).thenReturn(entity);

        assertSame(entity, mapper.gett(objectId, select));
        verify(mockCollExecutor).gett(objectId, select, TestEntity.class);
    }

    @Test
    public void testGettWithObjectIdAndSelectPropNames() {
        final ObjectId objectId = new ObjectId();
        final Collection<String> select = Arrays.asList("name");
        final TestEntity entity = new TestEntity();
        when(mockCollExecutor.gett(objectId, select, TestEntity.class)).thenReturn(entity);

        assertSame(entity, mapper.gett(objectId, select));
        verify(mockCollExecutor).gett(objectId, select, TestEntity.class);
    }

    @Test
    public void testFindFirst() {
        final Document filter = new Document("name", "test");
        final TestEntity entity = new TestEntity();
        when(mockCollExecutor.findFirst(filter, TestEntity.class)).thenReturn(Optional.of(entity));

        assertTrue(mapper.findFirst(filter).isPresent());
        verify(mockCollExecutor).findFirst(filter, TestEntity.class);
    }

    @Test
    public void testFindFirstWithSelectAndFilter() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        when(mockCollExecutor.findFirst(select, filter, TestEntity.class)).thenReturn(Optional.<TestEntity> empty());

        assertNotNull(mapper.findFirst(select, filter));
        verify(mockCollExecutor).findFirst(select, filter, TestEntity.class);
    }

    @Test
    public void testFindFirstWithSelectFilterAndSort() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        when(mockCollExecutor.findFirst(select, filter, sort, TestEntity.class)).thenReturn(Optional.<TestEntity> empty());

        assertNotNull(mapper.findFirst(select, filter, sort));
        verify(mockCollExecutor).findFirst(select, filter, sort, TestEntity.class);
    }

    @Test
    public void testFindFirstWithProjectionFilterAndSort() {
        final Document proj = new Document("name", 1);
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        when(mockCollExecutor.findFirst(proj, filter, sort, TestEntity.class)).thenReturn(Optional.<TestEntity> empty());

        assertNotNull(mapper.findFirst(proj, filter, sort));
        verify(mockCollExecutor).findFirst(proj, filter, sort, TestEntity.class);
    }

    @Test
    public void testList() {
        final Document filter = new Document("status", "active");
        final List<TestEntity> entities = Arrays.asList(new TestEntity(), new TestEntity());
        when(mockCollExecutor.list(filter, TestEntity.class)).thenReturn(entities);

        assertEquals(2, mapper.list(filter).size());
        verify(mockCollExecutor).list(filter, TestEntity.class);
    }

    @Test
    public void testListWithPagination() {
        final Document filter = new Document("status", "active");
        final List<TestEntity> entities = Arrays.asList(new TestEntity());
        when(mockCollExecutor.list(filter, 10, 5, TestEntity.class)).thenReturn(entities);

        assertEquals(1, mapper.list(filter, 10, 5).size());
        verify(mockCollExecutor).list(filter, 10, 5, TestEntity.class);
    }

    @Test
    public void testListWithSelectAndFilter() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final List<TestEntity> result = Arrays.asList(new TestEntity());
        when(mockCollExecutor.list(select, filter, TestEntity.class)).thenReturn(result);

        assertSame(result, mapper.list(select, filter));
        verify(mockCollExecutor).list(select, filter, TestEntity.class);
    }

    @Test
    public void testListWithSelectFilterOffsetCount() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final List<TestEntity> result = Arrays.asList(new TestEntity());
        when(mockCollExecutor.list(select, filter, 0, 10, TestEntity.class)).thenReturn(result);

        assertSame(result, mapper.list(select, filter, 0, 10));
        verify(mockCollExecutor).list(select, filter, 0, 10, TestEntity.class);
    }

    @Test
    public void testListWithSelectFilterAndSort() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        final List<TestEntity> result = Arrays.asList(new TestEntity());
        when(mockCollExecutor.list(select, filter, sort, TestEntity.class)).thenReturn(result);

        assertSame(result, mapper.list(select, filter, sort));
        verify(mockCollExecutor).list(select, filter, sort, TestEntity.class);
    }

    @Test
    public void testListWithSelectFilterSortOffsetCount() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        final List<TestEntity> result = Arrays.asList(new TestEntity());
        when(mockCollExecutor.list(select, filter, sort, 0, 10, TestEntity.class)).thenReturn(result);

        assertSame(result, mapper.list(select, filter, sort, 0, 10));
        verify(mockCollExecutor).list(select, filter, sort, 0, 10, TestEntity.class);
    }

    @Test
    public void testListWithProjectionFilterAndSort() {
        final Document proj = new Document("name", 1);
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        final List<TestEntity> result = Arrays.asList(new TestEntity());
        when(mockCollExecutor.list(proj, filter, sort, TestEntity.class)).thenReturn(result);

        assertSame(result, mapper.list(proj, filter, sort));
        verify(mockCollExecutor).list(proj, filter, sort, TestEntity.class);
    }

    @Test
    public void testListWithProjectionFilterSortOffsetCount() {
        final Document proj = new Document("name", 1);
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        final List<TestEntity> result = Arrays.asList(new TestEntity());
        when(mockCollExecutor.list(proj, filter, sort, 0, 10, TestEntity.class)).thenReturn(result);

        assertSame(result, mapper.list(proj, filter, sort, 0, 10));
        verify(mockCollExecutor).list(proj, filter, sort, 0, 10, TestEntity.class);
    }

    @SuppressWarnings("rawtypes")
    @Test
    public void testListRejectsSeveralFieldsForObjectArrayAndCollectionTypes() {
        final ProxyFake fake = new ProxyFake(List.of(new Document("_id", 1).append("a", 1).append("b", 2)));
        final MongoCollectionMapper<Object[]> arrays = fake.mapper(Object[].class);
        final MongoCollectionMapper<List> lists = fake.mapper(List.class);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> arrays.list(FILTER)),
                () -> assertThrows(IllegalArgumentException.class, () -> arrays.list(FILTER, 0, 10)),
                () -> assertThrows(IllegalArgumentException.class, () -> arrays.list(new Document("a", 1).append("b", 1), FILTER, null)),
                () -> assertThrows(IllegalArgumentException.class, () -> lists.list(FILTER)),
                () -> assertArrayEquals(new Object[] { 1, 1, 2 }, arrays.findFirst(FILTER).get()));

        final ProxyFake single = new ProxyFake(List.of(new Document("_id", 1).append("a", List.of(1, 2))));
        assertArrayEquals(new Object[] { 1, 2 }, single.mapper(Object[].class).list(FILTER).get(0));
    }

    // ---- queryFor* scalar queries ----

    @Test
    public void testQueryForBoolean() {
        final String propName = "isActive";
        final Document filter = new Document("id", 1);
        when(mockCollExecutor.queryForBoolean(propName, filter)).thenReturn(OptionalBoolean.of(true));

        assertTrue(mapper.queryForBoolean(propName, filter).orElseThrow());
        verify(mockCollExecutor).queryForBoolean(propName, filter);
    }

    @Test
    public void testQueryForChar() {
        final String propName = "grade";
        final Document filter = new Document("id", 1);
        when(mockCollExecutor.queryForChar(propName, filter)).thenReturn(OptionalChar.of('A'));

        assertEquals('A', mapper.queryForChar(propName, filter).get());
        verify(mockCollExecutor).queryForChar(propName, filter);
    }

    @Test
    public void testQueryForByte() {
        final String propName = "level";
        final Document filter = new Document("id", 1);
        when(mockCollExecutor.queryForByte(propName, filter)).thenReturn(OptionalByte.of((byte) 5));

        assertEquals((byte) 5, mapper.queryForByte(propName, filter).get());
        verify(mockCollExecutor).queryForByte(propName, filter);
    }

    @Test
    public void testQueryForShort() {
        final String propName = "count";
        final Document filter = new Document("id", 1);
        when(mockCollExecutor.queryForShort(propName, filter)).thenReturn(OptionalShort.of((short) 100));

        assertEquals((short) 100, mapper.queryForShort(propName, filter).get());
        verify(mockCollExecutor).queryForShort(propName, filter);
    }

    @Test
    public void testQueryForInt() {
        final String propName = "age";
        final Document filter = new Document("id", 1);
        when(mockCollExecutor.queryForInt(propName, filter)).thenReturn(OptionalInt.of(25));

        assertEquals(25, mapper.queryForInt(propName, filter).get());
        verify(mockCollExecutor).queryForInt(propName, filter);
    }

    @Test
    public void testQueryForLong() {
        final String propName = "timestamp";
        final Document filter = new Document("id", 1);
        when(mockCollExecutor.queryForLong(propName, filter)).thenReturn(OptionalLong.of(1234567890L));

        assertEquals(1234567890L, mapper.queryForLong(propName, filter).get());
        verify(mockCollExecutor).queryForLong(propName, filter);
    }

    @Test
    public void testQueryForFloat() {
        final String propName = "price";
        final Document filter = new Document("id", 1);
        when(mockCollExecutor.queryForFloat(propName, filter)).thenReturn(OptionalFloat.of(19.99f));

        assertEquals(19.99f, mapper.queryForFloat(propName, filter).get(), 0.01f);
        verify(mockCollExecutor).queryForFloat(propName, filter);
    }

    @Test
    public void testQueryForDouble() {
        final String propName = "amount";
        final Document filter = new Document("id", 1);
        when(mockCollExecutor.queryForDouble(propName, filter)).thenReturn(OptionalDouble.of(99.99));

        assertEquals(99.99, mapper.queryForDouble(propName, filter).get(), 0.01);
        verify(mockCollExecutor).queryForDouble(propName, filter);
    }

    @Test
    public void testQueryForString() {
        final String propName = "name";
        final Document filter = new Document("id", 1);
        when(mockCollExecutor.queryForString(propName, filter)).thenReturn(Nullable.of("John"));

        assertEquals("John", mapper.queryForString(propName, filter).get());
        verify(mockCollExecutor).queryForString(propName, filter);
    }

    @Test
    public void testQueryForDate() {
        final String propName = "createdAt";
        final Document filter = new Document("id", 1);
        final Date date = new Date();
        when(mockCollExecutor.queryForDate(propName, filter)).thenReturn(Nullable.of(date));

        assertEquals(date, mapper.queryForDate(propName, filter).get());
        verify(mockCollExecutor).queryForDate(propName, filter);
    }

    @Test
    public void testQueryForDateWithValueType() {
        final Document filter = new Document("a", 1);
        final Timestamp ts = Timestamp.from(Instant.parse("2026-01-02T03:04:05Z"));
        when(mockCollExecutor.queryForDate("p", filter, Timestamp.class)).thenReturn(Nullable.of(ts));

        assertSame(ts, mapper.queryForDate("p", filter, Timestamp.class).orElse(null));
        verify(mockCollExecutor).queryForDate("p", filter, Timestamp.class);
    }

    @Test
    public void testQueryForSingleValue() {
        final String propName = "value";
        final Document filter = new Document("id", 1);
        when(mockCollExecutor.queryForSingleValue(propName, filter, String.class)).thenReturn(Nullable.of("result"));

        assertEquals("result", mapper.queryForSingleValue(propName, filter, String.class).get());
        verify(mockCollExecutor).queryForSingleValue(propName, filter, String.class);
    }

    @Test
    public void testQueryForSingleNonNull() {
        final String propName = "value";
        final Document filter = new Document("id", 1);
        when(mockCollExecutor.queryForSingleNonNull(propName, filter, String.class)).thenReturn(Optional.of("result"));

        assertEquals("result", mapper.queryForSingleNonNull(propName, filter, String.class).get());
        verify(mockCollExecutor).queryForSingleNonNull(propName, filter, String.class);
    }

    @Test
    public void testQueryForSingleValueReadsEmbeddedDocumentAsBeanProperty() {
        final Document row = new Document("_id", 1).append("inner", innerDocument("own"))
                .append("outer", new Document("inner", innerDocument("dotted")))
                .append("items", Arrays.asList(innerDocument("a"), innerDocument("b")));
        final MongoCollectionMapper<Document> docMapper = new ProxyFake(List.of(row)).mapper(Document.class);

        final Inner[] items = docMapper.queryForSingleValue("items", FILTER, Inner[].class).get();

        assertAll(() -> assertInner("queryForSingleValue", "own", docMapper.queryForSingleValue("inner", FILTER, Inner.class).get()),
                () -> assertInner("queryForSingleNonNull", "own", docMapper.queryForSingleNonNull("inner", FILTER, Inner.class).get()),
                () -> assertInner("dotted path", "dotted", docMapper.queryForSingleValue("outer.inner", FILTER, Inner.class).get()),
                () -> assertEquals(2, items.length), () -> assertInner("bean array element 0", "a", items[0]),
                () -> assertInner("bean array element 1", "b", items[1]), () -> assertNull(docMapper.queryForSingleValue("absent", FILTER, Inner.class).get()));
    }

    // ---- query (Dataset) ----

    @Test
    public void testQuery() {
        final Document filter = new Document("status", "active");
        final Dataset dataset = N.newEmptyDataset(Arrays.asList("id", "name"));
        when(mockCollExecutor.query(filter, TestEntity.class)).thenReturn(dataset);

        assertNotNull(mapper.query(filter));
        verify(mockCollExecutor).query(filter, TestEntity.class);
    }

    @Test
    public void testQueryWithFilterOffsetCount() {
        final Document filter = new Document("a", 1);
        final Dataset ds = N.newEmptyDataset(Arrays.asList("id"));
        when(mockCollExecutor.query(filter, 0, 10, TestEntity.class)).thenReturn(ds);

        assertSame(ds, mapper.query(filter, 0, 10));
        verify(mockCollExecutor).query(filter, 0, 10, TestEntity.class);
    }

    @Test
    public void testQueryWithSelectAndFilter() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final Dataset ds = N.newEmptyDataset(Arrays.asList("id"));
        when(mockCollExecutor.query(select, filter, TestEntity.class)).thenReturn(ds);

        assertSame(ds, mapper.query(select, filter));
        verify(mockCollExecutor).query(select, filter, TestEntity.class);
    }

    @Test
    public void testQueryWithSelectFilterOffsetCount() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final Dataset ds = N.newEmptyDataset(Arrays.asList("id"));
        when(mockCollExecutor.query(select, filter, 0, 10, TestEntity.class)).thenReturn(ds);

        assertSame(ds, mapper.query(select, filter, 0, 10));
        verify(mockCollExecutor).query(select, filter, 0, 10, TestEntity.class);
    }

    @Test
    public void testQueryWithSelectFilterAndSort() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        final Dataset ds = N.newEmptyDataset(Arrays.asList("id"));
        when(mockCollExecutor.query(select, filter, sort, TestEntity.class)).thenReturn(ds);

        assertSame(ds, mapper.query(select, filter, sort));
        verify(mockCollExecutor).query(select, filter, sort, TestEntity.class);
    }

    @Test
    public void testQueryWithSelectFilterSortOffsetCount() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        final Dataset ds = N.newEmptyDataset(Arrays.asList("id"));
        when(mockCollExecutor.query(select, filter, sort, 0, 10, TestEntity.class)).thenReturn(ds);

        assertSame(ds, mapper.query(select, filter, sort, 0, 10));
        verify(mockCollExecutor).query(select, filter, sort, 0, 10, TestEntity.class);
    }

    @Test
    public void testQueryWithProjectionFilterAndSort() {
        final Document proj = new Document("name", 1);
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        final Dataset ds = N.newEmptyDataset(Arrays.asList("id"));
        when(mockCollExecutor.query(proj, filter, sort, TestEntity.class)).thenReturn(ds);

        assertSame(ds, mapper.query(proj, filter, sort));
        verify(mockCollExecutor).query(proj, filter, sort, TestEntity.class);
    }

    @Test
    public void testQueryWithProjectionFilterSortOffsetCount() {
        final Document proj = new Document("name", 1);
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        final Dataset ds = N.newEmptyDataset(Arrays.asList("id"));
        when(mockCollExecutor.query(proj, filter, sort, 0, 10, TestEntity.class)).thenReturn(ds);

        assertSame(ds, mapper.query(proj, filter, sort, 0, 10));
        verify(mockCollExecutor).query(proj, filter, sort, 0, 10, TestEntity.class);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testQueryDottedSelectNameThroughMapperFillsNestedColumn() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> findIterable = mock(FindIterable.class);
        when(collection.find(any(Bson.class))).thenReturn(findIterable);
        when(findIterable.projection(any())).thenReturn(findIterable);
        when(findIterable.sort(any())).thenReturn(findIterable);
        when(findIterable.skip(anyInt())).thenReturn(findIterable);
        when(findIterable.limit(anyInt())).thenReturn(findIterable);
        final List<Document> rows = new ArrayList<>(Arrays.asList(
                new Document("_id", "1").append("name", "n1").append("address", new Document("city", "Paris")), new Document("_id", "2").append("name", "n2")));
        doAnswer(invocation -> {
            final Collection<Object> target = invocation.getArgument(0);
            target.addAll(rows);
            return target;
        }).when(findIterable).into(any());
        MongoIterableStubs.stubRows(findIterable, rows);

        final MongoCollectionMapper<DottedEntity> entityMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection, mock(AsyncExecutor.class)),
                DottedEntity.class);
        final List<String> names = Arrays.asList("name", "address.city");
        final Document filter = new Document();
        final Document sort = new Document("_id", 1);

        for (final Dataset ds : Arrays.asList(entityMapper.query(names, filter), entityMapper.query(names, filter, 1, 5),
                entityMapper.query(names, filter, sort), entityMapper.query(names, filter, sort, 1, 5))) {
            assertEquals(names, ds.columnNames());
            assertEquals(Arrays.asList("n1", "n2"), ds.getColumn("name"));
            assertEquals(Arrays.asList("Paris", null), ds.getColumn("address.city"));
        }

        rows.add(new Document("_id", "3").append("name", "n3").append("address", Arrays.asList(new Document("city", "Rome"))));
        assertThrows(ClassCastException.class, () -> entityMapper.query(names, filter));
        assertThrows(ClassCastException.class, () -> entityMapper.query(names, filter, sort, 1, 5));
    }

    @Test
    public void testQueryWithoutMatchHasNoColumns() {
        final MongoCollectionMapper<Item> empty = new ProxyFake(List.of()).mapper(Item.class);
        final MongoCollectionMapper<Item> one = new ProxyFake(List.of(new Document("_id", "x").append("name", "n"))).mapper(Item.class);

        assertAll(() -> assertEquals(List.of(), empty.query(FILTER).columnNames()), () -> assertEquals(List.of(), empty.query(FILTER, 0, 5).columnNames()),
                () -> assertEquals(List.of(), empty.query(new Document("name", 1), FILTER, null).columnNames()),
                () -> assertEquals(List.of(), empty.query(new Document("name", 1), FILTER, null, 0, 5).columnNames()),
                () -> assertEquals(List.of("id", "name", "qty"), one.query(new Document("name", 1), FILTER, null).columnNames()),
                () -> assertEquals(List.of("name"), empty.query(List.of("name"), FILTER).columnNames()));
    }

    @Test
    public void testQueryUnfetchedColumnsHoldNewBeanValues() {
        final Dataset items = new ProxyFake(List.of(new Document("_id", "x").append("name", "n"))).mapper(Item.class)
                .query(new Document("name", 1), FILTER, null);
        final Dataset initialized = new ProxyFake(List.of(new Document("_id", "x").append("name", "n"))).mapper(InitializedItem.class)
                .query(new Document("name", 1), FILTER, null);

        assertAll(() -> assertEquals(List.of("id", "name", "qty"), items.columnNames()), () -> assertEquals(1, items.size()),
                () -> assertEquals("x", items.getColumn("id").get(0)), () -> assertEquals("n", items.getColumn("name").get(0)),
                () -> assertEquals(Integer.valueOf(0), items.getColumn("qty").get(0)),
                () -> assertEquals(List.of("name", "qty", "status"), initialized.columnNames().stream().sorted().toList()),
                () -> assertEquals("n", initialized.getColumn("name").get(0)), () -> assertEquals("active", initialized.getColumn("status").get(0)),
                () -> assertEquals(Integer.valueOf(7), initialized.getColumn("qty").get(0)));
    }

    // ---- stream, watch ----

    @Test
    public void testStreamAll() {
        final Stream<TestEntity> expectedStream = Stream.empty();
        when(mockCollExecutor.stream(TestEntity.class)).thenReturn(expectedStream);

        assertSame(expectedStream, mapper.stream());
        verify(mockCollExecutor).stream(TestEntity.class);
    }

    @Test
    public void testStream() {
        final Document filter = new Document("status", "active");
        final Stream<TestEntity> stream = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(filter, TestEntity.class)).thenReturn(stream);

        assertNotNull(mapper.stream(filter));
        verify(mockCollExecutor).stream(filter, TestEntity.class);
    }

    @Test
    public void testStreamWithFilterOffsetCount() {
        final Document filter = new Document("a", 1);
        final Stream<TestEntity> s = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(filter, 0, 10, TestEntity.class)).thenReturn(s);

        assertSame(s, mapper.stream(filter, 0, 10));
        verify(mockCollExecutor).stream(filter, 0, 10, TestEntity.class);
    }

    @Test
    public void testStreamWithSelectAndFilter() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final Stream<TestEntity> s = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(select, filter, TestEntity.class)).thenReturn(s);

        assertSame(s, mapper.stream(select, filter));
        verify(mockCollExecutor).stream(select, filter, TestEntity.class);
    }

    @Test
    public void testStreamWithSelectFilterOffsetCount() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final Stream<TestEntity> s = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(select, filter, 0, 10, TestEntity.class)).thenReturn(s);

        assertSame(s, mapper.stream(select, filter, 0, 10));
        verify(mockCollExecutor).stream(select, filter, 0, 10, TestEntity.class);
    }

    @Test
    public void testStreamWithSelectFilterAndSort() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        final Stream<TestEntity> s = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(select, filter, sort, TestEntity.class)).thenReturn(s);

        assertSame(s, mapper.stream(select, filter, sort));
        verify(mockCollExecutor).stream(select, filter, sort, TestEntity.class);
    }

    @Test
    public void testStreamWithSelectFilterSortOffsetCount() {
        final Collection<String> select = Arrays.asList("name");
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        final Stream<TestEntity> s = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(select, filter, sort, 0, 10, TestEntity.class)).thenReturn(s);

        assertSame(s, mapper.stream(select, filter, sort, 0, 10));
        verify(mockCollExecutor).stream(select, filter, sort, 0, 10, TestEntity.class);
    }

    @Test
    public void testStreamWithProjectionFilterAndSort() {
        final Document proj = new Document("name", 1);
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        final Stream<TestEntity> s = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(proj, filter, sort, TestEntity.class)).thenReturn(s);

        assertSame(s, mapper.stream(proj, filter, sort));
        verify(mockCollExecutor).stream(proj, filter, sort, TestEntity.class);
    }

    @Test
    public void testStreamWithProjectionFilterSortOffsetCount() {
        final Document proj = new Document("name", 1);
        final Document filter = new Document("a", 1);
        final Document sort = new Document("a", 1);
        final Stream<TestEntity> s = Stream.of(new TestEntity());
        when(mockCollExecutor.stream(proj, filter, sort, 0, 10, TestEntity.class)).thenReturn(s);

        assertSame(s, mapper.stream(proj, filter, sort, 0, 10));
        verify(mockCollExecutor).stream(proj, filter, sort, 0, 10, TestEntity.class);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testWatch() {
        final ChangeStreamIterable<TestEntity> expectedWatch = mock(ChangeStreamIterable.class);
        final List<Bson> pipeline = List.of(new Document("$match", new Document()));
        when(mockCollExecutor.watch(TestEntity.class)).thenReturn(expectedWatch);
        when(mockCollExecutor.watch(pipeline, TestEntity.class)).thenReturn(expectedWatch);

        assertSame(expectedWatch, mapper.watch());
        assertSame(expectedWatch, mapper.watch(pipeline));
        verify(mockCollExecutor).watch(TestEntity.class);
        verify(mockCollExecutor).watch(pipeline, TestEntity.class);
    }

    // ---- insertOne, insertMany, updateOne, updateMany, replaceOne, deleteOne, deleteMany ----

    @Test
    public void testInsertOne() {
        final TestEntity entity = new TestEntity();
        final InsertOneResult insertResult = mock(InsertOneResult.class);
        when(mockCollExecutor.insertOne(entity)).thenReturn(insertResult);

        assertSame(insertResult, mapper.insertOne(entity));
        verify(mockCollExecutor).insertOne(entity);
    }

    @Test
    public void testInsertOneWithOptions() {
        final TestEntity entity = new TestEntity();
        final InsertOneOptions options = new InsertOneOptions();
        final InsertOneResult insertResult = mock(InsertOneResult.class);
        when(mockCollExecutor.insertOne(entity, options)).thenReturn(insertResult);

        assertSame(insertResult, mapper.insertOne(entity, options));
        verify(mockCollExecutor).insertOne(entity, options);
    }

    @Test
    public void testInsertMany() {
        final Collection<TestEntity> entities = Arrays.asList(new TestEntity(), new TestEntity());
        final InsertManyResult insertResult = mock(InsertManyResult.class);
        when(mockCollExecutor.insertMany(entities)).thenReturn(insertResult);

        assertSame(insertResult, mapper.insertMany(entities));
        verify(mockCollExecutor).insertMany(entities);
    }

    @Test
    public void testInsertManyWithOptions() {
        final Collection<TestEntity> entities = Arrays.asList(new TestEntity(), new TestEntity());
        final InsertManyOptions options = new InsertManyOptions();
        final InsertManyResult insertResult = mock(InsertManyResult.class);
        when(mockCollExecutor.insertMany(entities, options)).thenReturn(insertResult);

        assertSame(insertResult, mapper.insertMany(entities, options));
        verify(mockCollExecutor).insertMany(entities, options);
    }

    @Test
    public void testUpdateOneWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        final TestEntity update = new TestEntity();
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollExecutor.updateOne(objectId, update)).thenReturn(updateResult);

        assertNotNull(mapper.updateOne(objectId, update));
        verify(mockCollExecutor).updateOne(objectId, update);
    }

    @Test
    public void testUpdateOneWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final TestEntity update = new TestEntity();
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollExecutor.updateOne(objectId, update)).thenReturn(updateResult);

        assertNotNull(mapper.updateOne(objectId, update));
        verify(mockCollExecutor).updateOne(objectId, update);
    }

    @Test
    public void testUpdateOneWithFilter() {
        final Document filter = new Document("id", 1);
        final TestEntity update = new TestEntity();
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollExecutor.updateOne(filter, update)).thenReturn(updateResult);

        assertNotNull(mapper.updateOne(filter, update));
        verify(mockCollExecutor).updateOne(filter, update);
    }

    @Test
    public void testUpdateOneWithFilterAndOptions() {
        final Document filter = new Document("id", 1);
        final TestEntity update = new TestEntity();
        final UpdateOptions options = new UpdateOptions();
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollExecutor.updateOne(filter, update, options)).thenReturn(updateResult);

        assertNotNull(mapper.updateOne(filter, update, options));
        verify(mockCollExecutor).updateOne(filter, update, options);
    }

    @Test
    public void testUpdateOneWithFilterAndCollection() {
        final Document filter = new Document("id", 1);
        final Collection<TestEntity> objList = Arrays.asList(new TestEntity());
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollExecutor.updateOne(filter, objList)).thenReturn(updateResult);

        assertNotNull(mapper.updateOne(filter, objList));
        verify(mockCollExecutor).updateOne(filter, objList);
    }

    @Test
    public void testUpdateOneWithCollectionAndOptions() {
        final Document filter = new Document("a", 1);
        final Collection<TestEntity> objList = Arrays.asList(new TestEntity());
        final UpdateOptions options = new UpdateOptions();
        final UpdateResult ur = mock(UpdateResult.class);
        when(mockCollExecutor.updateOne(filter, objList, options)).thenReturn(ur);

        assertSame(ur, mapper.updateOne(filter, objList, options));
        verify(mockCollExecutor).updateOne(filter, objList, options);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testDocumentMapperOperatorDocumentUpdateIsSentVerbatim() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final MongoCollectionMapper<Document> documentMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection, mock(AsyncExecutor.class)),
                Document.class);
        final Document operatorUpdate = new Document("$set", new Document("age", null));
        final ArgumentCaptor<Bson> update = ArgumentCaptor.forClass(Bson.class);

        documentMapper.updateOne("507f1f77bcf86cd799439011", operatorUpdate);
        documentMapper.updateOne("507f1f77bcf86cd799439011", new Document("_id", new ObjectId()).append("age", 3));
        verify(collection, times(2)).updateOne(any(Bson.class), update.capture());

        assertAll(() -> assertSame(operatorUpdate, update.getAllValues().get(0)),
                () -> assertEquals(new Document("$set", new Document("age", null)), update.getAllValues().get(0)),
                () -> assertEquals(new Document("$set", new Document("age", 3)), update.getAllValues().get(1)));
    }

    @Test
    public void testUpdateMany() {
        final Document filter = new Document("status", "active");
        final TestEntity update = new TestEntity();
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollExecutor.updateMany(filter, update)).thenReturn(updateResult);

        assertNotNull(mapper.updateMany(filter, update));
        verify(mockCollExecutor).updateMany(filter, update);
    }

    @Test
    public void testUpdateManyWithOptions() {
        final Document filter = new Document("status", "active");
        final TestEntity update = new TestEntity();
        final UpdateOptions options = new UpdateOptions();
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollExecutor.updateMany(filter, update, options)).thenReturn(updateResult);

        assertNotNull(mapper.updateMany(filter, update, options));
        verify(mockCollExecutor).updateMany(filter, update, options);
    }

    @Test
    public void testUpdateManyWithCollection() {
        final Document filter = new Document("a", 1);
        final Collection<TestEntity> objList = Arrays.asList(new TestEntity());
        final UpdateResult ur = mock(UpdateResult.class);
        when(mockCollExecutor.updateMany(filter, objList)).thenReturn(ur);

        assertSame(ur, mapper.updateMany(filter, objList));
        verify(mockCollExecutor).updateMany(filter, objList);
    }

    @Test
    public void testUpdateManyWithCollectionAndOptions() {
        final Document filter = new Document("a", 1);
        final Collection<TestEntity> objList = Arrays.asList(new TestEntity());
        final UpdateOptions options = new UpdateOptions();
        final UpdateResult ur = mock(UpdateResult.class);
        when(mockCollExecutor.updateMany(filter, objList, options)).thenReturn(ur);

        assertSame(ur, mapper.updateMany(filter, objList, options));
        verify(mockCollExecutor).updateMany(filter, objList, options);
    }

    @Test
    public void testReplaceOneWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        final TestEntity replacement = new TestEntity();
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollExecutor.replaceOne(objectId, replacement)).thenReturn(updateResult);

        assertNotNull(mapper.replaceOne(objectId, replacement));
        verify(mockCollExecutor).replaceOne(objectId, replacement);
    }

    @Test
    public void testReplaceOneWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final TestEntity replacement = new TestEntity();
        final UpdateResult ur = mock(UpdateResult.class);
        when(mockCollExecutor.replaceOne(objectId, replacement)).thenReturn(ur);

        assertSame(ur, mapper.replaceOne(objectId, replacement));
        verify(mockCollExecutor).replaceOne(objectId, replacement);
    }

    @Test
    public void testReplaceOneWithFilter() {
        final Document filter = new Document("id", 1);
        final TestEntity replacement = new TestEntity();
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollExecutor.replaceOne(filter, replacement)).thenReturn(updateResult);

        assertNotNull(mapper.replaceOne(filter, replacement));
        verify(mockCollExecutor).replaceOne(filter, replacement);
    }

    @Test
    public void testReplaceOneWithOptions() {
        final Document filter = new Document("id", 1);
        final TestEntity replacement = new TestEntity();
        final ReplaceOptions options = new ReplaceOptions();
        final UpdateResult updateResult = mock(UpdateResult.class);
        when(mockCollExecutor.replaceOne(filter, replacement, options)).thenReturn(updateResult);

        assertNotNull(mapper.replaceOne(filter, replacement, options));
        verify(mockCollExecutor).replaceOne(filter, replacement, options);
    }

    @Test
    public void testDeleteOneWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        final DeleteResult deleteResult = mock(DeleteResult.class);
        when(mockCollExecutor.deleteOne(objectId)).thenReturn(deleteResult);

        assertNotNull(mapper.deleteOne(objectId));
        verify(mockCollExecutor).deleteOne(objectId);
    }

    @Test
    public void testDeleteOneWithObjectId() {
        final ObjectId objectId = new ObjectId();
        final DeleteResult deleteResult = mock(DeleteResult.class);
        when(mockCollExecutor.deleteOne(objectId)).thenReturn(deleteResult);

        assertNotNull(mapper.deleteOne(objectId));
        verify(mockCollExecutor).deleteOne(objectId);
    }

    @Test
    public void testDeleteOneWithFilter() {
        final Document filter = new Document("id", 1);
        final DeleteResult deleteResult = mock(DeleteResult.class);
        when(mockCollExecutor.deleteOne(filter)).thenReturn(deleteResult);

        assertNotNull(mapper.deleteOne(filter));
        verify(mockCollExecutor).deleteOne(filter);
    }

    @Test
    public void testDeleteOneWithFilterAndOptions() {
        final Document filter = new Document("a", 1);
        final DeleteOptions opts = new DeleteOptions();
        final DeleteResult dr = mock(DeleteResult.class);
        when(mockCollExecutor.deleteOne(filter, opts)).thenReturn(dr);

        assertSame(dr, mapper.deleteOne(filter, opts));
        verify(mockCollExecutor).deleteOne(filter, opts);
    }

    @Test
    public void testDeleteMany() {
        final Document filter = new Document("status", "inactive");
        final DeleteResult deleteResult = mock(DeleteResult.class);
        when(mockCollExecutor.deleteMany(filter)).thenReturn(deleteResult);

        assertNotNull(mapper.deleteMany(filter));
        verify(mockCollExecutor).deleteMany(filter);
    }

    @Test
    public void testDeleteManyWithFilterAndOptions() {
        final Document filter = new Document("a", 1);
        final DeleteOptions opts = new DeleteOptions();
        final DeleteResult dr = mock(DeleteResult.class);
        when(mockCollExecutor.deleteMany(filter, opts)).thenReturn(dr);

        assertSame(dr, mapper.deleteMany(filter, opts));
        verify(mockCollExecutor).deleteMany(filter, opts);
    }

    // ---- bulkInsert, bulkWrite, findOneAndUpdate, findOneAndReplace, findOneAndDelete ----

    @Test
    public void testBulkInsert() {
        final Collection<TestEntity> entities = Arrays.asList(new TestEntity(), new TestEntity());
        final BulkWriteResult bulkWriteResult = mock(BulkWriteResult.class);
        when(mockCollExecutor.bulkInsert(entities)).thenReturn(bulkWriteResult);

        assertSame(bulkWriteResult, mapper.bulkInsert(entities));
        verify(mockCollExecutor).bulkInsert(entities);
    }

    @Test
    public void testBulkInsertWithOptions() {
        final Collection<TestEntity> entities = Arrays.asList(new TestEntity(), new TestEntity());
        final BulkWriteOptions options = new BulkWriteOptions();
        final BulkWriteResult bulkWriteResult = mock(BulkWriteResult.class);
        when(mockCollExecutor.bulkInsert(entities, options)).thenReturn(bulkWriteResult);

        assertSame(bulkWriteResult, mapper.bulkInsert(entities, options));
        verify(mockCollExecutor).bulkInsert(entities, options);
    }

    @Test
    public void testBulkWrite() {
        final List<WriteModel<Document>> requests = Arrays.asList();
        final BulkWriteResult bulkWriteResult = mock(BulkWriteResult.class);
        when(mockCollExecutor.bulkWrite(requests)).thenReturn(bulkWriteResult);

        assertNotNull(mapper.bulkWrite(requests));
        verify(mockCollExecutor).bulkWrite(requests);
    }

    @Test
    public void testBulkWriteWithOptions() {
        final List<WriteModel<? extends Document>> requests = Collections.emptyList();
        final BulkWriteOptions opts = new BulkWriteOptions();
        final BulkWriteResult br = mock(BulkWriteResult.class);
        when(mockCollExecutor.bulkWrite(requests, opts)).thenReturn(br);

        assertSame(br, mapper.bulkWrite(requests, opts));
        verify(mockCollExecutor).bulkWrite(requests, opts);
    }

    @Test
    public void testFindOneAndUpdate() {
        final Document filter = new Document("id", 1);
        final TestEntity update = new TestEntity();
        final TestEntity updatedEntity = new TestEntity();
        when(mockCollExecutor.findOneAndUpdate(filter, update, TestEntity.class)).thenReturn(updatedEntity);

        assertNotNull(mapper.findOneAndUpdate(filter, update));
        verify(mockCollExecutor).findOneAndUpdate(filter, update, TestEntity.class);
    }

    @Test
    public void testFindOneAndUpdateWithOptions() {
        final Document filter = new Document("id", 1);
        final TestEntity update = new TestEntity();
        final FindOneAndUpdateOptions options = new FindOneAndUpdateOptions();
        final TestEntity updatedEntity = new TestEntity();
        when(mockCollExecutor.findOneAndUpdate(filter, update, options, TestEntity.class)).thenReturn(updatedEntity);

        assertNotNull(mapper.findOneAndUpdate(filter, update, options));
        verify(mockCollExecutor).findOneAndUpdate(filter, update, options, TestEntity.class);
    }

    @Test
    public void testFindOneAndUpdateWithCollection() {
        final Document filter = new Document("a", 1);
        final Collection<TestEntity> objList = Arrays.asList(new TestEntity());
        final TestEntity entity = new TestEntity();
        when(mockCollExecutor.findOneAndUpdate(filter, objList, TestEntity.class)).thenReturn(entity);

        assertSame(entity, mapper.findOneAndUpdate(filter, objList));
        verify(mockCollExecutor).findOneAndUpdate(filter, objList, TestEntity.class);
    }

    @Test
    public void testFindOneAndUpdateWithCollectionAndOptions() {
        final Document filter = new Document("a", 1);
        final Collection<TestEntity> objList = Arrays.asList(new TestEntity());
        final FindOneAndUpdateOptions opts = new FindOneAndUpdateOptions();
        final TestEntity entity = new TestEntity();
        when(mockCollExecutor.findOneAndUpdate(filter, objList, opts, TestEntity.class)).thenReturn(entity);

        assertSame(entity, mapper.findOneAndUpdate(filter, objList, opts));
        verify(mockCollExecutor).findOneAndUpdate(filter, objList, opts, TestEntity.class);
    }

    @Test
    public void testFindOneAndReplace() {
        final Document filter = new Document("id", 1);
        final TestEntity replacement = new TestEntity();
        final TestEntity replacedEntity = new TestEntity();
        when(mockCollExecutor.findOneAndReplace(filter, replacement, TestEntity.class)).thenReturn(replacedEntity);

        assertNotNull(mapper.findOneAndReplace(filter, replacement));
        verify(mockCollExecutor).findOneAndReplace(filter, replacement, TestEntity.class);
    }

    @Test
    public void testFindOneAndReplaceWithOptions() {
        final Document filter = new Document("a", 1);
        final TestEntity replacement = new TestEntity();
        final FindOneAndReplaceOptions opts = new FindOneAndReplaceOptions();
        final TestEntity entity = new TestEntity();
        when(mockCollExecutor.findOneAndReplace(filter, replacement, opts, TestEntity.class)).thenReturn(entity);

        assertSame(entity, mapper.findOneAndReplace(filter, replacement, opts));
        verify(mockCollExecutor).findOneAndReplace(filter, replacement, opts, TestEntity.class);
    }

    @Test
    public void testFindOneAndDelete() {
        final Document filter = new Document("id", 1);
        final TestEntity deletedEntity = new TestEntity();
        when(mockCollExecutor.findOneAndDelete(filter, TestEntity.class)).thenReturn(deletedEntity);

        assertNotNull(mapper.findOneAndDelete(filter));
        verify(mockCollExecutor).findOneAndDelete(filter, TestEntity.class);
    }

    @Test
    public void testFindOneAndDeleteWithOptions() {
        final Document filter = new Document("a", 1);
        final FindOneAndDeleteOptions opts = new FindOneAndDeleteOptions();
        final TestEntity entity = new TestEntity();
        when(mockCollExecutor.findOneAndDelete(filter, opts, TestEntity.class)).thenReturn(entity);

        assertSame(entity, mapper.findOneAndDelete(filter, opts));
        verify(mockCollExecutor).findOneAndDelete(filter, opts, TestEntity.class);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testFindOneAndWriteConvertsOnlyAfterTheDriverWrite() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final Document unconvertible = new Document("flag", "yes");
        when(collection.findOneAndUpdate(any(Bson.class), any(Bson.class))).thenReturn(unconvertible);
        when(collection.findOneAndReplace(any(Bson.class), any(Document.class))).thenReturn(unconvertible);
        when(collection.findOneAndDelete(any(Bson.class))).thenReturn(unconvertible);
        final MongoCollectionMapper<FlagEntity> flagMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection, mock(AsyncExecutor.class)),
                FlagEntity.class);
        final FlagEntity payload = new FlagEntity();
        payload.setName("x");
        final Document filter = new Document("name", "a");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> flagMapper.findOneAndUpdate(filter, payload)),
                () -> assertThrows(IllegalArgumentException.class, () -> flagMapper.findOneAndReplace(filter, payload)),
                () -> assertThrows(IllegalArgumentException.class, () -> flagMapper.findOneAndDelete(filter)),
                () -> verify(collection).findOneAndUpdate(eq(filter), any(Bson.class)),
                () -> verify(collection).findOneAndReplace(eq(filter), any(Document.class)), () -> verify(collection).findOneAndDelete(filter));
    }

    // ---- distinct ----

    @Test
    public void testDistinct() {
        final String fieldName = "category";
        final Stream<TestEntity> stream = Stream.of(new TestEntity());
        final List<Bson> expectedPipeline = Arrays.asList(new Document("$group", new Document("_id", "$" + fieldName)),
                new Document("$project", new Document("_id", 0).append(fieldName, "$_id")));
        when(mockCollExecutor.aggregate(expectedPipeline, TestEntity.class)).thenReturn(stream);

        assertNotNull(mapper.distinct(fieldName));
        verify(mockCollExecutor).aggregate(expectedPipeline, TestEntity.class);
    }

    @SuppressWarnings("rawtypes")
    @Test
    public void testDistinctWithFilter() {
        final String fieldName = "category";
        final Document filter = new Document("status", "active");
        final Stream<TestEntity> stream = Stream.of(new TestEntity());
        when(mockCollExecutor.aggregate(anyList(), eq(TestEntity.class))).thenReturn(stream);

        assertNotNull(mapper.distinct(fieldName, filter));

        final ArgumentCaptor<List> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        verify(mockCollExecutor).aggregate(pipelineCaptor.capture(), eq(TestEntity.class));

        final List<?> pipeline = pipelineCaptor.getValue();
        assertEquals(3, pipeline.size());
        assertEquals(new Document("$group", new Document("_id", "$" + fieldName)), pipeline.get(1));
        assertEquals(new Document("$project", new Document("_id", 0).append(fieldName, "$_id")), pipeline.get(2));
    }

    @Test
    public void testDistinctValidatesArgumentsEagerly() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct((String) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct("")),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct("a..b")),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct("$a")),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct("category", null)),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct(null, new Document("status", "active"))),
                () -> assertThrows(IllegalArgumentException.class, () -> mapper.distinct("", new Document("status", "active"))));
        verify(mockCollExecutor, never()).aggregate(anyList(), any());
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    @Test
    public void testDistinctDottedFieldIntoScalarRowTypeSendsGroupOnlyPipelineAndReturnsValues() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final AggregateIterable<Document> iterable = mock(AggregateIterable.class);
        when(collection.aggregate(anyList(), eq(Document.class))).thenReturn(iterable);
        when(iterable.iterator()).thenAnswer(invocation -> {
            final Iterator<Document> it = Arrays.asList(new Document("_id", "Paris"), new Document("_id", "Rome")).iterator();
            final MongoCursor<Document> cursor = mock(MongoCursor.class);
            when(cursor.hasNext()).thenAnswer(i -> it.hasNext());
            when(cursor.next()).thenAnswer(i -> it.next());
            return cursor;
        });

        final MongoCollectionExecutor collExecutor = new MongoCollectionExecutor(collection, mock(AsyncExecutor.class));
        final MongoCollectionMapper<String> stringMapper = new MongoCollectionMapper<>(collExecutor, String.class);
        final Document filter = new Document("active", true);

        assertEquals(Arrays.asList("Paris", "Rome"), stringMapper.distinct("address.city").toList());
        assertEquals(Arrays.asList("Paris", "Rome"), stringMapper.distinct("address.city", filter).toList());

        final ArgumentCaptor<List> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        verify(collection, times(2)).aggregate(pipelineCaptor.capture(), eq(Document.class));
        assertEquals(Arrays.asList(new Document("$group", new Document("_id", "$address.city"))), pipelineCaptor.getAllValues().get(0));
        final List<?> filtered = pipelineCaptor.getAllValues().get(1);
        assertEquals(2, filtered.size());
        assertEquals(new Document("$group", new Document("_id", "$address.city")), filtered.get(1));

        final MongoCollectionMapper<TestEntity> beanMapper = new MongoCollectionMapper<>(collExecutor, TestEntity.class);
        beanMapper.distinct("name").toList();

        verify(collection, times(3)).aggregate(pipelineCaptor.capture(), eq(Document.class));
        final List<?> beanPipeline = pipelineCaptor.getAllValues().get(pipelineCaptor.getAllValues().size() - 1);
        assertEquals(2, beanPipeline.size());
        assertEquals(new Document("$project", new Document("_id", 0).append("name", "$_id")), beanPipeline.get(1));
    }

    @Test
    public void testDistinctPipelinePerRowType() {
        final ProxyFake fake = new ProxyFake(List.of());
        final Document nonNullKey = NullGroupKeyStages.nonNullKeyMatch("_id");

        for (final Class<?> type : new Class<?>[] { String.class, Binary.class, Integer.class }) {
            fake.mapper(type).distinct("a.b").close();
            assertEquals(List.of(GROUP_A_B), fake.pipeline.get(), type.getName());
        }

        for (final Class<?> type : new Class<?>[] { int.class, Optional.class }) {
            fake.mapper(type).distinct("a.b").close();
            assertEquals(List.of(GROUP_A_B, nonNullKey), fake.pipeline.get(), type.getName());
        }

        for (final Class<?> type : new Class<?>[] { Item.class, Document.class, Object[].class, Map.class, Object.class }) {
            fake.mapper(type).distinct("a.b").close();
            assertEquals(List.of(GROUP_A_B, PROJECT_A_B), fake.pipeline.get(), type.getName());
        }

        fake.mapper(String.class).distinct("a.b", FILTER).close();
        assertEquals(List.of(Aggregates.match(FILTER).toBsonDocument(), GROUP_A_B.toBsonDocument()),
                fake.pipeline.get().stream().map(Bson::toBsonDocument).toList());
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
                            new MongoCollectionExecutor(serverLikeDistinctCollection(c[1], pipelines), mock(AsyncExecutor.class)), (Class<?>) c[0]);

                    checks.add(() -> {
                        final List<?> values = filtered ? distinctMapper.distinct(field, new Document("ok", true)).toList()
                                : distinctMapper.distinct(field).toList();

                        assertEquals(Arrays.asList(c[1]), values, label);
                        assertEquals(new Document("$group", new Document("_id", "$" + field)), N.lastOrNullIfEmpty(pipelines.get(0)), label);
                    });
                }
            }
        }

        assertAll(checks);
    }

    @Test
    public void testDistinctPipelineShapeOfNonBsonValueRowTypesIsUnchanged() {
        final Object[][] cases = { { String.class, "none" }, { Integer.class, "none" }, { int.class, "match" }, { DottedEntity.class, "project" },
                { Map.class, "project" }, { Document.class, "project" }, { Bson.class, "project" }, { Object.class, "project" },
                { BsonDocument.class, "project" }, { BsonArray.class, "project" } };
        final List<Executable> checks = new ArrayList<>();

        for (final Object[] c : cases) {
            for (final String field : Arrays.asList("name", "address.city", "_id.part")) {
                final List<List<?>> pipelines = new ArrayList<>();
                final MongoCollectionMapper<?> distinctMapper = new MongoCollectionMapper<>(
                        new MongoCollectionExecutor(serverLikeDistinctCollection(null, pipelines), mock(AsyncExecutor.class)), (Class<?>) c[0]);

                checks.add(() -> {
                    distinctMapper.distinct(field).toList();
                    distinctMapper.distinct(field, new Document("ok", true)).toList();

                    for (final List<?> pipeline : pipelines) {
                        final Object last = N.lastOrNullIfEmpty(pipeline);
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
        final MongoCollectionExecutor executor = aggregateExecutor(pipelines, rows);

        final List<BsonDocument> bson = new MongoCollectionMapper<>(executor, BsonDocument.class).distinct("a.b").toList();
        final List<RawBsonDocument> raw = new MongoCollectionMapper<>(executor, RawBsonDocument.class).distinct("a.b", new Document("k", 1)).toList();

        final BsonDocument x = new BsonDocument("a", new BsonDocument("b", new BsonString("x")));
        final BsonDocument nullB = new BsonDocument("a", new BsonDocument("b", BsonNull.VALUE));
        assertEquals(List.of(x, nullB), bson);
        assertEquals(2, raw.size());
        assertInstanceOf(RawBsonDocument.class, raw.get(0));
        assertEquals(x, raw.get(0));
        assertEquals(nullB, raw.get(1));

        assertEquals(List.of(GROUP_A_B, PROJECT_A_B), pipelines.get(0));
        assertEquals(3, pipelines.get(1).size());
        assertEquals(GROUP_A_B, pipelines.get(1).get(1));
        assertEquals(PROJECT_A_B, pipelines.get(1).get(2));
    }

    @SuppressWarnings("rawtypes")
    @Test
    public void testDistinctIntoContainerRowTypeHoldsTopLevelValue() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        final List<Document> rows = List.of(new Document("a", new Document("b", "x")));
        final MongoCollectionExecutor executor = aggregateExecutor(pipelines, rows);

        final List<Object[]> arrays = new MongoCollectionMapper<>(executor, Object[].class).distinct("a.b").toList();
        final List<List> lists = new MongoCollectionMapper<>(executor, List.class).distinct("a.b").toList();

        assertEquals(1, arrays.size());
        assertArrayEquals(new Object[] { new Document("b", "x") }, arrays.get(0));
        assertEquals(List.of(List.of(new Document("b", "x"))), lists);
        assertEquals(PROJECT_A_B, pipelines.get(0).get(1));
        assertEquals(PROJECT_A_B, pipelines.get(1).get(1));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testDistinctSkipsNullGroupsOnlyForPrimitivesAndPreservesRealDefaults() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final MongoCollectionExecutor executor = new MongoCollectionExecutor(collection, mock(AsyncExecutor.class));
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        final List<List<Document>> rowsByCall = List.of(Arrays.asList(new Document("_id", null), new Document("_id", 0)),
                Arrays.asList(new Document("_id", null), new Document("_id", 0)), Arrays.asList(new Document("_id", null), new Document("_id", false)),
                Arrays.asList(new Document("_id", null), new Document("_id", 0)), Arrays.asList(new Document("_id", null), new Document("_id", "real")));

        when(collection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<? extends Bson> pipeline = invocation.getArgument(0);
            final int call = pipelines.size();
            pipelines.add(pipeline);
            final Iterator<Document> iterator = NullGroupKeyStages.runAfterGroup(pipeline, rowsByCall.get(call)).iterator();
            final AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
            final MongoCursor<Document> cursor = mock(MongoCursor.class);
            when(aggregateIterable.iterator()).thenReturn(cursor);
            when(cursor.hasNext()).thenAnswer(ignored -> iterator.hasNext());
            when(cursor.next()).thenAnswer(ignored -> iterator.next());
            return aggregateIterable;
        });

        final MongoCollectionMapper<Integer> intMapper = new MongoCollectionMapper<>(executor, int.class);
        final MongoCollectionMapper<Boolean> booleanMapper = new MongoCollectionMapper<>(executor, boolean.class);
        final MongoCollectionMapper<Integer> wrapperMapper = new MongoCollectionMapper<>(executor, Integer.class);
        final MongoCollectionMapper<String> referenceMapper = new MongoCollectionMapper<>(executor, String.class);
        final Bson filter = new Document("enabled", true);

        assertEquals(List.of(0), intMapper.distinct("age").toList());
        assertEquals(List.of(0), intMapper.distinct("age", filter).toList());
        assertEquals(List.of(false), booleanMapper.distinct("active").toList());
        assertEquals(Arrays.asList((Integer) null, 0), wrapperMapper.distinct("age").toList());
        assertEquals(Arrays.asList((String) null, "real"), referenceMapper.distinct("name").toList());

        final Document ageGroup = new Document("$group", new Document("_id", "$age"));
        final Document activeGroup = new Document("$group", new Document("_id", "$active"));
        final Document nameGroup = new Document("$group", new Document("_id", "$name"));
        final Document nonNullMatch = NullGroupKeyStages.nonNullKeyMatch("_id");

        assertEquals(5, pipelines.size());
        assertEquals(List.of(ageGroup, nonNullMatch), pipelines.get(0));
        assertEquals(3, pipelines.get(1).size());
        assertEquals(ageGroup, pipelines.get(1).get(1));
        assertEquals(nonNullMatch, pipelines.get(1).get(2));
        assertEquals(List.of(activeGroup, nonNullMatch), pipelines.get(2));
        assertEquals(List.of(ageGroup), pipelines.get(3));
        assertEquals(List.of(nameGroup), pipelines.get(4));
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Test
    public void testDistinctEmbeddedIdPathRetainsProjectedValue() {
        final ProxyFake fake = new ProxyFake(List.of(new Document("_id", new Document("part", "x"))));
        final MongoCollectionMapper<Map> mapMapper = fake.mapper(Map.class);

        assertEquals(List.of(new Document("_id", new Document("part", "x"))), mapMapper.distinct("_id.part").toList());
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("part", "$_id")))),
                ((Document) fake.pipeline.get().get(1)).get("$project"));

        mapMapper.distinct("_id.part", new Document("active", true)).close();
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("part", "$_id")))),
                ((Document) fake.pipeline.get().get(2)).get("$project"));
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Test
    public void testDistinctKeepsArrayValuesHoldingNullForHolderRowType() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        final List<Document> keyRows = Arrays.asList(new Document("_id", Arrays.asList(1, null)), new Document("_id", Arrays.asList((Object) null)),
                new Document("_id", null), new Document("_id", List.of(2)));
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<? extends Bson> pipeline = invocation.getArgument(0);
            pipelines.add(pipeline);
            final AggregateIterable<Document> iterable = mock(AggregateIterable.class);
            MongoIterableStubs.stubRows(iterable, NullGroupKeyStages.runAfterGroup(pipeline, keyRows));
            return iterable;
        });

        final MongoCollectionMapper<java.util.Optional> optionalMapper = new MongoCollectionMapper<>(
                new MongoCollectionExecutor(collection, mock(AsyncExecutor.class)), java.util.Optional.class);
        final Document filter = new Document("enabled", true);

        final List<java.util.Optional> unfiltered = optionalMapper.distinct("tags").toList();
        final List<java.util.Optional> filtered = optionalMapper.distinct("tags", filter).toList();
        assertEquals(3, unfiltered.size());
        assertTrue(unfiltered.stream().allMatch(java.util.Optional::isPresent));
        assertEquals(3, filtered.size());
        assertTrue(filtered.stream().allMatch(java.util.Optional::isPresent));

        final Document group = new Document("$group", new Document("_id", "$tags"));
        assertEquals(List.of(group, NullGroupKeyStages.nonNullKeyMatch("_id")), pipelines.get(0));
        assertEquals(3, pipelines.get(1).size());
        assertEquals(List.of(group, NullGroupKeyStages.nonNullKeyMatch("_id")), pipelines.get(1).subList(1, 3));
    }

    // ---- aggregate, groupBy, groupByAndCount, mapReduce ----

    @Test
    public void testAggregate() {
        final List<Document> pipeline = Arrays.asList(new Document("$match", new Document("status", "active")));
        final Stream<TestEntity> stream = Stream.of(new TestEntity());
        when(mockCollExecutor.aggregate(pipeline, TestEntity.class)).thenReturn(stream);

        assertNotNull(mapper.aggregate(pipeline));
        verify(mockCollExecutor).aggregate(pipeline, TestEntity.class);
    }

    @Test
    public void testAggregateRejectsNullStageFromThisCall() {
        try (MongoClient client = MongoClients.create("mongodb://localhost:1/?serverSelectionTimeoutMS=1")) {
            final MongoCollectionMapper<Document> documentMapper = new MongoCollectionMapper<>(
                    new MongoCollectionExecutor(client.getDatabase("test").getCollection("c"), mock(AsyncExecutor.class)), Document.class);
            final Bson match = new Document("$match", new Document());

            assertAll(() -> assertThrows(IllegalArgumentException.class, () -> documentMapper.aggregate(Arrays.asList(match, null))),
                    () -> assertThrows(IllegalArgumentException.class, () -> documentMapper.aggregate(Arrays.asList(null, match))));
        }
    }

    @Test
    public void testDocumentMapperReturnsDocumentsAsIs() {
        final Document row = new Document("a", new Document("b", 1));
        final ProxyFake fake = new ProxyFake(List.of(row));

        try (Stream<Document> s = fake.mapper(Document.class).distinct("a.b")) {
            assertSame(row, s.first().get());
        }

        try (Stream<Object> s = fake.mapper(Object.class).aggregate(List.of())) {
            assertSame(row, s.first().get());
        }

        assertTrue(fake.calls.stream().allMatch("aggregate"::equals));
    }

    @Test
    public void testGroupBy() {
        final String fieldName = "category";
        final Stream<TestEntity> stream = Stream.of(new TestEntity());
        when(mockCollExecutor.groupBy(fieldName, TestEntity.class)).thenReturn(stream);

        assertNotNull(mapper.groupBy(fieldName));
        verify(mockCollExecutor).groupBy(fieldName, TestEntity.class);
    }

    @Test
    public void testGroupByWithMultipleFields() {
        final Collection<String> fieldNames = Arrays.asList("category", "status");
        final Stream<TestEntity> stream = Stream.of(new TestEntity());
        when(mockCollExecutor.groupBy(fieldNames, TestEntity.class)).thenReturn(stream);

        assertNotNull(mapper.groupBy(fieldNames));
        verify(mockCollExecutor).groupBy(fieldNames, TestEntity.class);
    }

    @Test
    public void testGroupByAndCount() {
        final String fieldName = "category";
        final Stream<TestEntity> stream = Stream.of(new TestEntity());
        when(mockCollExecutor.groupByAndCount(fieldName, TestEntity.class)).thenReturn(stream);

        assertNotNull(mapper.groupByAndCount(fieldName));
        verify(mockCollExecutor).groupByAndCount(fieldName, TestEntity.class);
    }

    @Test
    public void testGroupByAndCountWithMultipleFields() {
        final Collection<String> fieldNames = Arrays.asList("category", "status");
        final Stream<TestEntity> stream = Stream.of(new TestEntity());
        when(mockCollExecutor.groupByAndCount(fieldNames, TestEntity.class)).thenReturn(stream);

        assertNotNull(mapper.groupByAndCount(fieldNames));
        verify(mockCollExecutor).groupByAndCount(fieldNames, TestEntity.class);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testGroupByAndCountCountFieldMessageAndDocumentMapper() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
        when(aggregateIterable.iterator()).thenReturn(mock(MongoCursor.class));
        when(collection.aggregate(anyList(), eq(Document.class))).thenReturn(aggregateIterable);
        final MongoCollectionExecutor collExecutor = new MongoCollectionExecutor(collection, mock(AsyncExecutor.class));

        final MongoCollectionMapper<DottedEntity> entityMapper = new MongoCollectionMapper<>(collExecutor, DottedEntity.class);
        assertEquals("Group field name 'count' conflicts with the count column of groupByAndCount; use Document as the row type",
                assertThrows(IllegalArgumentException.class, () -> entityMapper.groupByAndCount("count")).getMessage());
        assertEquals("Group field name 'count' conflicts with the count column of groupByAndCount; use Document as the row type",
                assertThrows(IllegalArgumentException.class, () -> entityMapper.groupByAndCount(Arrays.asList("name", "count"))).getMessage());
        verifyNoInteractions(collection);

        // A Document mapper keeps the key under _id, so the same field name is accepted.
        final MongoCollectionMapper<Document> documentMapper = new MongoCollectionMapper<>(collExecutor, Document.class);
        assertEquals(0, documentMapper.groupByAndCount("count").count());
        assertEquals(0, documentMapper.groupByAndCount(Arrays.asList("name", "count")).count());
        verify(collection, times(2)).aggregate(anyList(), eq(Document.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGroupByAndCountRowShapesPerMappedType() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final MongoCollectionExecutor executor = new MongoCollectionExecutor(collection, mock(AsyncExecutor.class));
        final List<List<?>> pipelines = new ArrayList<>();

        when(collection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<?> pipeline = invocation.getArgument(0);
            pipelines.add(pipeline);
            final AggregateIterable<Document> iterable = mock(AggregateIterable.class);
            MongoIterableStubs.stubRows(iterable, pipeline.size() == 1 ? Arrays.asList(new Document("_id", "a").append("count", 2))
                    : Arrays.asList(new Document("category", "a").append("count", 2)));
            return iterable;
        });

        final MongoCollectionMapper<Document> documentMapper = new MongoCollectionMapper<>(executor, Document.class);
        final MongoCollectionMapper<String> stringMapper = new MongoCollectionMapper<>(executor, String.class);

        assertAll(() -> assertEquals(Arrays.asList(new Document("_id", "a").append("count", 2)), documentMapper.groupByAndCount("category").toList()),
                () -> assertEquals(1, pipelines.get(0).size()), () -> {
                    final Stream<String> stream = stringMapper.groupByAndCount("category");
                    assertThrows(IllegalArgumentException.class, stream::toList);
                }, () -> {
                    final Stream<String> stream = stringMapper.groupByAndCount(Arrays.asList("category"));
                    assertThrows(IllegalArgumentException.class, stream::toList);
                });
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSingleValueRowsForBsonProjectionAndMultiFieldGroupBy() {
        final Document withField = new Document("_id", 7).append("n", 1);
        final Document idOnly = new Document("_id", 8);
        final Document otherIdOnly = new Document("_id", 9);
        final Bson projection = new Document("n", 1);
        final Document filter = new Document();

        final MongoCollectionMapper<String> mixed = stringMapperFinding(Arrays.asList(withField, idOnly));
        final MongoCollectionMapper<String> idsOnly = stringMapperFinding(Arrays.asList(idOnly, otherIdOnly));

        final MongoCollection<Document> groupCollection = mock(MongoCollection.class);
        final AggregateIterable<Document> groupRows = mock(AggregateIterable.class);
        MongoIterableStubs.stubRows(groupRows, Arrays.asList(new Document("a", "x").append("b", "y")));
        when(groupCollection.aggregate(anyList(), eq(Document.class))).thenReturn(groupRows);
        final MongoCollectionMapper<String> groupMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(groupCollection, mock(AsyncExecutor.class)),
                String.class);

        assertAll(() -> assertEquals(Optional.of("8"), stringMapperFinding(Arrays.asList(idOnly)).findFirst(projection, filter, null)),
                () -> assertEquals(Arrays.asList("1", "8"), mixed.stream(projection, filter, null).toList()),
                () -> assertEquals(Arrays.asList("1", "8"), mixed.stream(projection, filter, null, 0, 10).toList()),
                () -> assertEquals(Arrays.asList("1", null), mixed.list(projection, filter, null)),
                () -> assertEquals(Arrays.asList("1", null), mixed.list(projection, filter, null, 0, 10)),
                () -> assertEquals(Arrays.asList("8", "9"), idsOnly.list(projection, filter, null)), () -> {
                    final Stream<String> stream = groupMapper.groupBy(Arrays.asList("a", "b"));
                    assertThrows(IllegalArgumentException.class, stream::toList);
                });
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testMultiFieldGroupByUnderOneTopLevelFieldConvertsTheNestedDocument() {
        final Document nested = new Document("address", new Document("city", "Paris").append("zip", "75"));
        final Document twoFields = new Document("address", new Document("city", "Rome")).append("g", "y");
        final MongoCollection<Document> collection = mock(MongoCollection.class);

        when(collection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final String pipeline = String.valueOf(invocation.getArgument(0, List.class));
            final AggregateIterable<Document> iterable = mock(AggregateIterable.class);
            MongoIterableStubs.stubRows(iterable, Arrays.asList(pipeline.contains("zip") ? nested : twoFields));
            return iterable;
        });

        final MongoCollectionExecutor executor = new MongoCollectionExecutor(collection, mock(AsyncExecutor.class));
        final MongoCollectionMapper<String> stringMapper = new MongoCollectionMapper<>(executor, String.class);
        final List<String> sameParent = Arrays.asList("address.city", "address.zip");

        assertAll(() -> assertEquals(Arrays.asList("{\"city\": \"Paris\", \"zip\": \"75\"}"), executor.groupBy(sameParent, String.class).toList()),
                () -> assertEquals(Arrays.asList("{\"city\": \"Paris\", \"zip\": \"75\"}"), stringMapper.groupBy(sameParent).toList()), () -> {
                    final Stream<String> stream = executor.groupBy(Arrays.asList("address.city", "g"), String.class);
                    assertThrows(IllegalArgumentException.class, stream::toList);
                }, () -> {
                    final Stream<String> stream = stringMapper.groupBy(Arrays.asList("address.city", "g"));
                    assertThrows(IllegalArgumentException.class, stream::toList);
                });
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testMapReduce() {
        final String mapFunction = "function() { emit(this.name, 1); }";
        final String reduceFunction = "function(key, values) { return Array.sum(values); }";
        final Stream<TestEntity> stream = Stream.of(new TestEntity());
        when(mockCollExecutor.mapReduce(mapFunction, reduceFunction, TestEntity.class)).thenReturn(stream);

        assertNotNull(mapper.mapReduce(mapFunction, reduceFunction));
        verify(mockCollExecutor).mapReduce(mapFunction, reduceFunction, TestEntity.class);
    }

    // ---- Cross-cutting mapping, record id, and decoded value contracts ----

    @Test
    public void testDecodedValueConversionsOnMapperReadPaths() {
        final MongoCollectionMapper<MongoMappingFixtures.MappedEntity> entityMapper = mapperReturning(MongoMappingFixtures.entityDoc(),
                MongoMappingFixtures.MappedEntity.class);
        final MongoCollectionMapper<MongoMappingFixtures.MappedRecord> recordMapper = mapperReturning(MongoMappingFixtures.recordDoc(),
                MongoMappingFixtures.MappedRecord.class);
        final MongoCollectionMapper<MongoMappingFixtures.LongBox> boxMapper = mapperReturning(MongoMappingFixtures.longBoxDoc(),
                MongoMappingFixtures.LongBox.class);
        final Document filter = new Document();
        final List<Document> pipeline = Arrays.asList(new Document("$match", new Document()));
        final ObjectId oid = new ObjectId(MongoMappingFixtures.OID_HEX);

        assertAll(() -> MongoMappingFixtures.assertEntity("list", entityMapper.list(filter).get(0)),
                () -> MongoMappingFixtures.assertEntity("list(Collection)", entityMapper.list(Arrays.asList("nums", "day"), filter).get(0)),
                () -> MongoMappingFixtures.assertEntity("findFirst", entityMapper.findFirst(filter).get()),
                () -> MongoMappingFixtures.assertEntity("get(ObjectId)", entityMapper.get(oid).get()),
                () -> MongoMappingFixtures.assertEntity("gett(String)", entityMapper.gett(MongoMappingFixtures.OID_HEX)), () -> {
                    try (Stream<MongoMappingFixtures.MappedEntity> stream = entityMapper.stream(filter)) {
                        MongoMappingFixtures.assertEntity("stream", stream.toList().get(0));
                    }
                }, () -> {
                    try (Stream<MongoMappingFixtures.MappedEntity> stream = entityMapper.aggregate(pipeline)) {
                        MongoMappingFixtures.assertEntity("aggregate", stream.toList().get(0));
                    }
                }, () -> MongoMappingFixtures.assertEntity("findOneAndDelete", entityMapper.findOneAndDelete(filter)),
                () -> MongoMappingFixtures.assertEntityDataset("query(Bson)", entityMapper.query(filter)),
                () -> assertEquals(MongoMappingFixtures.LOCAL_DAY, entityMapper.queryForSingleValue("day", filter, LocalDate.class).get(),
                        "queryForSingleValue LocalDate"),
                () -> assertEquals(MongoMappingFixtures.expectedRecord(), recordMapper.get(oid).get(), "record get(ObjectId)"),
                () -> assertEquals(MongoMappingFixtures.expectedRecord(), recordMapper.list(filter).get(0), "record list"),
                () -> assertEquals((Object) 9L, boxMapper.list(filter).get(0).getValue(), "LongBox list"),
                () -> assertEquals((Object) 9L, boxMapper.findFirst(filter).get().getValue(), "LongBox findFirst"));
    }

    @Test
    public void testReadPathsUseMappedType() {
        final ObjectId oid = new ObjectId("507f1f77bcf86cd799439011");
        final ProxyFake fake = new ProxyFake(List.of(new Document("_id", oid).append("name", "n").append("qty", 3)));
        final MongoCollectionMapper<Item> itemMapper = fake.mapper(Item.class);

        final List<Item> items = new ArrayList<>();
        items.add(itemMapper.get(oid).get());
        items.add(itemMapper.get(oid.toHexString(), List.of("name", "qty")).get());
        items.add(itemMapper.gett(oid));
        items.add(itemMapper.findFirst(FILTER).get());
        items.add(itemMapper.findFirst((Collection<String>) null, FILTER, null).get());
        items.addAll(itemMapper.list(FILTER));
        items.addAll(itemMapper.list(List.of("name", "qty"), FILTER, null, 0, 5));

        try (Stream<Item> s = itemMapper.stream(FILTER)) {
            items.addAll(s.toList());
        }

        try (Stream<Item> s = itemMapper.aggregate(List.of(Aggregates.match(FILTER)))) {
            items.addAll(s.toList());
        }

        items.add(itemMapper.query(FILTER).getRow(0, Item.class));

        assertEquals(10, items.size());
        for (final Item item : items) {
            assertAll(() -> assertEquals(oid.toHexString(), item.getId()), () -> assertEquals("n", item.getName()), () -> assertEquals(3, item.getQty()));
        }

        final ProxyFake grouped = new ProxyFake(List.of(new Document("name", "x"), new Document("name", null)));
        try (Stream<Item> s = grouped.mapper(Item.class).distinct("name")) {
            final List<Item> distinct = s.toList();
            assertEquals(2, distinct.size());
            assertEquals("x", distinct.get(0).getName());
            assertNull(distinct.get(1).getName());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testIdPropertyIsAddressedAsUnderscoreIdAndOtherIdTypesStayOrdinaryFields() {
        final ObjectId oid = new ObjectId("507f1f77bcf86cd799439011");
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> findIterable = mock(FindIterable.class);
        when(collection.find(any(Bson.class))).thenReturn(findIterable);
        when(findIterable.projection(any())).thenReturn(findIterable);
        when(findIterable.limit(anyInt())).thenReturn(findIterable);
        when(findIterable.first()).thenReturn(new Document("_id", oid));
        final MongoCollectionMapper<DottedEntity> idMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection, mock(AsyncExecutor.class)),
                DottedEntity.class);

        final LongIdEntity longIdEntity = new LongIdEntity();
        longIdEntity.setId(7L);
        longIdEntity.setName("seven");
        final Document stored = MongoDBBase.toDocument(longIdEntity);

        assertAll(() -> assertTrue(idMapper.queryForString("id", new Document()).isPresent()),
                () -> assertNull(idMapper.queryForString("id", new Document()).orElse("not-null")),
                () -> assertEquals(oid.toHexString(), idMapper.queryForString("_id", new Document()).orElse(null)), () -> assertEquals(7L, stored.get("id")),
                () -> assertFalse(stored.containsKey("_id"), stored::toJson));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testRecordIdComponentStoredUnderOwnNameAndNullIdReadsGeneratedId() {
        final String hex = "507f1f77bcf86cd799439011";
        final ObjectId generated = new ObjectId("65cccccccccccccccccccccc");
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> findIterable = mock(FindIterable.class);
        when(collection.find(any(Bson.class))).thenReturn(findIterable);
        when(findIterable.projection(any())).thenReturn(findIterable);
        when(findIterable.sort(any())).thenReturn(findIterable);
        when(findIterable.skip(anyInt())).thenReturn(findIterable);
        when(findIterable.limit(anyInt())).thenReturn(findIterable);

        final MongoCollectionMapper<UserRecord> recordMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection, mock(AsyncExecutor.class)),
                UserRecord.class);

        recordMapper.insertOne(new UserRecord(hex, "a"));
        recordMapper.insertOne(new UserRecord(null, "n"));

        final ArgumentCaptor<Document> inserted = ArgumentCaptor.forClass(Document.class);
        verify(collection, times(2)).insertOne(inserted.capture());
        final Document withId = inserted.getAllValues().get(0);
        final Document withoutId = inserted.getAllValues().get(1);

        when(findIterable.first()).thenReturn(new Document("_id", generated).append("id", hex).append("name", "a"));
        final UserRecord readWithId = recordMapper.findFirst(FILTER).get();
        when(findIterable.first()).thenReturn(new Document("_id", generated).append("name", "n"));
        final UserRecord readWithoutId = recordMapper.findFirst(FILTER).get();

        assertAll(() -> assertEquals(hex, withId.get("id")), () -> assertFalse(withId.containsKey("_id")), () -> assertFalse(withoutId.containsKey("id")),
                () -> assertFalse(withoutId.containsKey("_id")), () -> assertEquals(new UserRecord(hex, "a"), readWithId),
                () -> assertEquals(new UserRecord(generated.toHexString(), "n"), readWithoutId));
    }

    @Test
    public void testNullIdRecordReadsGeneratedIdOnlyIntoStringOrObjectIdComponent() {
        final ObjectId generated = new ObjectId("65cccccccccccccccccccccc");
        final ProxyFake fake = new ProxyFake(List.of(new Document("_id", generated).append("name", "n")));

        final LongIdRecord longId = fake.mapper(LongIdRecord.class).findFirst(FILTER).get();
        final ObjectIdRecord objectId = fake.mapper(ObjectIdRecord.class).findFirst(FILTER).get();

        assertAll(() -> assertEquals(new LongIdRecord(null, "n"), longId), () -> assertEquals(new ObjectIdRecord(generated, "n"), objectId));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testIdKeyedGetFiltersOnIdNotOnARecordsOwnIdComponent() {
        final String hex = "507f1f77bcf86cd799439011";
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> findIterable = mock(FindIterable.class);
        when(collection.find(any(Bson.class))).thenReturn(findIterable);
        when(findIterable.projection(any())).thenReturn(findIterable);
        when(findIterable.sort(any())).thenReturn(findIterable);
        when(findIterable.skip(anyInt())).thenReturn(findIterable);
        when(findIterable.limit(anyInt())).thenReturn(findIterable);

        final MongoCollectionMapper<UserRecord> recordMapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection, mock(AsyncExecutor.class)),
                UserRecord.class);
        recordMapper.insertOne(new UserRecord(hex, "a"));
        final ArgumentCaptor<Document> inserted = ArgumentCaptor.forClass(Document.class);
        verify(collection).insertOne(inserted.capture());

        recordMapper.get(hex);

        final ArgumentCaptor<Bson> filter = ArgumentCaptor.forClass(Bson.class);
        verify(collection).find(filter.capture());
        final Document query = Document.parse(filter.getValue().toBsonDocument(Document.class, MongoDBBase.codecRegistry).toJson());

        assertAll(() -> assertEquals(new Document("_id", new ObjectId(hex)), query), () -> assertFalse(inserted.getValue().containsKey("_id")),
                () -> assertEquals(hex, inserted.getValue().get("id")));
    }

    // ---- Helpers and fixtures ----

    @SuppressWarnings("unchecked")
    private static MongoCollectionExecutor aggregateExecutor(final List<List<? extends Bson>> pipelines, final List<Document> rows) {
        final MongoCollection<Document> collection = mock(MongoCollection.class);

        when(collection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            pipelines.add(invocation.getArgument(0));
            final Iterator<Document> iterator = rows.iterator();
            final AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
            final MongoCursor<Document> cursor = mock(MongoCursor.class);
            when(aggregateIterable.iterator()).thenReturn(cursor);
            when(cursor.hasNext()).thenAnswer(ignored -> iterator.hasNext());
            when(cursor.next()).thenAnswer(ignored -> iterator.next());
            return aggregateIterable;
        });

        return new MongoCollectionExecutor(collection, mock(AsyncExecutor.class));
    }

    @SuppressWarnings("unchecked")
    private static MongoCollectionMapper<String> stringMapperFinding(final List<Document> rows) {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> findIterable = mock(FindIterable.class);
        when(collection.find(any(Bson.class))).thenReturn(findIterable);
        when(findIterable.projection(any())).thenReturn(findIterable);
        when(findIterable.sort(any())).thenReturn(findIterable);
        when(findIterable.skip(anyInt())).thenReturn(findIterable);
        when(findIterable.limit(anyInt())).thenReturn(findIterable);
        when(findIterable.first()).thenReturn(rows.get(0));
        MongoIterableStubs.stubRows(findIterable, rows);

        return new MongoCollectionMapper<>(new MongoCollectionExecutor(collection, mock(AsyncExecutor.class)), String.class);
    }

    @SuppressWarnings("unchecked")
    private static MongoCollection<Document> serverLikeDistinctCollection(final Object value, final List<List<?>> pipelines) {
        final MongoCollection<Document> collection = mock(MongoCollection.class);

        when(collection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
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

            final AggregateIterable<Document> iterable = mock(AggregateIterable.class);
            MongoIterableStubs.stubRows(iterable, rows);
            return iterable;
        });

        return collection;
    }

    private static <E> MongoCollectionMapper<E> mapperReturning(final Document row, final Class<E> entityClass) {
        return new MongoCollectionMapper<>(new MongoCollectionExecutor(MongoMappingFixtures.mockCollectionReturning(row), mock(AsyncExecutor.class)),
                entityClass);
    }

    private static Document innerDocument(final String ownId) {
        return new Document("_id", "embedded-_id").append("id", ownId).append("nums", Arrays.asList(1, 2)).append("day", UTC_MIDNIGHT);
    }

    private static void assertInner(final String label, final String expectedId, final Inner inner) {
        assertAll(label, () -> assertEquals(expectedId, inner.getId()), () -> assertEquals(Arrays.asList(1L, 2L), inner.getNums()),
                () -> assertEquals(Long.class, ((List<?>) inner.getNums()).get(0).getClass()), () -> assertEquals(LocalDate.of(2024, 3, 5), inner.getDay()));
    }

    static final class ProxyFake {
        final List<Document> rows;
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final List<String> calls = new ArrayList<>();

        ProxyFake(final List<Document> rows) {
            this.rows = rows;
        }

        @SuppressWarnings("unchecked")
        private <T> T iterable(final Class<T> type) {
            return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (proxy, method, args) -> {
                switch (method.getName()) {
                    case "projection", "sort", "skip", "limit":
                        return proxy;
                    case "iterator", "cursor":
                        return new MongoIterableStubs.ListCursor<>(rows);
                    case "first":
                        return rows.isEmpty() ? null : rows.get(0);
                    case "into":
                        ((Collection<Object>) args[0]).addAll(rows);
                        return args[0];
                    default:
                        throw new UnsupportedOperationException(method.getName());
                }
            });
        }

        @SuppressWarnings("unchecked")
        <T> MongoCollectionMapper<T> mapper(final Class<T> type) {
            final MongoCollection<Document> collection = (MongoCollection<Document>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(),
                    new Class<?>[] { MongoCollection.class }, (proxy, method, args) -> {
                        calls.add(method.getName());
                        switch (method.getName()) {
                            case "aggregate":
                                pipeline.set((List<? extends Bson>) args[0]);
                                return iterable(AggregateIterable.class);
                            case "find":
                                return iterable(FindIterable.class);
                            case "getNamespace":
                                return null;
                            default:
                                throw new UnsupportedOperationException(method.getName());
                        }
                    });

            return new MongoCollectionMapper<>(new MongoCollectionExecutor(collection, MongoDBBase.DEFAULT_ASYNC_EXECUTOR), type);
        }
    }

    public static class DottedEntity {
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

    public static class FlagEntity {
        private String id;
        private Boolean flag;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Boolean getFlag() {
            return flag;
        }

        public void setFlag(final Boolean flag) {
            this.flag = flag;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class LongIdEntity {
        private long id;
        private String name;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class Item {
        private String id;
        private String name;
        private int qty;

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

        public int getQty() {
            return qty;
        }

        public void setQty(final int qty) {
            this.qty = qty;
        }
    }

    public static class InitializedItem {
        private String name;
        private String status = "active";
        private int qty = 7;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getStatus() {
            return status;
        }

        public void setStatus(final String status) {
            this.status = status;
        }

        public int getQty() {
            return qty;
        }

        public void setQty(final int qty) {
            this.qty = qty;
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

    public record ObjectIdRecord(ObjectId id, String name) {
    }

    private static class TestEntity {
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
}
