package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import org.bson.BsonInt32;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.RawBsonArray;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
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
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.model.Filters;

public class MongoCollectionScalarQueryTest extends MongoCollectionExecutorTestSupport {

    private static final Bson FILTER = Filters.eq("k", 1);
    private static final Date UTC_MIDNIGHT = new Date(LocalDate.of(2024, 3, 5).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());

    // ---- queryForBoolean .. queryForDate ----

    @Test
    public void testQueryForBoolean() {
        final String propName = "isActive";
        final Document filter = new Document("id", 1);
        final Document doc = new Document(propName, true);
        when(mockFindIterable.first()).thenReturn(doc);
        when(mockFindIterable.projection(any())).thenReturn(mockFindIterable);
        when(mockFindIterable.limit(anyInt())).thenReturn(mockFindIterable);

        final OptionalBoolean result = executor.queryForBoolean(propName, filter);
        assertTrue(result.orElseThrow());
    }

    @Test
    public void testSyncQueryForBooleanConvertsOnlyDocumentedValues() {
        for (final Object[] c : acceptedBooleans()) {
            when(mockFindIterable.first()).thenReturn(new Document("v", c[0]));

            final OptionalBoolean result = executor.queryForBoolean("v", FILTER);
            assertTrue(result.isPresent(), String.valueOf(c[0]));
            assertEquals(c[1], result.get(), "stored " + describe(c[0]));
        }

        for (final Object value : rejectedBooleans()) {
            when(mockFindIterable.first()).thenReturn(new Document("v", value));

            assertThrows(IllegalArgumentException.class, () -> executor.queryForBoolean("v", FILTER), "stored " + describe(value));
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Test
    public void testMapperQueryForBooleanConvertsOnlyDocumentedValues() {
        final MongoCollectionMapper<Map> mapper = new MongoCollectionMapper<>(executor, Map.class);

        for (final Object[] c : acceptedBooleans()) {
            when(mockFindIterable.first()).thenReturn(new Document("v", c[0]));

            final OptionalBoolean result = mapper.queryForBoolean("v", FILTER);
            assertTrue(result.isPresent(), String.valueOf(c[0]));
            assertEquals(c[1], result.get(), "stored " + describe(c[0]));
        }

        for (final Object value : rejectedBooleans()) {
            when(mockFindIterable.first()).thenReturn(new Document("v", value));

            assertThrows(IllegalArgumentException.class, () -> mapper.queryForBoolean("v", FILTER), "stored " + describe(value));
        }
    }

    @Test
    public void testAsyncQueryForBooleanFutureFailsWithIllegalArgumentException() throws Exception {
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(executor, new AsyncExecutor(Runnable::run));

        for (final Object[] c : acceptedBooleans()) {
            when(mockFindIterable.first()).thenReturn(new Document("v", c[0]));

            final OptionalBoolean result = async.queryForBoolean("v", FILTER).get();
            assertTrue(result.isPresent(), String.valueOf(c[0]));
            assertEquals(c[1], result.get(), "stored " + describe(c[0]));
        }

        for (final Object value : rejectedBooleans()) {
            when(mockFindIterable.first()).thenReturn(new Document("v", value));

            final ContinuableFuture<OptionalBoolean> future = async.queryForBoolean("v", FILTER);
            final ExecutionException e = assertThrows(ExecutionException.class, future::get, "stored " + describe(value));
            assertInstanceOf(IllegalArgumentException.class, e.getCause(), "stored " + describe(value));
        }
    }

    @Test
    public void testQueryForChar() {
        final String propName = "grade";
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document(propName, 'A'));

        final OptionalChar result = executor.queryForChar(propName, filter);
        assertTrue(result.isPresent());
        assertEquals('A', result.get());
    }

    @Test
    public void testQueryForByte() {
        final String propName = "level";
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document(propName, (byte) 5));

        final OptionalByte result = executor.queryForByte(propName, filter);
        assertTrue(result.isPresent());
        assertEquals((byte) 5, result.get());
    }

    @Test
    public void testQueryForShort() {
        final String propName = "count";
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document(propName, (short) 100));

        final OptionalShort result = executor.queryForShort(propName, filter);
        assertTrue(result.isPresent());
        assertEquals((short) 100, result.get());
    }

    @Test
    public void testQueryForInt() {
        final String propName = "age";
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document(propName, 25));

        final OptionalInt result = executor.queryForInt(propName, filter);
        assertTrue(result.isPresent());
        assertEquals(25, result.get());
    }

    @Test
    public void testQueryForLong() {
        final String propName = "timestamp";
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document(propName, 1234567890L));

        final OptionalLong result = executor.queryForLong(propName, filter);
        assertTrue(result.isPresent());
        assertEquals(1234567890L, result.get());
    }

    @Test
    public void testQueryForFloat() {
        final String propName = "price";
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document(propName, 19.99f));

        final OptionalFloat result = executor.queryForFloat(propName, filter);
        assertTrue(result.isPresent());
        assertEquals(19.99f, result.get(), 0.01f);
    }

    @Test
    public void testQueryForDouble() {
        final String propName = "amount";
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document(propName, 99.99));

        final OptionalDouble result = executor.queryForDouble(propName, filter);
        assertTrue(result.isPresent());
        assertEquals(99.99, result.get(), 0.01);
    }

    @Test
    public void testQueryForString() {
        final String propName = "name";
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document(propName, "John"));

        final Nullable<String> result = executor.queryForString(propName, filter);
        assertTrue(result.isPresent());
        assertEquals("John", result.get());
    }

    @Test
    public void testQueryForDate() {
        final String propName = "createdAt";
        final Document filter = new Document("id", 1);
        final Date date = new Date();
        when(mockFindIterable.first()).thenReturn(new Document(propName, date));

        final Nullable<Date> result = executor.queryForDate(propName, filter);
        assertTrue(result.isPresent());
        assertEquals(date, result.get());
    }

    @Test
    public void testQueryForDateWithSqlDateType() {
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document("date", new Date()));

        final Nullable<java.sql.Date> result = executor.queryForDate("date", filter, java.sql.Date.class);
        assertTrue(result.isPresent());
    }

    // ---- queryForSingleValue, queryForSingleNonNull ----

    @Test
    public void testQueryForSingleValue() {
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document("value", "result"));

        final Nullable<String> result = executor.queryForSingleValue("value", filter, String.class);
        assertTrue(result.isPresent());
        assertEquals("result", result.get());
    }

    @Test
    public void testQueryForSingleValueWithMatchedDocAndNonNullIntValue() {
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document("v", 42));

        final Nullable<Integer> result = executor.queryForSingleValue("v", filter, Integer.class);
        assertTrue(result.isPresent());
        assertEquals(42, result.get());
    }

    @Test
    public void testQueryForSingleValueWhenNoDoc() {
        when(mockFindIterable.first()).thenReturn(null);
        assertFalse(executor.queryForSingleValue("v", new Document("id", 1), String.class).isPresent());
    }

    @Test
    public void testQueryForSingleValueWithDottedPathReadsNestedValue() {
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document("address", new Document("city", "Berlin")));

        final Nullable<String> result = executor.queryForSingleValue("address.city", filter, String.class);
        assertTrue(result.isPresent());
        assertEquals("Berlin", result.get());
    }

    @Test
    public void testQueryForSingleNonNull() {
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document("value", "result"));

        final Optional<String> result = executor.queryForSingleNonNull("value", filter, String.class);
        assertTrue(result.isPresent());
        assertEquals("result", result.get());
    }

    @Test
    public void testQueryForSingleNonNullWithMatchedDocAndNonNullIntValue() {
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document("v", 42));

        final Optional<Integer> result = executor.queryForSingleNonNull("v", filter, Integer.class);
        assertTrue(result.isPresent());
        assertEquals(42, result.get());
    }

    @Test
    public void testQueryForSingleNonNullWhenNoDoc() {
        when(mockFindIterable.first()).thenReturn(null);
        assertFalse(executor.queryForSingleNonNull("v", new Document("id", 1), String.class).isPresent());
    }

    @Test
    public void testQueryForSingleNonNullThrowsOnMissingOrNullPropertyValue() {
        final Document filter = new Document("id", 1);
        when(mockFindIterable.first()).thenReturn(new Document("otherProp", "x"));
        assertThrows(NullPointerException.class, () -> executor.queryForSingleNonNull("value", filter, String.class));

        when(mockFindIterable.first()).thenReturn(new Document("value", null));
        assertThrows(NullPointerException.class, () -> executor.queryForSingleNonNull("value", filter, String.class));
    }

    @Test
    public void testSingleValueQueriesRejectNullValueTypeBeforeQuery() {
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue("name", new Document("active", true), null));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull("name", new Document("active", true), null));

        verify(mockCollection, never()).find(any(Bson.class));
    }

    @Test
    public void testQueryForSingleHolderValueTypeYieldsEmptyHolderForMissingOrNullField() throws Exception {
        final AsyncMongoCollectionExecutor async = new AsyncMongoCollectionExecutor(executor, new AsyncExecutor(Runnable::run));
        final MongoCollectionMapper<Document> mapper = new MongoCollectionMapper<>(executor, Document.class);

        for (final Document row : List.of(new Document("_id", 1), new Document("_id", 1).append("x", null))) {
            when(mockFindIterable.first()).thenReturn(row);

            assertEquals(java.util.Optional.empty(), executor.queryForSingleValue("x", FILTER, java.util.Optional.class).get());
            assertEquals(Optional.empty(), executor.queryForSingleValue("x", FILTER, Optional.class).get());
            assertEquals(OptionalInt.empty(), executor.queryForSingleValue("x", FILTER, OptionalInt.class).get());
            assertEquals(Nullable.empty(), executor.queryForSingleValue("x", FILTER, Nullable.class).get());
            assertNull(executor.queryForSingleValue("x", FILTER, Holder.class).get().value());

            assertEquals(java.util.Optional.empty(), executor.queryForSingleNonNull("x", FILTER, java.util.Optional.class).get());
            assertEquals(OptionalInt.empty(), executor.queryForSingleNonNull("x", FILTER, OptionalInt.class).get());
            assertEquals(Nullable.empty(), executor.queryForSingleNonNull("x", FILTER, Nullable.class).get());
            assertNull(executor.queryForSingleNonNull("x", FILTER, Holder.class).get().value());

            assertEquals(java.util.Optional.empty(), async.queryForSingleValue("x", FILTER, java.util.Optional.class).get().get());
            assertEquals(java.util.Optional.empty(), async.queryForSingleNonNull("x", FILTER, java.util.Optional.class).get().get());
            assertEquals(java.util.Optional.empty(), mapper.queryForSingleValue("x", FILTER, java.util.Optional.class).get());
            assertEquals(java.util.Optional.empty(), mapper.queryForSingleNonNull("x", FILTER, java.util.Optional.class).get());

            assertTrue(executor.queryForSingleValue("x", FILTER, Integer.class).isPresent());
            assertNull(executor.queryForSingleValue("x", FILTER, Integer.class).get());
            assertThrows(NullPointerException.class, () -> executor.queryForSingleNonNull("x", FILTER, Integer.class));
            assertEquals(0, executor.queryForSingleNonNull("x", FILTER, int.class).get());
        }

        when(mockFindIterable.first()).thenReturn(null);
        assertTrue(executor.queryForSingleValue("x", FILTER, java.util.Optional.class).isEmpty());
        assertTrue(executor.queryForSingleNonNull("x", FILTER, java.util.Optional.class).isEmpty());
    }

    @Test
    public void testQueryForSingleValueReadsEmbeddedDocumentAsBean() {
        when(mockFindIterable.first()).thenReturn(new Document("_id", new ObjectId()).append("inner", innerDocument()));

        assertAll(() -> assertInner("queryForSingleValue", executor.queryForSingleValue("inner", FILTER, Inner.class).get()),
                () -> assertInner("queryForSingleNonNull", executor.queryForSingleNonNull("inner", FILTER, Inner.class).get()),
                () -> assertInner("reference: toEntity", MongoDBBase.toEntity(innerDocument(), Inner.class)));
    }

    @Test
    public void testQueryForSingleValueConvertsTypedContainerElementsOfEmbeddedBean() {
        final Document inner = innerDocument();
        inner.remove("data");
        when(mockFindIterable.first()).thenReturn(new Document("_id", 1).append("inner", inner));

        final Inner single = executor.queryForSingleValue("inner", FILTER, Inner.class).get();
        final Inner nonNull = executor.queryForSingleNonNull("inner", FILTER, Inner.class).get();

        assertAll(() -> assertEquals(Long.class, ((List<?>) single.getNums()).get(0).getClass()),
                () -> assertEquals(Long.class, ((List<?>) single.getChild().getVals()).get(0).getClass()),
                () -> assertEquals(Long.class, ((List<?>) nonNull.getNums()).get(0).getClass()), () -> assertEquals(LocalDate.of(2024, 3, 5), single.getDay()),
                () -> assertNull(single.getData()));
    }

    @Test
    public void testQueryForSingleValueReadsArrayOfEmbeddedDocumentsAsBeanArray() {
        when(mockFindIterable.first()).thenReturn(new Document("_id", new ObjectId()).append("inners", Arrays.asList(innerDocument(), innerDocument())));

        final Inner[] single = executor.queryForSingleValue("inners", FILTER, Inner[].class).get();
        final Inner[] nonNull = executor.queryForSingleNonNull("inners", FILTER, Inner[].class).get();

        assertAll(() -> assertEquals(2, single.length), () -> assertInner("queryForSingleValue element 0", single[0]),
                () -> assertInner("queryForSingleValue element 1", single[1]), () -> assertEquals(2, nonNull.length),
                () -> assertInner("queryForSingleNonNull element 0", nonNull[0]));
    }

    @Test
    public void testQueryForSingleValueReadsDottedEmbeddedDocumentAsBean() {
        when(mockFindIterable.first()).thenReturn(new Document("_id", 1).append("outer", new Document("inner", innerDocument())));

        assertInner("dotted path", executor.queryForSingleValue("outer.inner", FILTER, Inner.class).get());
    }

    @Test
    public void testQueryForSingleValueStringIdTakesOwnIdFieldOverIdInAnyOrder() {
        final ObjectId embeddedId = new ObjectId();
        when(mockFindIterable.first())
                .thenReturn(new Document("_id", 1).append("idFirst", new Document("id", "own-1").append("_id", embeddedId).append("name", "a"))
                        .append("idLast", new Document("_id", embeddedId).append("id", "own-2").append("name", "b"))
                        .append("implicit", new Document("_id", embeddedId).append("name", "c")));
        final MongoCollectionMapper<Document> mapper = new MongoCollectionMapper<>(executor, Document.class);

        assertAll(() -> assertEquals("own-1", executor.queryForSingleValue("idFirst", FILTER, IdBean.class).get().getId()),
                () -> assertEquals("own-1", executor.queryForSingleNonNull("idFirst", FILTER, IdBean.class).get().getId()),
                () -> assertEquals("own-1", mapper.queryForSingleValue("idFirst", FILTER, IdBean.class).get().getId()),
                () -> assertEquals("own-2", executor.queryForSingleValue("idLast", FILTER, IdBean.class).get().getId()),
                () -> assertEquals(embeddedId.toHexString(), executor.queryForSingleValue("implicit", FILTER, IdBean.class).get().getId()),
                () -> assertEquals("c", executor.queryForSingleValue("implicit", FILTER, IdBean.class).get().getName()));
    }

    @Test
    public void testQueryForSingleValueNonBeanTargetsKeepConvertBsonValueRules() {
        final Document inner = new Document("a", 1);
        when(mockFindIterable.first())
                .thenReturn(new Document("_id", 1).append("inner", inner).append("code", new Document("code", "x")).append("missing", null));

        assertAll(() -> assertSame(inner, executor.queryForSingleValue("inner", FILTER, Map.class).get()),
                () -> assertSame(inner, executor.queryForSingleValue("inner", FILTER, Document.class).get()),
                () -> assertEquals(Map.of("a", 1), executor.queryForSingleValue("inner", FILTER, EntityMap.class).get()),
                () -> assertTrue(executor.queryForSingleValue("inner", FILTER, EntityMap.class).get() instanceof EntityMap),
                () -> assertEquals(new Code("x"), executor.queryForSingleValue("code", FILTER, Code.class).get()),
                () -> assertEquals("{\"a\": 1}", executor.queryForSingleValue("inner", FILTER, String.class).get()),
                () -> assertNull(executor.queryForSingleValue("missing", FILTER, Inner.class).get()),
                () -> assertNull(executor.queryForSingleValue("absent", FILTER, Inner.class).get()));
    }

    @Test
    public void testQueryForSingleValueReadsArrayFieldAsRawBsonArray() {
        when(mockFindIterable.first()).thenReturn(new Document("_id", new ObjectId()).append("arr", new ArrayList<>(List.of(1, 2))));
        final List<BsonValue> expected = List.of(new BsonInt32(1), new BsonInt32(2));

        final RawBsonArray value = executor.queryForSingleValue("arr", FILTER, RawBsonArray.class).get();
        final RawBsonArray nonNull = executor.queryForSingleNonNull("arr", FILTER, RawBsonArray.class).get();

        assertAll(() -> assertEquals(expected, new ArrayList<>(value)), () -> assertEquals(expected, new ArrayList<>(nonNull)));
    }

    // ---- Binary, numeric overflow, and single-field scalar projection contracts ----

    @Test
    public void testBinaryScalarQueriesPreserveReadablePayloads() {
        final byte[] bytes = { 1, 2, 3 };
        final ByteBuffer expected = ByteBuffer.wrap(bytes);
        final Bson filter = new Document();

        for (final Object value : new Object[] { bytes, new Binary(bytes) }) {
            final Document row = new Document("value", value);
            when(mockFindIterable.first()).thenReturn(row);
            MongoIterableStubs.stubRows(mockFindIterable, Arrays.asList(row));

            assertEquals(expected, executor.queryForSingleValue("value", filter, ByteBuffer.class).get());
            assertEquals(expected, executor.queryForSingleNonNull("value", filter, ByteBuffer.class).get());
            assertEquals(expected, executor.findFirst(Arrays.asList("value"), filter, ByteBuffer.class).get());
            assertEquals(Arrays.asList(expected), executor.list(Arrays.asList("value"), filter, ByteBuffer.class));

            when(mockCursor.hasNext()).thenReturn(true, false);
            when(mockCursor.next()).thenReturn(row);
            try (Stream<ByteBuffer> stream = executor.stream(Arrays.asList("value"), filter, ByteBuffer.class)) {
                assertEquals(Arrays.asList(expected), stream.toList());
            }
        }
    }

    @Test
    public void testScalarQueriesPreserveNumericOverflowFailures() {
        final Document row = new Document("value", Long.MAX_VALUE);
        final Bson filter = new Document();
        when(mockFindIterable.first()).thenReturn(row);
        MongoIterableStubs.stubRows(mockFindIterable, Arrays.asList(row));

        assertThrows(ArithmeticException.class, () -> executor.queryForInt("value", filter));
        assertThrows(ArithmeticException.class, () -> executor.queryForSingleValue("value", filter, Integer.class));
        assertThrows(ArithmeticException.class, () -> executor.queryForSingleNonNull("value", filter, Integer.class));
        assertThrows(ArithmeticException.class, () -> executor.findFirst(Arrays.asList("value"), filter, Integer.class));
        assertThrows(ArithmeticException.class, () -> executor.list(Arrays.asList("value"), filter, Integer.class));
    }

    @Test
    public void testSingleFieldScalarProjectionConvertsMissingAndNullForPrimitiveTypesWhileDatasetKeepsNull() {
        final Bson filter = Filters.empty();
        final List<Document> rows = List.of(new Document("_id", 1).append("age", 5), new Document("_id", 2), new Document("_id", 3).append("age", null));

        stubFindRows(rows);
        assertEquals(List.of(5, 0, 0), executor.list(List.of("age"), filter, int.class));

        stubFindRows(rows);
        assertEquals(List.of(5, 0, 0), executor.stream(List.of("age"), filter, int.class).toList());

        when(mockFindIterable.first()).thenReturn(new Document("_id", 2));
        assertEquals(Optional.of(0), executor.findFirst(List.of("age"), filter, int.class));
        assertFalse(executor.findFirst(List.of("age"), filter, String.class).isPresent());

        stubFindRows(List.of(new Document("_id", 1).append("name", "a"), new Document("_id", 2)));
        assertEquals(Arrays.asList("a", null), executor.list(List.of("name"), filter, String.class));

        stubFindRows(List.of(new Document("_id", 1).append("v", "x"), new Document("_id", 2)));
        final Dataset ds = executor.query(List.of("v"), filter, Holder.class);
        assertEquals("x", ((Holder<?>) ds.get(0, 0)).value());
        assertNull(ds.get(1, 0));
    }

    @Test
    public void testScalarStreamKeepsOriginalFieldWhenCallerReusesProjectionList() {
        final List<String> fields = new ArrayList<>(List.of("address.city"));
        stubFindRows(List.of(new Document("address", new Document("city", "Paris")), new Document("address", new Document("city", "Rome"))));

        try (Stream<String> rows = executor.stream(fields, new Document(), String.class)) {
            fields.set(0, "other.city");
            assertEquals(List.of("Paris", "Rome"), rows.toList());
        }
    }

    @Test
    public void testScalarStreamKeepsOriginalShapeWhenProjectionListIsCleared() {
        final List<String> fields = new ArrayList<>(List.of("address.city"));
        stubFindRows(List.of(new Document("address", new Document("city", "Paris"))));

        try (Stream<String> rows = executor.stream(fields, new Document(), String.class)) {
            fields.clear();
            assertEquals(List.of("Paris"), rows.toList());
        }
    }

    @Test
    public void testScalarListWithPreparedPathPreservesMissingAndNullValues() {
        stubFindRows(
                List.of(new Document("address", new Document("city", "Paris")), new Document("address", new Document("city", null)), new Document("_id", 3)));

        assertEquals(Arrays.asList("Paris", null, null), executor.list(List.of("address.city"), new Document(), String.class));
    }

    // ---- Scalar and primitive groupBy contracts ----

    @SuppressWarnings("unchecked")
    @Test
    public void testSingletonAndRepeatedDottedFieldsEmitScalarGroupKeys() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();

        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<? extends Bson> pipeline = invocation.getArgument(0);
            pipelines.add(pipeline);

            final Document projection = ((Document) pipeline.get(1)).get("$project", Document.class);
            final Document row = projection.containsKey("n.m") ? new Document("n", new Document("m", 7)) : new Document("_id", 7);
            final AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
            final MongoCursor<Document> cursor = mock(MongoCursor.class);
            when(aggregateIterable.iterator()).thenReturn(cursor);
            when(cursor.hasNext()).thenReturn(true, false);
            when(cursor.next()).thenReturn(row);
            return aggregateIterable;
        });

        assertEquals(List.of(7), executor.groupBy(List.of("n.m"), Integer.class).toList());
        assertEquals(List.of(7), executor.groupBy(Arrays.asList("n.m", "n.m"), Integer.class).toList());

        assertEquals(2, pipelines.size());
        for (final List<? extends Bson> pipeline : pipelines) {
            assertEquals(
                    new Document("$group", new Document("_id", new Document("n", new Document("m", new Document("$ifNull", Arrays.asList("$n.m", null)))))),
                    pipeline.get(0));
            assertEquals(new Document("$project", new Document("_id", "$_id.n.m")), pipeline.get(1));
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testNullGroupsSkipPrimitivesWithoutChangingWrappersOrRealDefaultValues() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        final List<Object> keys = Arrays.asList(null, null, null, null, null, null, null, 0, false, 0, false, 0, false);

        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<? extends Bson> pipeline = invocation.getArgument(0);
            final Object key = keys.get(pipelines.size());
            pipelines.add(pipeline);

            final Document groupRow = groupRow(pipeline, key);
            final boolean emit = NullGroupKeyStages.passesMatchStages(groupRow, pipeline);
            final AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
            final MongoCursor<Document> cursor = mock(MongoCursor.class);
            when(aggregateIterable.iterator()).thenReturn(cursor);

            if (emit) {
                when(cursor.hasNext()).thenReturn(true, false);
                when(cursor.next()).thenReturn(resultRow(pipeline, key));
            } else {
                when(cursor.hasNext()).thenReturn(false);
            }

            return aggregateIterable;
        });

        assertEquals(List.of(), executor.groupBy("age", int.class).toList());
        assertEquals(List.of(), executor.groupBy("active", boolean.class).toList());
        assertEquals(List.of(), executor.groupBy(List.of("n"), int.class).toList());
        assertEquals(List.of(), executor.groupBy(Arrays.asList("n", "n"), boolean.class).toList());
        assertEquals(List.of(), executor.groupBy(List.of("n.m"), int.class).toList());
        assertEquals(List.of(), executor.groupBy(Arrays.asList("n.m", "n.m"), boolean.class).toList());
        assertEquals(Arrays.asList((Integer) null), executor.groupBy("age", Integer.class).toList());
        assertEquals(List.of(0), executor.groupBy("age", int.class).toList());
        assertEquals(List.of(false), executor.groupBy("active", boolean.class).toList());
        assertEquals(List.of(0), executor.groupBy(List.of("n"), int.class).toList());
        assertEquals(List.of(false), executor.groupBy(Arrays.asList("n", "n"), boolean.class).toList());
        assertEquals(List.of(0), executor.groupBy(List.of("n.m"), int.class).toList());
        assertEquals(List.of(false), executor.groupBy(Arrays.asList("n.m", "n.m"), boolean.class).toList());

        final Document ageGroup = new Document("$group", new Document("_id", "$age"));
        final Document activeGroup = new Document("$group", new Document("_id", "$active"));
        final Document collectionGroup = new Document("$group", new Document("_id", new Document("n", ifNull("$n"))));
        final Document collectionProjection = new Document("$project", new Document("_id", 0).append("n", "$_id.n"));
        final Document dottedGroup = new Document("$group", new Document("_id", new Document("n", new Document("m", ifNull("$n.m")))));
        final Document dottedProjection = new Document("$project", new Document("_id", "$_id.n.m"));
        final Document idMatch = NullGroupKeyStages.nonNullKeyMatch("_id");
        final Document collectionMatch = NullGroupKeyStages.nonNullKeyMatch("_id.n");
        final Document dottedMatch = NullGroupKeyStages.nonNullKeyMatch("_id.n.m");

        assertEquals(13, pipelines.size());
        assertEquals(List.of(ageGroup, idMatch), pipelines.get(0));
        assertEquals(List.of(activeGroup, idMatch), pipelines.get(1));
        assertEquals(List.of(collectionGroup, collectionMatch, collectionProjection), pipelines.get(2));
        assertEquals(List.of(collectionGroup, collectionMatch, collectionProjection), pipelines.get(3));
        assertEquals(List.of(dottedGroup, dottedMatch, dottedProjection), pipelines.get(4));
        assertEquals(List.of(dottedGroup, dottedMatch, dottedProjection), pipelines.get(5));
        assertEquals(List.of(ageGroup), pipelines.get(6));
        assertEquals(List.of(ageGroup, idMatch), pipelines.get(7));
        assertEquals(List.of(activeGroup, idMatch), pipelines.get(8));
        assertEquals(List.of(collectionGroup, collectionMatch, collectionProjection), pipelines.get(9));
        assertEquals(List.of(collectionGroup, collectionMatch, collectionProjection), pipelines.get(10));
        assertEquals(List.of(dottedGroup, dottedMatch, dottedProjection), pipelines.get(11));
        assertEquals(List.of(dottedGroup, dottedMatch, dottedProjection), pipelines.get(12));
    }

    // ---- Helpers and fixtures ----

    private static List<Object[]> acceptedBooleans() {
        return List.of(new Object[] { "", false }, new Object[] { "  ", false }, new Object[] { " Y ", true }, new Object[] { "TRUE", true },
                new Object[] { "n", false }, new Object[] { -1, false }, new Object[] { 1, true }, new Object[] { 0, false }, new Object[] { true, true },
                new Object[] { false, false });
    }

    private static List<Object> rejectedBooleans() {
        return List.of("yes", 2, 1L, 1.0d, Decimal128.parse("1"), "1.0", "2");
    }

    private static String describe(final Object value) {
        return value == null ? "null" : value.getClass().getSimpleName() + " '" + value + "'";
    }

    private static Document innerDocument() {
        return new Document("nums", Arrays.asList(1, 2)).append("day", UTC_MIDNIGHT)
                .append("data", new Binary(new byte[] { 1, 2 }))
                .append("child", new Document("vals", Arrays.asList(3, 4)));
    }

    private static void assertInner(final String label, final Inner inner) {
        assertAll(label, () -> assertEquals(Arrays.asList(1L, 2L), inner.getNums()),
                () -> assertEquals(Long.class, ((List<?>) inner.getNums()).get(0).getClass()), () -> assertEquals(LocalDate.of(2024, 3, 5), inner.getDay()),
                () -> assertArrayEquals(new byte[] { 1, 2 }, inner.getData()), () -> assertEquals(Arrays.asList(3L, 4L), inner.getChild().getVals()));
    }

    private static Document groupRow(final List<? extends Bson> pipeline, final Object key) {
        final Object id = ((Document) pipeline.get(0)).get("$group", Document.class).get("_id");
        return new Document("_id", id instanceof Document ? keyDocument((Document) id, key) : key);
    }

    private static Document keyDocument(final Document shape, final Object key) {
        final Document result = new Document();

        for (final Map.Entry<String, Object> entry : shape.entrySet()) {
            result.append(entry.getKey(),
                    entry.getValue() instanceof Document && !((Document) entry.getValue()).containsKey("$ifNull")
                            ? keyDocument((Document) entry.getValue(), key)
                            : key);
        }

        return result;
    }

    private static Document ifNull(final String fieldPath) {
        return new Document("$ifNull", Arrays.asList(fieldPath, null));
    }

    private static Document resultRow(final List<? extends Bson> pipeline, final Object key) {
        for (final Bson stage : pipeline) {
            final Document projection = ((Document) stage).get("$project", Document.class);

            if (projection != null) {
                if (projection.size() == 1 && projection.get("_id") instanceof String) {
                    return new Document("_id", key);
                }

                for (final String fieldName : projection.keySet()) {
                    if (!"_id".equals(fieldName)) {
                        return new Document(fieldName, key);
                    }
                }
            }
        }

        return new Document("_id", key);
    }

    public static class Child {
        private List<Long> vals;

        public List<Long> getVals() {
            return vals;
        }

        public void setVals(final List<Long> vals) {
            this.vals = vals;
        }
    }

    public static class Inner {
        private List<Long> nums;
        private LocalDate day;
        private byte[] data;
        private Child child;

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

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }

        public Child getChild() {
            return child;
        }

        public void setChild(final Child child) {
            this.child = child;
        }
    }

    @Entity
    public static class EntityMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    public static class IdBean {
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
