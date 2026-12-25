/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.io.Serializable;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import org.bson.BsonArray;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonInt32;
import org.bson.BsonJavaScript;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.function.ThrowingSupplier;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.BasicDBObject;
import com.mongodb.MongoException;
import com.mongodb.ServerAddress;
import com.mongodb.ServerCursor;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoIterable;
import com.mongodb.client.model.Projections;

/**
 * Tests for {@link MongoDBBase#readRow}, {@link MongoDBBase#toList}, {@link MongoDBBase#stream},
 * {@link MongoDBBase#closeCursor}, and cursor/projection lifecycle boundaries.
 */
class MongoDBBaseListAndStreamTest {

    private static final Object CURSOR_FAILURE = new Object();
    private static final OffsetDateTime UTC = OffsetDateTime.of(2023, 11, 14, 0, 30, 0, 0, ZoneOffset.UTC);
    private static final long MILLIS = UTC.toInstant().toEpochMilli();

    private final List<RecordingCursor<?>> opened = new ArrayList<>();

    /**
     * Warms up Mockito inline mocking before any test sets the thread's interrupt status.
     */
    @BeforeAll
    static void initializeMockitoBeforeAnyInterrupt() {
        mock(MongoIterable.class);
        mock(FindIterable.class);
        mock(MongoCollection.class);
        mock(AsyncExecutor.class);
    }

    // ---- readRow: positional, array, null-key, map & BsonValue rows ----

    @Test
    void rowConversionPreservesFieldOrderAndRequestedContainerTypes() {
        final Document row = new Document("first", "Ada").append("last", "Lovelace");
        final Object[] expected = { "Ada", "Lovelace" };
        assertArrayEquals(expected, MongoDBBase.readRow(row, null));
        assertArrayEquals(expected, MongoDBBase.readRow(row, Object[].class));
        assertArrayEquals(expected, MongoDBBase.readRow(row, String[].class));
        assertEquals(List.of("Ada", "Lovelace"), MongoDBBase.readRow(row, List.class));
        final LinkedHashMap<?, ?> copy = MongoDBBase.readRow(row, LinkedHashMap.class);
        assertEquals(new LinkedHashMap<>(row), copy);
        assertNotSame(row, copy);
        assertEquals(List.of("first", "last"), List.copyOf(copy.keySet()));
        assertArrayEquals(new String[] { "7" }, MongoDBBase.readRow(new Document("value", 7), String[].class));
    }

    @Test
    void nullRowsUsePrimitiveDefaultsOrNullReferences() {
        assertNull(MongoDBBase.readRow(null, null));
        assertNull(MongoDBBase.readRow(null, String.class));
        assertEquals(0, MongoDBBase.readRow(null, int.class));
    }

    @Test
    void readRowNullKeyAndIdReadsTheNullKeyedValue() {
        assertEquals(5, MongoDBBase.readRow(nullKeyed(5, "_id", 1), Integer.class));
        assertEquals(7, MongoDBBase.readRow(new Document("_id", 7), Integer.class));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(nullKeyed(5, "a", 6), Integer.class));
        assertTrue(e.getMessage().contains("multiple non-_id fields"), e.getMessage());
    }

    @Test
    @ResourceLock(Resources.TIME_ZONE)
    void readRowDateIntoZonedOrLocalDateArrayRowConvertsEachFieldInUtc() {
        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final Document row = new Document("t", date).append("u", date);

            assertAll(
                    () -> assertArrayEquals(new ZonedDateTime[] { UTC.toZonedDateTime(), UTC.toZonedDateTime() },
                            MongoDBBase.readRow(row, ZonedDateTime[].class)),
                    () -> assertArrayEquals(new LocalDate[] { LocalDate.of(2023, 11, 14), LocalDate.of(2023, 11, 14) },
                            MongoDBBase.readRow(row, LocalDate[].class)),
                    () -> assertArrayEquals(new OffsetDateTime[] { UTC, UTC }, MongoDBBase.readRow(row, OffsetDateTime[].class)));
        });
    }

    @Test
    void readRowValuesIntoTypedArrayRowsConvertToComponentType() {
        final Document longs = new Document("a", 1).append("b", 2L);
        longs.put("c", null);
        final Child[] children = MongoDBBase.readRow(new Document("c", new Document("data", new Binary(new byte[] { 1, 2 }))), Child[].class);
        final Long[] read = MongoDBBase.readRow(longs, Long[].class);

        assertAll(() -> assertArrayEquals(new Long[] { 1L, 2L, null }, read), () -> assertInstanceOf(Long.class, read[0]),
                () -> assertArrayEquals(new byte[] { 1, 2 }, children[0].getData()));
    }

    @Test
    @ResourceLock(Resources.TIME_ZONE)
    void readRowSingleArrayFieldIntoArrayRowStaysPositional() {
        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final Document row = new Document("t", List.of(date));
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(row, ZonedDateTime[].class));

            assertAll(() -> assertTrue(e.getMessage().contains("Field (t, ") && e.getMessage().contains("positional"), e.getMessage()),
                    () -> assertArrayEquals(new Object[] { List.of(date) }, MongoDBBase.readRow(row, Object[].class)),
                    () -> assertArrayEquals(new List<?>[] { List.of(date) }, MongoDBBase.readRow(row, List[].class)),
                    () -> assertArrayEquals(new ZonedDateTime[] { UTC.toZonedDateTime() },
                            MongoDBBase.toList(iterable(List.of(row)), ZonedDateTime[].class).get(0)));
        });
    }

    @Test
    void readRowUnparsablePositionalValueIsRejectedNamingTheField() {
        final ObjectId id = new ObjectId("65530f000000000000000001");
        final Document beanRow = new Document("_id", id).append("c", new Document("data", new Binary(new byte[] { 1 })));
        final IllegalArgumentException bean = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(beanRow, Child[].class));
        final IllegalArgumentException map = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("c", 5), Map[].class));
        final Child[] projected = MongoDBBase.readRow(new Document("c", new Document("data", new Binary(new byte[] { 1 }))), Child[].class);

        assertAll(() -> assertTrue(bean.getMessage().contains("Field (_id, 65530f000000000000000001)"), bean.getMessage()),
                () -> assertTrue(map.getMessage().contains("Field (c, 5)"), map.getMessage()),
                () -> assertArrayEquals(new byte[] { 1 }, projected[0].getData()));
    }

    @Test
    void mapRowsConvertKeysBeforeTheTargetComparatorSeesThem() {
        final Document fields = new Document("1", 7).append("2", 8);
        final Map<Long, Long> expected = Map.of(1L, 7L, 2L, 8L);
        assertEquals(expected, MongoDBBase.readRow(fields, NumericKeyMap.class));
        assertEquals(List.of(expected), MongoDBBase.toList(iterable(List.of(fields)), NumericKeyMap.class));
        assertEquals(new Document("1", 7).append("2", 8), fields);
    }

    @Test
    void mapRowsNeverDropAFieldThatCollidesInTheTarget() {
        final Document fields = new Document("x", 1).append("X", 2);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(fields, IgnoreCaseMap.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(fields)), IgnoreCaseMap.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("1", 1).append("01", 2), NumericKeyMap.class));
    }

    @SuppressWarnings("unchecked")
    @Test
    void bsonValueRowTypesAreReadFromTheSoleFieldNotAsBeans() {
        final Binary binary = new Binary(new byte[] { 1, 2 });
        final Code code = new Code("function() {}");
        final Symbol symbol = new Symbol("sym");
        final BsonRegularExpression regex = new BsonRegularExpression("a+", "i");
        final MongoIterable<Document> codes = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(codes, Arrays.asList(new Document("_id", 1).append("c", code), new Document("_id", 2).append("c", code)));
        final MongoCursor<Document> cursor = mock(MongoCursor.class);
        when(cursor.hasNext()).thenReturn(true, false);
        when(cursor.next()).thenReturn(new Document("_id", 1).append("b", binary));

        assertAll(() -> assertSame(binary, MongoDBBase.readRow(new Document("_id", 1).append("b", binary), Binary.class)),
                () -> assertSame(code, MongoDBBase.readRow(new Document("_id", 1).append("c", code), Code.class)),
                () -> assertSame(symbol, MongoDBBase.readRow(new Document("s", symbol), Symbol.class)),
                () -> assertSame(regex, MongoDBBase.readRow(new Document("r", regex), BsonRegularExpression.class)),
                () -> assertEquals(Arrays.asList(code, code), MongoDBBase.toList(codes, Code.class)),
                () -> assertSame(binary, MongoDBBase.stream(cursor, Binary.class).first().orElseThrow()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("b", binary).append("c", code), Binary.class)));
    }

    @SuppressWarnings("unchecked")
    @Test
    void bsonValueRowTypesKeepNullRowsAndCoverSubclassesAndBsonValue() {
        final Code code = new Code("x");
        final CodeWithScope withScope = new CodeWithScope("f", new Document("a", 1));
        final MongoIterable<Object> withNulls = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(withNulls, Arrays.asList(null, new Document("_id", 1).append("c", code), null));

        assertAll(() -> assertNull(MongoDBBase.readRow(null, Code.class)), () -> assertNull(MongoDBBase.readRow(new Document(), Code.class)),
                () -> assertSame(withScope, MongoDBBase.readRow(new Document("c", withScope), CodeWithScope.class)),
                () -> assertEquals(new BsonInt32(3), MongoDBBase.readRow(new Document("v", new BsonInt32(3)), BsonValue.class)),
                () -> assertEquals(Arrays.asList(null, code, null), MongoDBBase.toList(withNulls, Code.class)));
    }

    // ---- toList: scalar, map, bean, mixed & failure contracts ----

    @Test
    void toListNullKeyedRowsHandleSingleMultipleAndInconsistentFields() {
        assertEquals(List.of(5, 8), MongoDBBase.toList(iterable(List.of(nullKeyed(5, "_id", 1), nullKeyed(8, "_id", 2))), Integer.class));

        final IllegalArgumentException multi = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toList(iterable(List.of(nullKeyed(5, "a", 6))), Integer.class));
        assertTrue(multi.getMessage().contains("multiple non-_id fields"), multi.getMessage());

        final IllegalArgumentException inconsistent = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toList(iterable(List.of(nullKeyed(5, "_id", 1), new Document("_id", 2).append("a", 6))), Integer.class));
        assertTrue(inconsistent.getMessage().contains("inconsistent scalar fields"), inconsistent.getMessage());
    }

    @Test
    void toListScalarValidationAndConversionCases() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(new Document("a", 1).append("b", 2))), Integer.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(new Document("a", 1), new Document("b", 2))), Integer.class));
        assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toList(iterable(List.of(new Document("value", 1), new Document("a", 1).append("b", 2).append("c", 3))), Integer.class));
        assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toList(iterable(List.of(new Document("a", 1).append("b", 2).append("c", 3))), Integer.class));

        final byte[] first = { 1, 2 };
        final byte[] second = { 3, 4, 5 };
        assertEquals(Arrays.asList(ByteBuffer.wrap(first), ByteBuffer.wrap(second)),
                MongoDBBase.toList(iterable(List.of(new Document("value", first), new Document("value", new Binary(second)))), ByteBuffer.class));

        assertEquals(Arrays.asList(1L, null, 2L, 3L), MongoDBBase.toList(iterable(Arrays.asList(1, null, 2L, "3")), Long.class));
        final List<ByteBuffer> buffers = MongoDBBase.toList(iterable(List.of(new Binary(new byte[] { 1, 2 }))), ByteBuffer.class);
        assertEquals(1, buffers.size());
        assertArrayEquals(new byte[] { 1, 2 }, buffers.get(0).array());

        assertEquals(List.of(10L, 20L), MongoDBBase.toList(iterable(List.of(new Document("v", 10), new Document("v", 20))), Long.class));

        final List<Long> mixedNumbers = MongoDBBase.toList(iterable(Arrays.asList(new Document("v", 1L), new Document("v", 2), new Document("v", null))),
                Long.class);
        assertEquals(Arrays.asList(1L, 2L, null), mixedNumbers);
        assertEquals(Long.class, mixedNumbers.get(1).getClass());

        final Document idOnly = new Document("_id", new ObjectId());
        final Document withName = new Document("_id", new ObjectId()).append("name", "alice");
        assertEquals(Arrays.asList(null, "alice"), MongoDBBase.toList(iterable(List.of(idOnly, withName)), String.class));

        final List<Long> scalarConverted = MongoDBBase.toList(iterable(Arrays.asList(1L, null, 2)), Long.class);
        assertEquals(Arrays.asList(1L, null, 2L), scalarConverted);
        assertEquals(Long.class, scalarConverted.get(2).getClass());

        final List<Object> sameType = Arrays.asList(1_000_001L, null, 2_000_002L);
        final List<Long> asIs = MongoDBBase.toList(iterable(sameType), Long.class);
        assertEquals(sameType, asIs);
        assertSame(sameType.get(0), asIs.get(0));
        assertSame(sameType.get(2), asIs.get(2));

        final Row bean = new Row();
        bean.setName("x");
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(bean)), Long.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(List.of(1, 2))), Long.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(1)), Object[].class));

        assertTrue(MongoDBBase.toList(iterable(List.of()), String.class).isEmpty());
        assertEquals(1, MongoDBBase.toList(iterable(List.of(new Document("a", 1))), Document.class).size());
        assertEquals(2, MongoDBBase.toList(iterable(List.of(new Document("id", 1), new Document("id", 2))), Map.class).size());
        assertEquals(List.of("alice", "bob"), MongoDBBase.toList(iterable(List.of(new Document("name", "alice"), new Document("name", "bob"))), String.class));
    }

    @Test
    void toListCopiesMapEntriesWhenConcreteMapTypeDiffersAndMapsNonDocumentMapRowsToEntity() {
        final Map<String, Object> mapRow = new LinkedHashMap<>();
        mapRow.put("name", "alice");
        mapRow.put("age", 31);
        final List<Document> docs = MongoDBBase.toList(iterable(List.of(mapRow)), Document.class);
        assertEquals(1, docs.size());
        assertEquals("alice", docs.get(0).getString("name"));
        assertEquals(31, docs.get(0).getInteger("age"));

        final Map<String, Object> entityMap = new LinkedHashMap<>();
        entityMap.put("_id", new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX));
        entityMap.put("name", "alice");
        final List<Row> entities = MongoDBBase.toList(iterable(Arrays.asList(entityMap, null, new BasicDBObject("name", "bob"))), Row.class);

        assertEquals(3, entities.size());
        assertEquals(MongoDBBaseTestFixtures.SAMPLE_OID_HEX, entities.get(0).getId());
        assertEquals("alice", entities.get(0).getName());
        assertNull(entities.get(1));
        assertEquals("bob", entities.get(2).getName());
        assertNull(entities.get(2).getId());
        assertTrue(entityMap.containsKey("_id"));
    }

    @Test
    void scalarProjectionsReadEachRowsOwnKeyAndKeepNullRowsDistinctFromMissingFields() {
        final Map<String, Object> first = new IdentityHashMap<>();
        final Map<String, Object> second = new IdentityHashMap<>();
        first.put(new String("value"), 7);
        second.put(new String("value"), 8L);
        assertEquals(List.of(7L, 8L), MongoDBBase.toList(iterable(List.of(first, second)), Long.class));

        first.clear();
        first.put(new String("_id"), 4L);
        assertEquals(List.of(4, 5), MongoDBBase.toList(iterable(List.of(first, Map.of("_id", 5))), int.class));
        final List<?> rows = Arrays.asList(null, first, new Document(), second, first);
        assertEquals(Arrays.asList(null, 0, 0, 8, 0), MongoDBBase.toList(iterable(rows), int.class));
        assertEquals(Arrays.asList(7, null), MongoDBBase.toList(iterable(List.of(new Document(null, 7), Map.of("_id", 5))), Integer.class));
    }

    @Test
    void duplicateIdentityMapKeysAreRejectedBeforeSelectingAnArbitraryIdentifier() {
        final Map<String, Object> row = new IdentityHashMap<>();
        row.put(new String("_id"), "first");
        row.put(new String("_id"), "second");

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(row)), String.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(row)), AnnotatedRow.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(row), Map.class));
    }

    @Test
    void scalarProjectionLeavesSourceFieldOrderAlone() {
        final var row = new LinkedHashMap<String, Object>(8, 0.75f, true);
        row.put("v", 42);
        row.put("_id", 1);
        final List<String> originalNames = List.copyOf(row.keySet());
        for (final Map<String, Object> fields : List.of(row, Collections.unmodifiableMap(row))) {
            assertEquals(List.of(42L), MongoDBBase.toList(iterable(List.of(fields)), Long.class));
            assertEquals(originalNames, List.copyOf(row.keySet()));
        }
    }

    @Test
    void scalarListsUseIdsWhenNoProjectedValueExistsAndPreserveNullRows() {
        final List<?> rows = Arrays.asList(null, new Document("_id", 1), new Document("_id", 2L));
        assertEquals(Arrays.asList(null, 1L, 2L), MongoDBBase.toList(iterable(rows), Long.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(new Document("value", 1), 2)), Long.class));
    }

    @Test
    void documentAndMapRowsConvertToBeansAndConcreteMapsInEitherOrder() {
        final ObjectId id = new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);
        final Document document = new Document("_id", id).append("name", "document");
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("_id", id);
        map.put("name", "map");
        final BasicDBObject legacyDocument = new BasicDBObject("_id", id).append("name", "legacy");

        for (final List<?> rows : List.of(Arrays.asList(document, null, map, legacyDocument), Arrays.asList(map, null, legacyDocument, document))) {
            final List<Row> converted = MongoDBBase.toList(iterable(rows), Row.class);

            assertEquals(4, converted.size());
            assertNull(converted.get(1));
            for (final int index : new int[] { 0, 2, 3 }) {
                assertEquals(id.toHexString(), converted.get(index).getId());
                assertEquals(((Map<?, ?>) rows.get(index)).get("name"), converted.get(index).getName());
            }
        }

        assertSame(id, document.get("_id"));
        assertSame(id, map.get("_id"));
        assertSame(id, legacyDocument.get("_id"));

        final Document d2 = new Document("name", "document");
        final Map<String, Object> m2 = Map.of("name", "map");
        for (final List<?> rows : List.of(Arrays.asList(d2, null, m2), Arrays.asList(m2, null, d2))) {
            final List<TreeMap> converted = MongoDBBase.toList(iterable(rows), TreeMap.class);
            assertEquals(rows.size(), converted.size());
            assertEquals(TreeMap.class, converted.get(0).getClass());
            assertEquals(((Map<?, ?>) rows.get(0)).get("name"), converted.get(0).get("name"));
            assertNull(converted.get(1));
            assertEquals(TreeMap.class, converted.get(2).getClass());
            assertEquals(((Map<?, ?>) rows.get(2)).get("name"), converted.get(2).get("name"));
        }
    }

    @Test
    void documentRowsUseCapacityAwareAndFirstRowMapFactories() {
        final Document first = new Document("name", "first").append("count", 2);
        final Document second = new Document("name", "second");

        final List<CapacityMap> converted = MongoDBBase.toList(iterable(Arrays.asList(first, null, second)), CapacityMap.class);
        assertEquals(new LinkedHashMap<>(first), converted.get(0));
        assertEquals(2, converted.get(0).expectedSize);
        assertNull(converted.get(1));
        assertEquals(new LinkedHashMap<>(second), converted.get(2));
        assertEquals(1, converted.get(2).expectedSize);

        final Row bean = new Row();
        bean.setId("bean-id");
        bean.setName("bean");
        final Map<String, Object> map = Map.of("name", "map");

        final List<CapacityMap> sized = MongoDBBase.toList(iterable(Arrays.asList(first, map, bean)), CapacityMap.class);
        assertEquals(List.of(2, 1), List.of(sized.get(0).expectedSize, sized.get(1).expectedSize));
        assertEquals(new LinkedHashMap<>(map), sized.get(1));
        assertEquals(Map.of("id", "bean-id", "name", "bean"), sized.get(2));

        for (final Map.Entry<List<?>, String> example : List.<Map.Entry<List<?>, String>> of(Map.entry(Arrays.asList(first, map, bean), "sized"),
                Map.entry(Arrays.asList(map, first), "supplied"), Map.entry(Arrays.asList(bean, first, map), "supplied"))) {
            for (final TrackingMap row : MongoDBBase.toList(iterable(example.getKey()), TrackingMap.class)) {
                assertEquals(example.getValue(), row.creator);
            }
        }

        final TrackingMap kept = new TrackingMap(4);
        kept.put("name", "kept");
        final Document doc = new Document("name", "document");
        final List<TrackingMap> supplied = MongoDBBase.toList(iterable(Arrays.asList(null, kept, doc)), TrackingMap.class);
        final List<TrackingMap> sizedLeadingNull = MongoDBBase.toList(iterable(Arrays.asList(null, doc, kept)), TrackingMap.class);

        assertAll(() -> assertNull(supplied.get(0)), () -> assertEquals("supplied", supplied.get(1).creator),
                () -> assertEquals("supplied", supplied.get(2).creator), () -> assertEquals(new LinkedHashMap<>(kept), supplied.get(1)),
                () -> assertNotSame(kept, supplied.get(1)), () -> assertEquals(new LinkedHashMap<>(doc), supplied.get(2)),
                () -> assertNull(sizedLeadingNull.get(0)), () -> assertEquals("sized", sizedLeadingNull.get(1).creator),
                () -> assertEquals("sized", sizedLeadingNull.get(2).creator), () -> assertEquals(new LinkedHashMap<>(kept), sizedLeadingNull.get(2)));
    }

    @Test
    void mixedDocumentMapAndBeanRowsConvertWithLeadingNullsAndMapKeysUseIdentifierSemantics() {
        final Row bean = new Row();
        bean.setId("bean-id");
        bean.setName("bean");
        final Document document = new Document("id", "document-id").append("name", "document");
        final Map<String, Object> map = Map.of("id", "map-id", "name", "map");

        for (final List<?> rows : List.of(Arrays.asList(null, document, map, bean), Arrays.asList(null, bean, map, document))) {
            final List<Row> beans = MongoDBBase.toList(iterable(rows), Row.class);
            final List<TreeMap> maps = MongoDBBase.toList(iterable(rows), TreeMap.class);
            assertNull(beans.get(0));
            assertNull(maps.get(0));
            assertEquals(4, beans.size());
            assertEquals(4, maps.size());

            for (int i = 1; i < rows.size(); i++) {
                final Object source = rows.get(i);
                final String expectedId = source == bean ? bean.getId() : (String) ((Map<?, ?>) source).get("id");
                final String expectedName = source == bean ? bean.getName() : (String) ((Map<?, ?>) source).get("name");
                assertEquals(expectedId, beans.get(i).getId());
                assertEquals(expectedName, beans.get(i).getName());
                assertEquals(Map.of("id", expectedId, "name", expectedName), maps.get(i));
            }
        }

        final ObjectId id = new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);
        final Map<String, Object> identity = new IdentityHashMap<>();
        final String idField = new String("_id");
        identity.put(idField, id);
        final AnnotatedRow fromIdentity = MongoDBBase.toList(iterable(List.of(identity)), AnnotatedRow.class).get(0);
        assertEquals(id.toHexString(), fromIdentity.getKey());
        assertSame(id, identity.get(idField));
        assertEquals(1, identity.size());

        final Map<String, Object> caseInsensitive = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        caseInsensitive.put("_ID", id);
        caseInsensitive.put("key", "own-key");
        final AnnotatedRow fromCaseInsensitive = MongoDBBase.toList(iterable(List.of(caseInsensitive)), AnnotatedRow.class).get(0);
        assertEquals("own-key", fromCaseInsensitive.getKey());
        assertSame(id, caseInsensitive.get("_ID"));
        assertEquals(2, caseInsensitive.size());
    }

    @Test
    void mapsAnExistingBeanAndADocumentIntoTheSameRowType() {
        final SourceBean bean = new SourceBean();
        bean.setName("Ada");
        assertEquals(List.of(new ViewRecord("Ada"), new ViewRecord("Bob")),
                MongoDBBase.toList(iterable(List.of(bean, new Document("name", "Bob"))), ViewRecord.class));
    }

    @Test
    @SuppressWarnings("rawtypes")
    void toListPreservesSubtypeAndDocumentIdentityOnMixedIterables() {
        final AdminUser admin = new AdminUser("alice", "super");
        final Document plainDoc = new Document("name", "bob");
        final List<BaseUser> users = MongoDBBase.toList(iterable(List.of(admin, plainDoc)), BaseUser.class);
        assertEquals(2, users.size());
        assertSame(admin, users.get(0));
        assertEquals("super", ((AdminUser) users.get(0)).getRole());
        assertEquals("bob", users.get(1).getName());

        final Document rawDoc = new Document("name", "first");
        final List<Map> maps = MongoDBBase.toList(iterable(List.of(rawDoc, new BaseUser("second"))), Map.class);
        assertEquals(2, maps.size());
        assertEquals(Map.of("name", "first"), maps.get(0));
        assertEquals("second", maps.get(1).get("name"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void toListStreamsMixedRowsInOrderAndClosesCursor() {
        final MongoIterable<Object> iterable = mock(MongoIterable.class);
        final Row bean = new Row();
        bean.setName("c");
        final ObjectId id = new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);
        final List<MongoIterableStubs.ListCursor<?>> cursors = MongoIterableStubs.stubRows(iterable,
                Arrays.asList(new Document("_id", id).append("name", "a"), null, new BasicDBObject("name", "b"), bean, new Document("name", "d")));

        final List<Row> result = MongoDBBase.toList(iterable, Row.class);

        assertAll(() -> assertEquals(5, result.size()), () -> assertEquals(id.toHexString(), result.get(0).getId()),
                () -> assertEquals("a", result.get(0).getName()), () -> assertNull(result.get(1)), () -> assertEquals("b", result.get(2).getName()),
                () -> assertEquals("c", result.get(3).getName()), () -> assertEquals("d", result.get(4).getName()), () -> assertEquals(1, cursors.size()),
                () -> assertTrue(cursors.get(0).isClosed()), () -> assertEquals(5, cursors.get(0).rowsRead()), () -> verify(iterable, never()).into(any()));
    }

    @Test
    @SuppressWarnings("unchecked")
    void toListKeepsNullRowsEmptyResultsAndMutableLists() {
        final MongoIterable<Object> iterable = mock(MongoIterable.class);

        assertAll(() -> {
            final List<MongoIterableStubs.ListCursor<?>> cursors = MongoIterableStubs.stubRows(iterable, Collections.emptyList());
            final List<String> empty = MongoDBBase.toList(iterable, String.class);
            assertTrue(empty.isEmpty());
            empty.add("mutable");
            assertTrue(cursors.get(0).isClosed());
        }, () -> {
            MongoIterableStubs.stubRows(iterable, Arrays.asList(null, null));
            final List<String> allNull = MongoDBBase.toList(iterable, String.class);
            assertEquals(Arrays.asList(null, null), allNull);
            allNull.add("mutable");
        }, () -> {
            MongoIterableStubs.stubRows(iterable, Arrays.asList(new Document("_id", 1), null, new Document("_id", 2).append("a", "x"), new Document("_id", 3)));
            assertEquals(Arrays.asList(null, null, "x", null), MongoDBBase.toList(iterable, String.class));
        }, () -> {
            MongoIterableStubs.stubRows(iterable, Arrays.asList(new Document("_id", 7), null, new Document("_id", 8)));
            assertEquals(Arrays.asList("7", null, "8"), MongoDBBase.toList(iterable, String.class));
        }, () -> {
            MongoIterableStubs.stubRows(iterable, Arrays.asList(null, new Document("name", "a"), null));
            final List<Row> beans = MongoDBBase.toList(iterable, Row.class);
            assertEquals(3, beans.size());
            assertNull(beans.get(0));
            assertEquals("a", beans.get(1).getName());
            assertNull(beans.get(2));
        }, () -> {
            MongoIterableStubs.stubRows(iterable, Arrays.asList(null, new Document("a", 1)));
            final List<HashMap> maps = MongoDBBase.toList(iterable, HashMap.class);
            assertEquals(Arrays.asList(null, new HashMap<>(Map.of("a", 1))), maps);
            assertEquals(HashMap.class, maps.get(1).getClass());
            maps.add(null);
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void allNullIterablePreservesResultCardinality() {
        final MongoIterable<Object> iterable = (MongoIterable<Object>) Proxy.newProxyInstance(MongoIterable.class.getClassLoader(),
                new Class<?>[] { MongoIterable.class }, (proxy, method, args) -> {
                    if ("into".equals(method.getName())) {
                        ((Collection<Object>) args[0]).addAll(Arrays.asList(null, null));
                        return args[0];
                    }
                    if ("iterator".equals(method.getName()) || "cursor".equals(method.getName())) {
                        return new MongoIterableStubs.ListCursor<>(Arrays.asList(null, null));
                    }
                    throw new UnsupportedOperationException(method.getName());
                });

        assertEquals(Arrays.asList(null, null), MongoDBBase.toList(iterable, String.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void toListConvertsRowsKeptBeforeTheFirstRowNeedingConversion() {
        final MongoIterable<Object> iterable = mock(MongoIterable.class);
        final HashMap<String, Object> hashMap = new HashMap<>(Map.of("name", "bob"));

        assertAll(() -> {
            MongoIterableStubs.stubRows(iterable, Arrays.asList(1_000_001L, null, 2, 3_000_003L));
            final List<Long> longs = MongoDBBase.toList(iterable, Long.class);
            assertEquals(Arrays.asList(1_000_001L, null, 2L, 3_000_003L), longs);
            assertEquals(Long.class, longs.get(2).getClass());
        }, () -> {
            MongoIterableStubs.stubRows(iterable, Arrays.asList(hashMap, null, new Document("a", 1)));
            final List<HashMap> maps = MongoDBBase.toList(iterable, HashMap.class);
            assertEquals(Arrays.asList(hashMap, null, new HashMap<>(Map.of("a", 1))), maps);
            assertNotSame(hashMap, maps.get(0));
            assertEquals(HashMap.class, maps.get(2).getClass());
        }, () -> {
            MongoIterableStubs.stubRows(iterable, Arrays.asList(1, new Document("a", 1)));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable, Integer.class));
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void toListConversionFailureClosesCursorAndKeepsFetchThenConvertPrecedence() {
        final MongoIterable<Object> iterable = mock(MongoIterable.class);

        assertAll(() -> {
            final List<MongoIterableStubs.ListCursor<?>> cursors = MongoIterableStubs.stubRows(iterable,
                    Arrays.asList(new Document("a", "x"), new Document("a", 1), new Document("a", 2)));
            assertThrows(NumberFormatException.class, () -> MongoDBBase.toList(iterable, Integer.class));
            assertTrue(cursors.get(0).isClosed());
            assertEquals(3, cursors.get(0).rowsRead());
        }, () -> {
            final List<MongoIterableStubs.ListCursor<?>> cursors = MongoIterableStubs.stubRows(iterable, Arrays.asList(new Document("name", "x"), "str"));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable, Row.class));
            assertTrue(cursors.get(0).isClosed());
        }, () -> {
            final List<MongoIterableStubs.ListCursor<?>> cursors = MongoIterableStubs.stubRows(iterable,
                    Arrays.asList(new Document("a", "x"), MongoIterableStubs.CURSOR_FAILURE));
            assertThrows(MongoException.class, () -> MongoDBBase.toList(iterable, Integer.class));
            assertTrue(cursors.get(0).isClosed());
        }, () -> {
            MongoIterableStubs.stubRows(iterable, Arrays.asList(new Document("a", "x"), new Document("b", 1)));
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable, Integer.class));
            assertTrue(e.getMessage().contains("inconsistent scalar fields 'a' and 'b'"), e.getMessage());
        }, () -> {
            final List<MongoIterableStubs.ListCursor<?>> cursors = MongoIterableStubs.stubRows(iterable,
                    Arrays.asList(new Document("a", 1), MongoIterableStubs.CURSOR_FAILURE));
            assertThrows(MongoException.class, () -> MongoDBBase.toList(iterable, HashMap.class));
            assertTrue(cursors.get(0).isClosed());
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void aProjectedFieldFailureStillDrainsAndClosesTheCursor() {
        final MongoIterable<Object> source = mock(MongoIterable.class);
        final var failed = new FailingField("value");
        final var completed = MongoIterableStubs.stubRows(source, List.of(failed, Map.of("value", 2)));
        assertSame(failed.failure, assertThrows(IllegalStateException.class, () -> MongoDBBase.toList(source, Long.class)));
        assertEquals(2, completed.getFirst().rowsRead());
        assertTrue(completed.getFirst().isClosed());

        final var invalid = MongoIterableStubs.stubRows(source, List.of(failed, Map.of("other", 3)));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(source, Long.class));
        assertTrue(invalid.getFirst().isClosed());

        final var broken = MongoIterableStubs.stubRows(source, List.of(failed, MongoIterableStubs.CURSOR_FAILURE));
        assertThrows(MongoException.class, () -> MongoDBBase.toList(source, Long.class));
        assertTrue(broken.getFirst().isClosed());
    }

    @Test
    void anUnusedIdCannotRejectTheProjectionSelectedByALaterRow() {
        final FailingField id = new FailingField("_id");
        final Document value = new Document("value", 2);
        assertEquals(List.of(0, 2), MongoDBBase.toList(iterable(List.of(id, value)), int.class));
        assertEquals(List.of(2, 0), MongoDBBase.toList(iterable(List.of(value, id)), int.class));
        assertSame(id.failure, assertThrows(IllegalStateException.class, () -> MongoDBBase.toList(iterable(List.of(id)), int.class)));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.toList(iterable(List.of(new Document("_id", "bad"), id)), int.class));
    }

    @Test
    void toListBsonValueAndSingleValueRowsRequestedAsMapOrBeanAreRejected() {
        final List<Object> bsonValues = List.of(new Binary(new byte[] { 1 }), new BsonString("x"), new Code("f()"), new Symbol("s"), new BsonJavaScript("g()"));
        final List<Class<?>> targets = List.of(Map.class, LinkedHashMap.class, BsonDocument.class, NameAgeRow.class, CodeRow.class);

        for (final Object value : bsonValues) {
            for (final Class<?> target : targets) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(value)), target),
                        value + " as " + target.getSimpleName());
                assertTrue(e.getMessage().startsWith("Cannot convert document"), e.getMessage());
            }

            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(new Document("name", "a"), value)), NameAgeRow.class));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(new Document("name", "a"), value)), Map.class));
        }

        final IllegalArgumentException intErr = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(5)), NameAgeRow.class));
        assertTrue(intErr.getMessage().startsWith("Cannot convert document of class java.lang.Integer"), intErr.getMessage());

        final List<Object> singleValues = List.of(ByteBuffer.wrap(new byte[] { 1, 2 }), TimeZone.getTimeZone("UTC"), new GregorianCalendar(2020, 0, 1),
                Holder.of("x"));
        for (final Object value : singleValues) {
            for (final Class<?> target : List.of(Map.class, LinkedHashMap.class, BsonDocument.class, NameAgeRow.class)) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(value)), target),
                        value.getClass() + " as " + target.getSimpleName());
                assertTrue(e.getMessage().startsWith("Cannot convert document of class "), e.getMessage());
            }

            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(new Document("name", "a"), value)), Map.class));
        }

        final NameAgeRow bean = new NameAgeRow();
        bean.setName("b");
        bean.setAge(3);
        final List<NameAgeRow> rows = MongoDBBase.toList(iterable(Arrays.asList(new Document("name", "a"), null, Map.of("name", "m", "age", 2), bean)),
                NameAgeRow.class);
        assertEquals(4, rows.size());
        assertEquals("a", rows.get(0).getName());
        assertNull(rows.get(1));
        assertEquals(2, rows.get(2).getAge());
        assertEquals("b", rows.get(3).getName());

        final List<LinkedHashMap> maps = MongoDBBase.toList(iterable(List.of(new Document("a", 1), bean)), LinkedHashMap.class);
        assertEquals(Map.of("a", 1), maps.get(0));
        assertEquals(Map.of("name", "b", "age", 3), maps.get(1));
    }

    @Test
    void toListBeanAndRecordRowsStillConvert() {
        final Row bean = new Row();
        bean.setId("abc");
        final AtomicBoolean flag = new AtomicBoolean(true);

        assertAll(() -> assertEquals(List.of(Map.of("name", "r", "qty", 1)), MongoDBBase.toList(iterable(List.of(new SimpleRecord("r", 1))), Map.class)),
                () -> assertEquals("abc", ((Map<?, ?>) MongoDBBase.toList(iterable(List.of(bean)), Map.class).get(0)).get("id")),
                () -> assertEquals(flag, MongoDBBase.extractData(List.of("v"), iterable(List.of(flag)), Map.class).getColumn("v").get(0)));
    }

    @Test
    void toListRejectionMessageDoesNotCallRowToString() {
        final Object throwing = new Object() {
            @Override
            public String toString() {
                throw new IllegalStateException("toString failed");
            }
        };
        final List<Object> first = new ArrayList<>();
        final List<Object> second = new ArrayList<>();
        first.add(second);
        second.add(first);

        final IllegalArgumentException e1 = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(throwing)), Map.class));
        final IllegalArgumentException e2 = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(first)), Map.class));
        final IllegalArgumentException e3 = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(List.of(first)), NameAgeRow.class));

        assertAll(
                () -> assertTrue(
                        e1.getMessage().contains(throwing.getClass().getName().replace('$', '.')) || e1.getMessage().contains("MongoDBBaseListAndStreamTest"),
                        e1.getMessage()),
                () -> assertEquals("Cannot convert document of class java.util.ArrayList to class: java.util.Map", e2.getMessage()),
                () -> assertTrue(e3.getMessage().endsWith("MongoDBBaseListAndStreamTest.NameAgeRow"), e3.getMessage()),
                () -> assertFalse(e2.getMessage().contains("[[")), () -> assertInstanceOf(IllegalArgumentException.class, e1));
    }

    @Test
    void toListNamesTheRowThatIsNotOfTheRequestedType() {
        final Code code = new Code("f()");
        final Binary binary = new Binary(new byte[] { 1 });

        assertAll(
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(Arrays.asList(code, new Document("f", 1))), Code.class))
                                .getMessage()
                                .startsWith("Cannot convert document: Document{{f=1}} to class: ")),
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable(Arrays.asList(code, binary)), Code.class)).getMessage()
                                .startsWith("Cannot convert document: " + binary + " to class: ")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toList(iterable(Arrays.asList(new ArrayList<>(Arrays.asList(1)), new Document("g", 2))), List.class)).getMessage()
                                .startsWith("Cannot convert document: Document{{g=2}} to class: ")));
    }

    @Test
    void abstractMapTargetKeepsTheFactoryFailureAndScalarMapValidationStopsAtFirstNonMap() {
        final IllegalArgumentException abstractEx = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toList(iterable(List.of(new Document("a", 1))), AbstractCustomMap.class));
        assertEquals("Not able to create instance for abstract Map: " + AbstractCustomMap.class, abstractEx.getMessage());

        final IllegalArgumentException scalarEx = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toList(iterable(List.of(new Document("n", 1), "text", new Object())), Serializable.class));
        assertEquals("Cannot convert document: text to class: " + ClassUtil.getCanonicalClassName(Serializable.class), scalarEx.getMessage());
    }

    @Test
    @SuppressWarnings("unchecked")
    void toListReadsArrayOrCollectionRowTypeFromSoleFieldUnlikeStream() {
        final Document single = new Document("_id", 7).append("tags", Arrays.asList("x", "y"));
        final Document multi = new Document("_id", 7).append("a", 1);
        final MongoCursor<Document> cursor = mock(MongoCursor.class);
        when(cursor.hasNext()).thenReturn(true, false);
        when(cursor.next()).thenReturn(multi);

        assertAll(() -> assertArrayEquals(new String[] { "x", "y" }, MongoDBBase.toList(iterable(List.of(single)), String[].class).get(0)),
                () -> assertEquals(Arrays.asList("x", "y"), MongoDBBase.toList(iterable(List.of(single)), List.class).get(0)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toList(iterable(List.of(new Document("_id", 7).append("a", 1).append("b", 2))), Object[].class)),
                () -> assertArrayEquals(new Object[] { 7, 1 }, MongoDBBase.stream(cursor, Object[].class).first().orElseThrow()));
    }

    // ---- stream & closeCursor ----

    @Test
    @SuppressWarnings("unchecked")
    void streamBasicOverloadsAndDocumentHoldingRowTypes() {
        final MongoCursor<Document> cursor = mock(MongoCursor.class);
        final FindIterable<Document> findIterable = mock(FindIterable.class);
        when(findIterable.iterator()).thenReturn(cursor);

        try (Stream<Document> s1 = MongoDBBase.stream(cursor);
             Stream<Row> s2 = MongoDBBase.stream(cursor, Row.class);
             Stream<Document> s3 = MongoDBBase.stream(findIterable);
             Stream<Row> s4 = MongoDBBase.stream(findIterable, Row.class)) {
            assertNotNull(s1);
            assertNotNull(s2);
            assertNotNull(s3);
            assertNotNull(s4);
        }

        final Document multi = new Document("_id", 5).append("a", 1).append("b", 2);
        final Document single = new Document("_id", 6).append("a", 3);

        for (final Class<?> rowType : Arrays.<Class<?>> asList(Object.class, Bson.class, Map.class, Document.class)) {
            when(cursor.hasNext()).thenReturn(true, true, false);
            when(cursor.next()).thenReturn(multi, single);

            final List<?> rows = MongoDBBase.stream(cursor, rowType).toList();

            assertEquals(2, rows.size(), rowType.getName());
            assertSame(multi, rows.get(0), rowType.getName());
            assertSame(single, rows.get(1), rowType.getName());
        }

        when(cursor.hasNext()).thenReturn(true, false);
        when(cursor.next()).thenReturn(single);
        assertEquals(Arrays.asList(3L), MongoDBBase.stream(cursor, Long.class).toList());
    }

    @Test
    @ResourceLock(Resources.TIME_ZONE)
    void streamDateIntoZonedArrayRowConvertsInUtc() {
        inLosAngeles(() -> {
            final List<ZonedDateTime[]> rows = MongoDBBase
                    .stream(new MongoIterableStubs.ListCursor<>(List.of(new Document("t", new Date(MILLIS)))), ZonedDateTime[].class)
                    .toList();

            assertEquals(1, rows.size());
            assertArrayEquals(new ZonedDateTime[] { UTC.toZonedDateTime() }, rows.get(0));
        });
    }

    @Test
    @SuppressWarnings({ "unchecked", "deprecation" })
    void closingAStreamAlsoDetachesItsIteratorFromTheCursor() {
        final MongoCursor<Document> cursor = mock(MongoCursor.class);
        final var stream = MongoDBBase.stream(cursor);
        final var iterator = stream.iterator();

        stream.close();
        assertFalse(iterator.hasNext());
        assertThrows(NoSuchElementException.class, iterator::next);
        verify(cursor).close();
        verifyNoMoreInteractions(cursor);
    }

    @Test
    void anUnopenedCursorNeedsNoCleanup() {
        assertDoesNotThrow(() -> MongoDBBase.closeCursor(null));
    }

    @Test
    @SuppressWarnings("unchecked")
    void closeHandlerClosesCursorOnceAndReleasesReference() throws Exception {
        final AtomicInteger closes = new AtomicInteger();
        final MongoCursor<Document> cursor = new CountingCursor(closes, List.of());
        final Runnable handler = closeHandler(cursor);

        final AtomicReference<?> held = assertInstanceOf(AtomicReference.class, handler);
        assertSame(cursor, held.get());

        handler.run();

        assertAll(() -> assertEquals(1, closes.get()), () -> assertNull(held.get()));

        handler.run();
        assertEquals(1, closes.get());
        assertDoesNotThrow(() -> closeHandler(null).run());

        final IllegalStateException failure = new IllegalStateException("close failed");
        final MongoCursor<Document> throwing = mock(MongoCursor.class);
        doThrow(failure).when(throwing).close();
        final Runnable failingHandler = closeHandler(throwing);

        assertSame(failure, assertThrows(IllegalStateException.class, failingHandler::run));
        assertDoesNotThrow(failingHandler::run);
        verify(throwing, times(1)).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    void streamClosesCursorOnceAndPropagatesCloseFailureOnce() {
        final AtomicInteger closes = new AtomicInteger();
        final Stream<Document> documents = MongoDBBase.stream(new CountingCursor(closes, List.of(new Document("a", 1))));
        documents.close();
        documents.close();

        final Stream<LongSet> sets = MongoDBBase.stream(new CountingCursor(closes, List.of()), LongSet.class);
        sets.close();
        sets.close();

        assertEquals(2, closes.get());

        final IllegalStateException failure = new IllegalStateException("close failed");
        final MongoCursor<Document> throwing = mock(MongoCursor.class);
        doThrow(failure).when(throwing).close();

        final Stream<Document> failingStream = MongoDBBase.stream(throwing);

        assertSame(failure, assertThrows(IllegalStateException.class, failingStream::close));
        assertDoesNotThrow(failingStream::close);
        verify(throwing, times(1)).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    void repeatedCursorFailureOnCloseDoesNotMaskTheReadFailure() {
        final MongoException failure = new MongoException("cursor failed");
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        final MongoCursor<Document> cursor = mock(MongoCursor.class);
        when(collection.find(any(Bson.class))).thenReturn(found);
        when(found.iterator()).thenReturn(cursor);
        when(cursor.hasNext()).thenReturn(true);
        when(cursor.next()).thenThrow(failure);
        doThrow(failure).when(cursor).close();

        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        assertSame(failure, assertThrows(MongoException.class, () -> MongoDBBase.toList(found, Document.class)));
        assertSame(failure, assertThrows(MongoException.class, () -> MongoDBBase.extractData(found)));
        assertSame(failure, assertThrows(MongoException.class, () -> executor.query(new Document())));
        assertEquals(0, failure.getSuppressed().length);
        verify(cursor, times(3)).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    void cursorsAreClosedWithInterruptStatusClearedAndRestored() {
        assertAll(() -> {
            final List<NameBean> result = assertClosedUninterrupted(
                    () -> MongoDBBase.toList(stubRecording(mock(MongoIterable.class), interruptRows(), null), NameBean.class));
            assertEquals("n2", result.get(1).getName());
        }, () -> {
            final Dataset ds = assertClosedUninterrupted(() -> MongoDBBase.extractData(stubRecording(mock(MongoIterable.class), interruptRows(), null)));
            assertEquals(Arrays.asList("n1", "n2"), ds.getColumn("name"));
        }, () -> {
            final Dataset ds = assertClosedUninterrupted(() -> MongoDBBase.extractData(Collections.singletonList("name"),
                    stubRecording(mock(MongoIterable.class), interruptRows(), null), Map.class));
            assertEquals(Arrays.asList("n1", "n2"), ds.getColumn("name"));
        }, () -> {
            final List<String> names = assertClosedUninterrupted(
                    () -> executorReturning(interruptRows()).list(Collections.singletonList("name"), new Document(), String.class));
            assertEquals(Arrays.asList("n1", "n2"), names);
        }, () -> {
            final Dataset ds = assertClosedUninterrupted(
                    () -> executorReturning(interruptRows()).query(Arrays.asList("name", "address.city"), new Document(), Map.class));
            assertEquals(Arrays.asList("Paris", null), ds.getColumn("address.city"));
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void interruptedCloseFailuresKeepTryWithResourcesSemantics() {
        final MongoException closeFailure = new MongoException("close failure");

        assertAll(() -> {
            opened.clear();
            Thread.currentThread().interrupt();

            try {
                final MongoIterable<Object> iterable = stubRecording(mock(MongoIterable.class), interruptRows(), closeFailure);
                assertSame(closeFailure, assertThrows(MongoException.class, () -> MongoDBBase.toList(iterable, NameBean.class)));
                assertTrue(Thread.currentThread().isInterrupted(), "interrupt status restored");
            } finally {
                Thread.interrupted();
            }
        }, () -> {
            final MongoIterable<Object> iterable = stubRecording(mock(MongoIterable.class), Arrays.asList(interruptRows().get(0), CURSOR_FAILURE),
                    closeFailure);
            final MongoException thrown = assertThrows(MongoException.class, () -> MongoDBBase.extractData(iterable));

            assertEquals("cursor failure", thrown.getMessage());
            assertEquals(Collections.singletonList(closeFailure), Arrays.asList(thrown.getSuppressed()));
        }, () -> {
            final MongoIterable<Object> iterable = stubRecording(mock(MongoIterable.class), Arrays.asList(interruptRows().get(0), CURSOR_FAILURE),
                    closeFailure);
            final MongoException thrown = assertThrows(MongoException.class, () -> MongoDBBase.toList(iterable, NameBean.class));

            assertEquals("cursor failure", thrown.getMessage());
            assertEquals(Collections.singletonList(closeFailure), Arrays.asList(thrown.getSuppressed()));
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void streamsCloseTheirCursorWithInterruptStatusCleared() {
        final List<RecordingCursor<Document>> streamOpened = new ArrayList<>();
        final MongoIterable<Document> iterable = mock(MongoIterable.class);
        doAnswer(invocation -> {
            final RecordingCursor<Document> cursor = new RecordingCursor<>(Arrays.asList(new Document("value", "a"), new Document("value", "b")), null);
            streamOpened.add(cursor);
            return cursor;
        }).when(iterable).iterator();

        final Map<String, Supplier<Stream<?>>> streams = new LinkedHashMap<>();
        streams.put("stream(iterable)", () -> MongoDBBase.stream(iterable));
        streams.put("stream(iterable, Map)", () -> MongoDBBase.stream(iterable, Map.class));
        streams.put("stream(iterable, ValueBean)", () -> MongoDBBase.stream(iterable, ValueBean.class));
        streams.put("stream(cursor)", () -> MongoDBBase.stream(iterable.iterator()));
        streams.put("stream(cursor, Document)", () -> MongoDBBase.stream(iterable.iterator(), Document.class));
        streams.put("stream(cursor, null)", () -> MongoDBBase.stream(iterable.iterator(), null));

        final java.util.stream.Stream<Executable> checks = streams.entrySet().stream().map(e -> () -> {
            final String label = e.getKey();
            streamOpened.clear();
            final Stream<?> stream = e.getValue().get();
            assertNotNull(stream.iterator().next(), label);

            Thread.currentThread().interrupt();

            try {
                stream.close();
                stream.close();
                assertTrue(Thread.currentThread().isInterrupted(), label + ": interrupt status restored");
            } finally {
                Thread.interrupted();
            }

            assertEquals(1, streamOpened.size(), label + ": cursors opened");
            assertEquals(1, streamOpened.get(0).closeCount, label + ": close calls");
            assertFalse(streamOpened.get(0).interruptedAtClose, label + ": cursor closed on an interrupted thread");
        });

        assertAll(checks);
    }

    // ---- Element & UTC conversion across every read path ----

    @Test
    @SuppressWarnings("unchecked")
    void elementAndUtcConversionApplyOnEveryReadPath() {
        final long dayMillis = LocalDate.of(2024, 1, 2).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        final Date day = new Date(dayMillis);
        final Date time = new Date(LocalTime.of(10, 30).toSecondOfDay() * 1000L);
        final MongoIterable<Object> iterable = mock(MongoIterable.class);

        MongoIterableStubs.stubRows(iterable, Arrays.asList(new Document("longs", new ArrayList<>(Arrays.asList(1)))));
        assertEquals(Long.class, MongoDBBase.toList(iterable, ContainerEntity.class).get(0).getLongs().get(0).getClass());
        MongoIterableStubs.stubRows(iterable, Arrays.asList(new BasicDBObject("longs", new ArrayList<>(Arrays.asList(2)))));
        assertEquals(Long.class, MongoDBBase.toList(iterable, ContainerEntity.class).get(0).getLongs().get(0).getClass());

        MongoIterableStubs.stubRows(iterable, Arrays.asList(day, null));
        assertEquals(Arrays.asList(LocalDate.of(2024, 1, 2), null), MongoDBBase.toList(iterable, LocalDate.class));
        MongoIterableStubs.stubRows(iterable, Arrays.asList(new Document("_id", 1).append("day", day)));
        assertEquals(Arrays.asList(LocalDate.of(2024, 1, 2)), MongoDBBase.toList(iterable, LocalDate.class));

        final BsonDocument stored = new BsonDocument("longs", new BsonArray(Arrays.asList(new BsonInt32(7)))).append("childMap",
                new BsonDocument("k", new BsonDocument("name", new BsonString("bob"))));
        final ContainerEntity decoded = MongoDBBase.codecRegistry.get(ContainerEntity.class)
                .decode(new BsonDocumentReader(stored), DecoderContext.builder().build());
        assertEquals(Long.class, decoded.getLongs().get(0).getClass());
        assertEquals("bob", decoded.getChildMap().get("k").getName());

        final MongoIterable<Document> docIterable = mock(MongoIterable.class);
        when(docIterable.iterator()).thenAnswer(invocation -> new MongoIterableStubs.ListCursor<>(List.of(new Document("longs", new ArrayList<>(List.of(1))))));

        assertAll(
                () -> assertEquals(Long.class, MongoDBBase.readRow(new Document("longs", new ArrayList<>(List.of(1))),
                        ContainerEntity.class).getLongs().get(0).getClass()),
                () -> assertEquals(LocalDate.of(2024, 1, 2), MongoDBBase.readRow(new Document("_id", 1).append("day", day), LocalDate.class)),
                () -> assertEquals(LocalTime.of(10, 30), MongoDBBase.readRow(new Document("time", time),
                        LocalTime.class)),
                () -> assertEquals(Long.class,
                        MongoDBBase
                                .stream(new MongoIterableStubs.ListCursor<>(List.of(new Document("longs", new ArrayList<>(List.of(1))))), ContainerEntity.class)
                                .first()
                                .get()
                                .getLongs()
                                .get(0)
                                .getClass()),
                () -> assertEquals(Arrays.asList(LocalDate.of(2024, 1, 2)),
                        MongoDBBase.stream(new MongoIterableStubs.ListCursor<>(List.of(new Document("day", day))), LocalDate.class).toList()),
                () -> assertEquals(Long.class, MongoDBBase.stream(docIterable, ContainerEntity.class).first().get().getLongs().get(0).getClass()),
                () -> assertEquals(Long.class,
                        ((List<?>) MongoDBBase.extractData(Arrays.asList(new Document("longs", new ArrayList<>(List.of(1)))), ContainerEntity.class)
                                .getColumn("longs")
                                .get(0)).get(0).getClass()),
                () -> assertEquals(LocalDate.of(2024, 1, 2), MongoDBBaseTestFixtures.generalCodecDecode(LocalDate.class, new BsonDateTime(dayMillis))),
                () -> assertEquals(LocalDateTime.of(2024, 1, 2, 0, 0),
                        MongoDBBaseTestFixtures.generalCodecDecode(LocalDateTime.class, new BsonDateTime(dayMillis))));
    }

    // ---- Single-value projection & findFirst / primitive query boundaries ----

    @Test
    @SuppressWarnings("unchecked")
    void singleValueProjectionsUseTheSameContainerFactoriesAsRowReads() throws Exception {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final Document filter = new Document();
        final Document fields = new Document("second", 2).append("first", 1);
        when(found.first()).thenReturn(new Document("v", List.of(3, 1, 3)), new Document("v", fields), new Document("v", fields));

        final SequencedSet<?> set = executor.queryForSingleValue("v", filter, SequencedSet.class).get();
        assertEquals(List.of(3, 1), List.copyOf(set));
        final SequencedMap<?, ?> result = executor.async().queryForSingleValue("v", filter, SequencedMap.class).get(5, TimeUnit.SECONDS).get();
        assertEquals(List.of("second", "first"), List.copyOf(result.keySet()));
        assertEquals(Map.of("first", 1, "second", 2), result);
        assertEquals(result, executor.queryForSingleValue("v", filter, ImmutableBiMap.class).get());

        final List<Integer> list = List.of(1, 2);
        assertSame(list, MongoDBBase.convertBsonValue(list, SequencedCollection.class));
        final SequencedSet<?> fromArray = MongoDBBase.convertBsonValue(new Object[] { 3, 1, 3 }, SequencedSet.class);
        assertEquals(List.of(3, 1), List.copyOf(fromArray));
        assertSame(result, MongoDBBase.convertBsonValue(result, SequencedMap.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Document("a", 1).append("b", 1), ImmutableBiMap.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void blockingPrimitiveReadsDistinguishMissingValuesFromMissingRows() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var mapper = new MongoCollectionMapper<>(new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run)), Item.class);
        final Document filter = new Document();

        for (final Document row : List.of(new Document("_id", 1), new Document("v", null))) {
            when(found.first()).thenReturn(row);
            assertEquals(false, mapper.queryForBoolean("v", filter).orElse(true));
            assertEquals('\0', mapper.queryForChar("v", filter).orElse('x'));
            assertEquals((byte) 0, mapper.queryForByte("v", filter).orElse((byte) 1));
            assertEquals((short) 0, mapper.queryForShort("v", filter).orElse((short) 1));
            assertEquals(0, mapper.queryForInt("v", filter).orElse(1));
            assertEquals(0L, mapper.queryForLong("v", filter).orElse(1L));
            assertEquals(0f, mapper.queryForFloat("v", filter).orElse(1f));
            assertEquals(0d, mapper.queryForDouble("v", filter).orElse(1d));
            assertNull(mapper.queryForSingleValue("v", filter, Integer.class).get());
        }

        when(found.first()).thenReturn(new Document(), (Document) null);
        assertFalse(mapper.queryForInt("v", filter).isPresent());
        assertFalse(mapper.queryForInt("v", filter).isPresent());
    }

    @SuppressWarnings("unchecked")
    @Test
    void bsonProjectionConvertsFirstValueAndDistinguishesAbsentResults() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        when(found.first()).thenReturn(new Document("_id", "key").append("value", 7), null, new Document());
        final MongoCollectionExecutor executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final Bson projection = Projections.include("value");
        final Bson filter = new Document("active", true);
        assertEquals(7L, executor.findFirst(projection, filter, null, Long.class).get());
        assertFalse(executor.findFirst(projection, filter, null, Long.class).isPresent());
        assertFalse(executor.findFirst(projection, filter, null, Long.class).isPresent());
        assertFalse(executor.findFirst(List.of("value"), filter, null, Long.class).isPresent());
    }

    // ---- Helpers ----

    private static MongoIterable<Object> iterable(final List<?> rows) {
        return MongoDBBaseTestFixtures.iterableOf(rows);
    }

    private static Document nullKeyed(final Object nullKeyValue, final String otherKey, final Object otherValue) {
        final Document doc = new Document();
        doc.put(null, nullKeyValue);
        doc.put(otherKey, otherValue);
        return doc;
    }

    private static void inLosAngeles(final Runnable body) {
        final TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            body.run();
        } finally {
            TimeZone.setDefault(original);
        }
    }

    private static Runnable closeHandler(final MongoCursor<?> cursor) throws Exception {
        final Method method = MongoDBBase.class.getDeclaredMethod("closeHandler", MongoCursor.class);
        method.setAccessible(true);
        return (Runnable) method.invoke(null, cursor);
    }

    private static List<Document> interruptRows() {
        return Arrays.asList(new Document("name", "n1").append("address", new Document("city", "Paris")), new Document("name", "n2"));
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private <I extends MongoIterable<?>> I stubRecording(final I iterable, final List<?> rows, final RuntimeException closeFailure) {
        doAnswer(invocation -> {
            final RecordingCursor<?> cursor = new RecordingCursor<>(rows, closeFailure);
            opened.add(cursor);
            return cursor;
        }).when(iterable).iterator();

        doAnswer(invocation -> {
            final Collection target = invocation.getArgument(0);
            try (MongoCursor<?> cursor = iterable.iterator()) {
                while (cursor.hasNext()) {
                    target.add(cursor.next());
                }
            }
            return target;
        }).when(iterable).into(any());

        return iterable;
    }

    @SuppressWarnings("unchecked")
    private MongoCollectionExecutor executorReturning(final List<?> rows) {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> findIterable = mock(FindIterable.class);
        when(collection.find(any(Bson.class))).thenReturn(findIterable);
        when(findIterable.projection(any())).thenReturn(findIterable);
        when(findIterable.sort(any())).thenReturn(findIterable);
        when(findIterable.skip(anyInt())).thenReturn(findIterable);
        when(findIterable.limit(anyInt())).thenReturn(findIterable);
        stubRecording(findIterable, rows, null);

        return new MongoCollectionExecutor(collection, mock(AsyncExecutor.class));
    }

    private <T> T assertClosedUninterrupted(final ThrowingSupplier<T> action) throws Throwable {
        opened.clear();
        Thread.currentThread().interrupt();

        try {
            final T result = action.get();

            assertTrue(Thread.currentThread().isInterrupted(), "interrupt status restored");
            assertEquals(1, opened.size(), "cursors opened");
            assertEquals(1, opened.get(0).closeCount, "close calls");
            assertFalse(opened.get(0).interruptedAtClose, "cursor closed on an interrupted thread");

            return result;
        } finally {
            Thread.interrupted();
        }
    }

    // ---- Fixture types ----

    static final class RecordingCursor<T> implements MongoCursor<T> {
        private final List<?> rows;
        private final RuntimeException closeFailure;
        private int position;
        int closeCount;
        boolean interruptedAtClose;

        RecordingCursor(final List<?> rows, final RuntimeException closeFailure) {
            this.rows = rows;
            this.closeFailure = closeFailure;
        }

        @Override
        public void close() {
            closeCount++;
            interruptedAtClose = Thread.currentThread().isInterrupted();
            if (closeFailure != null) {
                throw closeFailure;
            }
        }

        @Override
        public boolean hasNext() {
            return position < rows.size();
        }

        @Override
        @SuppressWarnings("unchecked")
        public T next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            final Object row = rows.get(position++);
            if (row == CURSOR_FAILURE) {
                throw new MongoException("cursor failure");
            }
            return (T) row;
        }

        @Override
        public int available() {
            return rows.size() - position;
        }

        @Override
        public T tryNext() {
            return hasNext() ? next() : null;
        }

        @Override
        public ServerCursor getServerCursor() {
            return null;
        }

        @Override
        public ServerAddress getServerAddress() {
            return null;
        }
    }

    private static final class CountingCursor implements MongoCursor<Document> {
        private final AtomicInteger closes;
        private final List<Document> rows;
        private int position;

        CountingCursor(final AtomicInteger closes, final List<Document> rows) {
            this.closes = closes;
            this.rows = rows;
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }

        @Override
        public boolean hasNext() {
            return position < rows.size();
        }

        @Override
        public Document next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return rows.get(position++);
        }

        @Override
        public int available() {
            return rows.size() - position;
        }

        @Override
        public Document tryNext() {
            return hasNext() ? next() : null;
        }

        @Override
        public ServerCursor getServerCursor() {
            return null;
        }

        @Override
        public ServerAddress getServerAddress() {
            return null;
        }
    }

    private static final class FailingField extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        final IllegalStateException failure = new IllegalStateException("field unavailable");

        FailingField(final String field) {
            put(field, 1);
        }

        @Override
        public Object get(final Object key) {
            throw failure;
        }

        @Override
        public Collection<Object> values() {
            throw failure;
        }
    }

    public static class Child {
        private byte[] data;

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }
    }

    public static class NumericKeyMap extends TreeMap<Long, Long> {
        private static final long serialVersionUID = 1L;

        public NumericKeyMap() {
            super(Comparator.comparingLong(Long::longValue));
        }
    }

    public static class IgnoreCaseMap extends TreeMap<String, Long> {
        private static final long serialVersionUID = 1L;

        public IgnoreCaseMap() {
            super(String.CASE_INSENSITIVE_ORDER);
        }
    }

    public static class Row {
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

    public static class NameBean {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class ValueBean {
        private String value;

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    public static class NameAgeRow {
        private String name;
        private int age;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public int getAge() {
            return age;
        }

        public void setAge(final int age) {
            this.age = age;
        }
    }

    public static class CodeRow {
        private String code;

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }
    }

    public record SimpleRecord(String name, int qty) {
    }

    public static class AnnotatedRow {
        @Id
        private String key;

        public String getKey() {
            return key;
        }

        public void setKey(final String key) {
            this.key = key;
        }
    }

    public static class TrackingMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        private final String creator;

        public TrackingMap() {
            creator = "supplied";
        }

        public TrackingMap(final int expectedSize) {
            super(expectedSize);
            creator = "sized";
        }
    }

    public static class CapacityMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        private final int expectedSize;

        public CapacityMap(final int expectedSize) {
            super(expectedSize);
            this.expectedSize = expectedSize;
        }
    }

    public record ViewRecord(String name) {
    }

    public static final class SourceBean {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class BaseUser {
        private String name;

        public BaseUser() {
        }

        public BaseUser(final String name) {
            this.name = name;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class AdminUser extends BaseUser {
        private String role;

        public AdminUser() {
        }

        public AdminUser(final String name, final String role) {
            super(name);
            this.role = role;
        }

        public String getRole() {
            return role;
        }

        public void setRole(final String role) {
            this.role = role;
        }
    }

    public abstract static class AbstractCustomMap<K, V> implements Map<K, V> {
    }

    public static class LongSet extends TreeSet<Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class ContainerEntity {
        private List<Long> longs;
        private Map<String, NameBean> childMap;

        public List<Long> getLongs() {
            return longs;
        }

        public void setLongs(final List<Long> longs) {
            this.longs = longs;
        }

        public Map<String, NameBean> getChildMap() {
            return childMap;
        }

        public void setChildMap(final Map<String, NameBean> childMap) {
            this.childMap = childMap;
        }
    }

    public static class Item {
        @Id
        private String itemId;
        @Column(name = "UPC")
        public Integer primaryCode;
        @Column(name = "upc")
        public Integer secondaryCode;

        public String getItemId() {
            return itemId;
        }

        public void setItemId(final String itemId) {
            this.itemId = itemId;
        }
    }
}
