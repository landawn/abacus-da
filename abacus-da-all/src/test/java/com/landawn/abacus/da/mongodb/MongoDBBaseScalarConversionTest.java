/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetTime;
import java.time.Year;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedSet;
import java.util.Set;
import java.util.SimpleTimeZone;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.DoubleAccumulator;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonJavaScript;
import org.bson.BsonJavaScriptWithScope;
import org.bson.BsonObjectId;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonSymbol;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.types.BSONTimestamp;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Type;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.mongodb.client.MongoIterable;

import lombok.Data;

/**
 * Tests for {@link MongoDBBase} single-value conversion, scalar row validation, numeric/decimal/temporal/binary
 * conversion boundaries, and custom value-type subclass construction.
 */
class MongoDBBaseScalarConversionTest {

    private static final Date DATE = new Date(0);
    private static final String DATE_TEXT = "1970-01-01T00:00:00Z";

    // ---- Scalar row validation & overflow ----

    @Test
    void readRowRejectsExactlyTwoNonIdFieldsForScalarResult() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("a", 1).append("b", 2), Integer.class));
    }

    @Test
    void scalarConversionPreservesNumericOverflowFailures() {
        final Document row = new Document("value", Long.MAX_VALUE);

        assertThrows(ArithmeticException.class, () -> MongoDBBase.readRow(row, Integer.class));
        assertThrows(ArithmeticException.class, () -> MongoDBBase.convertBsonValue(Long.MAX_VALUE, int.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(Long.MAX_VALUE, null));
        assertEquals(Long.MAX_VALUE, MongoDBBase.readRow(row, Long.class));
    }

    @Test
    void scalarTargetRejectsNonScalarRowsRegardlessOfPosition() {
        final List<Object> nonScalarRows = Arrays.asList(new BeanRow(), new Document("value", 2), List.of(2), new Object[] { 2 });

        for (final Object nonScalarRow : nonScalarRows) {
            assertThrows(IllegalArgumentException.class, () -> read(String.class, nonScalarRow, "scalar"), nonScalarRow.getClass().getName());
            assertThrows(IllegalArgumentException.class, () -> read(String.class, "scalar", nonScalarRow), nonScalarRow.getClass().getName());
        }
    }

    @Test
    void scalarTargetStillConvertsEveryScalarRowAndRetainsNulls() {
        assertEquals(Arrays.asList("1", null, "2"), read(String.class, 1, null, 2L));
    }

    @Test
    void diagnosticFormattingDoesNotHideAConversionFailure() {
        final Object badValue = new Object() {
            @Override
            public String toString() {
                throw new IllegalStateException("not printable");
            }
        };
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(badValue, Number.class));
        assertTrue(error.getMessage().contains("java.lang.Number"));
    }

    @Test
    void nativeDocumentUsedAsDeclaredElementRetainsItsBsonFields() {
        final BsonDocument nativeRow = BsonDocument.parse("{code: 4}");
        assertSame(nativeRow, MongoDBBase.toDeclaredElement(nativeRow, N.typeOf(BsonDocument.class), null));
    }

    @Test
    void blankTextCannotSupplyAnIntegerArrayAndWhitespaceIsValidJsonPadding() {
        assertNull(MongoDBBase.toDeclaredElement("  ", N.typeOf(Integer[].class), null));
        assertArrayEquals(new Integer[] { -2, null, 5 }, MongoDBBase.convertBsonValue("  [-2, null, 5]  ", Integer[].class));
    }

    @Test
    void cyclicObjectArrayToBsonArrayIsRejectedWithoutChangingSource() {
        final Object[] cycle = { null };
        cycle[0] = cycle;
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(cycle, BsonArray.class));
        assertSame(cycle, cycle[0]);
    }

    // ---- Single values into containers & arrays ----

    @Test
    void aSingleDateBecomesTheOnlyTextOfAnArrayOrList() {
        assertArrayEquals(new String[] { DATE_TEXT }, MongoDBBase.convertBsonValue(DATE, String[].class));
        assertArrayEquals(new Object[] { DATE }, MongoDBBase.convertBsonValue(DATE, Object[].class));
        assertArrayEquals(new String[] { DATE_TEXT }, containers("array", DATE).array);
        assertArrayEquals(new String[] { DATE_TEXT }, MongoDBBase.toEntity(new Document("array", DATE), Fields.class).array());
        assertEquals(List.of(DATE_TEXT), containers("list", DATE).list);
        assertEquals(List.of(DATE), containers("objects", DATE).objects);

        final BsonTimestamp timestamp = new BsonTimestamp(1, 2);
        assertEquals(List.of(timestamp.toString()), containers("list", timestamp).list);
        assertArrayEquals(new String[] { timestamp.toString() }, containers("array", timestamp).array);
    }

    @Test
    void aSingleValueBecomesAnArrayWhereAnArrayIsTheDeclaredElement() {
        final BsonTimestamp timestamp = new BsonTimestamp(1, 2);
        final BsonRegularExpression regex = new BsonRegularExpression("x");

        assertArrayEquals(new Date[] { DATE }, assertInstanceOf(Date[].class, ((List<?>) containers("dateArrays", List.of(DATE)).dateArrays).getFirst()));
        assertArrayEquals(new Date[] { DATE }, assertInstanceOf(Date[].class, ((List<?>) containers("dateArrays", DATE).dateArrays).getFirst()));
        assertArrayEquals(new Object[] { regex },
                assertInstanceOf(Object[].class, ((Optional<?>) containers("optionalArray", regex).optionalArray).orElseThrow()));
        assertArrayEquals(new BsonTimestamp[] { timestamp },
                assertInstanceOf(BsonTimestamp[].class, ((Map<?, ?>) containers("timestampArrays", new Document("k", timestamp)).timestampArrays).get("k")));
        assertArrayEquals(new Date[][] { { DATE } }, containers("dateMatrix", DATE).dateMatrix);
    }

    @Test
    void anyScalarBecomesTheOnlyElementOfACharSequenceArray() {
        assertArrayEquals(new CharSequence[] { "5" }, MongoDBBase.convertBsonValue(5, CharSequence[].class));
        assertArrayEquals(new CharSequence[] { "true" }, MongoDBBase.convertBsonValue(true, CharSequence[].class));
        assertArrayEquals(new CharSequence[] { "{\"a\": 1}" }, MongoDBBase.convertBsonValue(new Document("a", 1), CharSequence[].class));

        assertArrayEquals(new CharSequence[] { "5" }, containers("texts", 5).texts);
        assertArrayEquals(new CharSequence[] { "true" }, containers("texts", true).texts);
        assertArrayEquals(new CharSequence[] { "{\"a\": 1}" }, containers("texts", new Document("a", 1)).texts);
        assertArrayEquals(new CharSequence[] { "a", "b" }, containers("texts", "[\"a\", \"b\"]").texts);
    }

    @Test
    void aSingleRegularExpressionBecomesAPattern() {
        final Pattern pattern = containers("patterns", new BsonRegularExpression("a+", "i")).patterns.getFirst();

        assertEquals("a+", pattern.pattern());
        assertEquals(Pattern.CASE_INSENSITIVE, pattern.flags());
    }

    @Test
    void aSingleDateCannotFillAnEndlessCollectionType() {
        assertThrows(IllegalArgumentException.class, () -> containers("children", DATE));
    }

    @Test
    void sequencedAndBoundedCollectionsAcceptASingleValue() {
        assertEquals(List.of(5L), List.copyOf(containers("set", 5).set));
        assertEquals(List.of(5L), List.copyOf(containers("sequence", 5).sequence));
        assertEquals(List.of(5L), List.copyOf(containers("queue", 5).queue));
        assertNull(containers("set", null).set);

        assertEquals(Collections.singleton("x"), read(SequencedSet.class, new Document("v", "x")).getFirst());
        assertEquals(List.of(5), read(SequencedCollection.class, new Document("v", 5)).getFirst());
    }

    @Test
    void aPrimitiveArraySuppliesTheElementsOfAnyCollection() {
        final byte[] bytes = { 1, 2 };

        assertEquals(List.of(1L, 2L), List.copyOf(containers("set", bytes).set));
        assertEquals(List.of(1L, 2L), List.copyOf(containers("sequence", bytes).sequence));
        assertEquals(List.of(1L, 2L), List.copyOf(containers("queue", bytes).queue));
        assertEquals(List.of("1", "2"), containers("snapshot", bytes).snapshot);
        assertEquals(List.of(1, 2), List.copyOf(MongoDBBase.convertBsonValue(new int[] { 1, 2 }, ArrayBlockingQueue.class)));
    }

    @Test
    void aByteArrayIsTheOnlyElementOfACollectionOfBinaries() {
        for (final Object value : List.of(new byte[] { 1, 2 }, new Binary(new byte[] { 1, 2 }), ByteBuffer.wrap(new byte[] { 1, 2 }))) {
            assertEquals(List.of(new Binary(new byte[] { 1, 2 })), containers("binaries", value).binaries);
            assertEquals(Collections.singleton(new Binary(new byte[] { 1, 2 })), containers("binarySet", value).binarySet);
            assertEquals(List.of(new BsonBinary(new byte[] { 1, 2 })), containers("bsonBinaries", value).bsonBinaries);
            assertEquals(List.of(new TextBinary(new byte[] { 1, 2 })), containers("textBinaries", value).textBinaries);
        }
    }

    @Test
    void aSuppliedOptionalContributesItsContentToATypedContainer() {
        final Optional<List<Integer>> numbers = Optional.of(List.of(1, 2));

        assertArrayEquals(new String[] { "1", "2" }, containers("array", numbers).array);
        assertArrayEquals(new CharSequence[] { "1", "2" }, containers("texts", numbers).texts);
        assertEquals(List.of(1L, 2L), List.copyOf(containers("queue", numbers).queue));
        assertEquals(List.of(1L, 2L), List.copyOf(containers("set", numbers).set));
        assertEquals(List.of("1", "2"), containers("snapshot", numbers).snapshot);
        assertEquals(List.of("a"), containers("snapshot", Holder.of("a")).snapshot);
        assertNull(containers("array", Optional.empty()).array);
        assertNull(containers("queue", Optional.empty()).queue);

        assertArrayEquals(new Object[] { numbers }, MongoDBBase.convertBsonValue(numbers, Object[].class));
        assertEquals(List.of(numbers), MongoDBBase.convertBsonValue(numbers, CopyOnWriteArrayList.class));
    }

    @Test
    void convertBsonValueForBoundCollectionSubclasses() {
        final BigDecList decimals = MongoDBBase.convertBsonValue("1.00", BigDecList.class);
        assertEquals(1, decimals.size());
        assertEquals(new BigDecimal("1.00"), decimals.get(0));
        assertEquals(2, decimals.get(0).scale());
        assertNull(MongoDBBase.convertBsonValue("   ", BigDecList.class));

        final BigDecList fromArray = MongoDBBase.convertBsonValue(new Object[] { "1.00", "2.50" }, BigDecList.class);
        assertEquals(List.of(new BigDecimal("1.00"), new BigDecimal("2.50")), fromArray);

        assertThrows(RuntimeException.class, () -> MongoDBBase.convertBsonValue("1.1", IntList.class));
        assertNull(MongoDBBase.convertBsonValue("  ", IntList.class));
        assertEquals(List.of(42), MongoDBBase.convertBsonValue("42", IntList.class));

        assertEquals(List.of("007"), MongoDBBase.convertBsonValue("007", StrList.class));
        assertEquals(List.of("1, 2"), MongoDBBase.convertBsonValue("1, 2", StrList.class));
        assertEquals(List.of("   "), MongoDBBase.convertBsonValue("   ", StrList.class));
    }

    // ---- Scalar / document / map conversion rejections ----

    @Test
    void aBsonScalarIsNotReadAsADocumentOfItsGetters() {
        for (final Object value : List.of(new Binary(new byte[] { 1 }), new Code("c"), new Symbol("s"), new BsonBinary(new byte[] { 1 }),
                new BsonRegularExpression("x"), new BsonString("s"))) {
            for (final Class<?> target : List.of(Map.class, Document.class, Address.class, Address[].class, Map[].class, Document[].class, LongMap[].class,
                    Address[][].class)) {
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, target), () -> value + " as " + target);
            }

            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("map", value), Fields.class));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("address", value), Fields.class));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("addresses", List.of(value)), Fields.class));
        }

        assertEquals(new Document("code", "x"), MongoDBBase.convertBsonValue(new Document("code", "x"), Map.class));
    }

    @Test
    void aValueOfAnotherKindIsRejectedNamingValueAndTarget() {
        for (final Object value : List.of(5, true, "abc", DATE, new ObjectId())) {
            for (final Class<?> target : List.of(Map.class, Address.class, Address[].class)) {
                final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, target));
                assertTrue(error.getMessage().contains(value.toString()), error.getMessage());
                assertInstanceOf(ParsingException.class, error.getCause());
            }
        }

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDeclaredElement(5, N.typeOf("Map<String, Object>"), null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("address", 5), Fields.class));
    }

    @Test
    void aKeyCollisionNamesTheStoredKeys() {
        final Document values = new Document("7", 1).append("1", 2).append("01", 3);
        final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDeclaredElement(values, N.typeOf("Map<Integer, Integer>"), null));

        assertTrue(error.getMessage().contains("\"1\" and \"01\""), error.getMessage());
    }

    @Test
    void jsonLookingNativeStringsCannotSupplyADocument() {
        final var text = new BsonString("{\"city\":\"Paris\"}");
        for (final String name : List.of("map", "address", "addresses", "array", "nested", "json")) {
            final Document source = new Document(name, text);
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(source, Properties.class), name);
            assertSame(text, source.get(name));
        }
    }

    @Test
    void aBsonScalarStoredForAMapOrBeanPropertyIsRejected() {
        for (final Object value : List.of(new Binary(new byte[] { 1 }), new Code("c"), new Symbol("s"), new BsonString("s"), new BsonTimestamp(1, 2),
                new BsonRegularExpression("x"))) {
            for (final String name : List.of("map", "address", "addresses", "array", "documents", "optionalMaps", "longMaps", "nested", "json")) {
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document(name, value), Properties.class),
                        () -> value + " as " + name);
            }

            assertSame(value, MongoDBBase.toEntity(new Document("object", value), Properties.class).object);
            assertEquals(List.of(value), MongoDBBase.toEntity(new Document("objects", value), Properties.class).objects);
        }
    }

    @Test
    void aMapClassThatBindsItsTypesRejectsASingleValueLikeAMap() {
        for (final Object value : List.of(5, "x", true, DATE, new ObjectId())) {
            for (final Class<?> target : List.of(Document.class, LongMap.class)) {
                final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, target));
                assertInstanceOf(ParsingException.class, error.getCause());
            }
        }

        assertEquals(new Document("a", 1), MongoDBBase.convertBsonValue("{\"a\": 1}", Document.class));
    }

    @Test
    void malformedBufferArrayTextReportsTheConversionAndItsCause() {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> read(ByteBuffer[].class, new Document("v", "[x")));
        assertInstanceOf(ParsingException.class, failure.getCause());
        assertTrue(failure.getMessage().contains("ByteBuffer"));
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), read(ByteBuffer[].class, new Document("v", "[\"AQI=\"]")).getFirst()[0]);
    }

    @Test
    void malformedJsonTextReportsTheConversionAndItsCause() {
        for (final Class<?> target : List.of(Long[].class, BigDecimal[].class, LocalDate[].class, UUID[].class, Number[].class, LongList.class)) {
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("[1 2]", target),
                    target.getSimpleName());
            assertAll(target.getSimpleName(), () -> assertEquals(IllegalArgumentException.class, failure.getClass()),
                    () -> assertInstanceOf(ParsingException.class, failure.getCause()),
                    () -> assertTrue(failure.getMessage().contains("[1 2]"), failure.getMessage()));
        }

        assertArrayEquals(new Long[] { 1L, 2L }, MongoDBBase.convertBsonValue("[1, 2]", Long[].class));
    }

    // ---- Explicit @Column("_id") / _id and declared @Type codecs ----

    @Test
    void anExplicitIdPropertyOfAnyTypeReceivesTheStoredId() {
        final UUID uuid = UUID.randomUUID();
        final NamedId named = new NamedId();
        named.set_id(uuid);

        assertEquals(uuid, MongoDBBase.toEntity(MongoDBBase.toDocument(named), NamedId.class).get_id());
        assertEquals("x", MongoDBBase.toEntity(MongoDBBase.toDocument(new TextIdRecord("x")), TextIdRecord.class)._id());

        final Document stored = new Document("_id", 3).append("name", "n");
        assertEquals(3L, MongoDBBase.toEntity(stored, ColumnId.class).getKey());
        assertEquals(new RecordId(3, "n"), MongoDBBase.toEntity(stored, RecordId.class));
        assertEquals(new Document("_id", 3).append("name", "n"), stored);
    }

    @Test
    void theWrittenFieldOfAnExplicitIdPropertyPrecedesAGeneratedId() {
        final ObjectId generated = new ObjectId();
        final ColumnId entity = new ColumnId();
        entity.setKey(3L);

        assertEquals(3L, MongoDBBase.toEntity(MongoDBBase.toDocument(entity).append("_id", generated), ColumnId.class).getKey());
        assertEquals(3L, MongoDBBase.toEntity(MongoDBBase.toDocument(entity).append("_id", 9), ColumnId.class).getKey());
        assertEquals(new RecordId(3, null), MongoDBBase.toEntity(new Document("key", 3).append("_id", generated), RecordId.class));
        assertNull(MongoDBBase.toEntity(new Document("_id", generated), ColumnId.class).getKey());
        assertNull(MongoDBBase.toEntity(new Document("_id", generated), NamedId.class).get_id());
        assertNull(MongoDBBase.toEntity(new Document("_id", generated), ListId.class).key);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", "x"), ColumnId.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("_id", generated.toHexString()), BsonId.class));
    }

    @Test
    void anExplicitIdPropertyOfABsonOrTextTypeReceivesAnObjectId() {
        final ObjectId id = new ObjectId();
        final Document stored = new Document("_id", id);

        assertEquals(new BsonObjectId(id), MongoDBBase.toEntity(stored, BsonId.class).key);
        assertEquals(new BsonObjectId(id), MongoDBBase.toEntity(stored, BsonValueId.class).key);
        assertEquals(id.toHexString(), MongoDBBase.toEntity(stored, CharsId.class).key().toString());
        assertEquals(new BsonObjectId(id), read(BsonId.class, stored.toBsonDocument()).getFirst().key);
    }

    @Test
    void aNativeObjectIdInADocumentReadsLikeTheDecodedId() {
        final ObjectId id = new ObjectId();
        final BsonObjectId nativeId = new BsonObjectId(id);
        for (final Object value : List.of(nativeId, Optional.of(nativeId))) {
            final Document stored = new Document("_id", value);
            assertNull(MongoDBBase.toEntity(stored, ColumnId.class).getKey());
            assertNull(MongoDBBase.toEntity(stored, NamedId.class).get_id());
            assertEquals(new RecordId(0, null), MongoDBBase.toEntity(stored, RecordId.class));
            assertEquals(new TextIdRecord(id.toHexString()), MongoDBBase.toEntity(stored, TextIdRecord.class));
            assertEquals(new WrappedId(Optional.of(id.toHexString())), MongoDBBase.toEntity(stored, WrappedId.class));
            assertEquals(id.toHexString(), MongoDBBase.toEntity(stored, CharsId.class).key().toString());
            assertEquals(nativeId, MongoDBBase.toEntity(stored, BsonId.class).key);
            assertEquals(nativeId, MongoDBBase.toEntity(stored, BsonValueId.class).key);
            assertSame(value, stored.get("_id"));
            assertEquals(3L, MongoDBBase.toEntity(stored.append("key", 3), ColumnId.class).getKey());
        }
    }

    @Test
    void aNumericIdIsStillAnOrdinaryField() {
        final NumericId entity = new NumericId();
        entity.setId(3);
        final Document document = MongoDBBase.toDocument(entity);

        assertEquals(new Document("id", 3L), document);
        assertEquals(3L, MongoDBBase.toEntity(document.append("_id", new ObjectId()), NumericId.class).getId());
        assertEquals(0L, MongoDBBase.toEntity(new Document("_id", 7), NumericId.class).getId());
    }

    @Test
    void elementTextIsReadByTheDeclaredCodec() {
        for (final Object stored : List.of(List.of("AQI="), List.of(new Binary(new byte[] { 1, 2 })), "[\"AQI=\"]")) {
            assertArrayEquals(new byte[] { 1, 2 }, MongoDBBase.toEntity(new Document("bytes", stored), Codecs.class).bytes.getFirst());
        }

        for (final Object stored : List.of(List.of("[1,2]"), List.of(List.of(1, 2)), "[[1,2]]", "[\"[1,2]\"]")) {
            assertEquals(List.of(List.of(1L, 2L)), MongoDBBase.toEntity(new Document("lists", stored), Codecs.class).lists, () -> "stored " + stored);
        }

        assertEquals(List.of(List.of("a", "b")), MongoDBBase.toEntity(new Document("texts", List.of("[\"a\",\"b\"]")), Codecs.class).texts);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("lists", List.of("x")), Codecs.class));
    }

    @Test
    void anXmlCodecTypesTheStoredElementsLikeAJsonCodec() {
        assertEquals(List.of(1L, 2L), MongoDBBase.toEntity(new Document("xml", List.of(1, 2)), Codecs.class).xml);
        assertEquals(List.of(0L), MongoDBBase.toEntity(new Document("xml", DATE), Codecs.class).xml);
        assertEquals(List.of(List.of(1L), List.of(2L)), MongoDBBase.toEntity(new Document("xmls", List.of(List.of(1), List.of(2))), Codecs.class).xmls);
        assertEquals(List.of(List.of(1L), List.of(2L)), MongoDBBase.toEntity(new Document("xmls", "[[1],[2]]"), Codecs.class).xmls);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("xml", List.of("a")), Codecs.class));
    }

    // ---- Number, Decimal128, BitSet & BSONTimestamp conversions ----

    @Test
    void numberScalarFromTextIsParsed() {
        assertEquals(5, (Object) MongoDBBase.readRow(new Document("n", "5"), Number.class));
        assertEquals(new BigInteger("98765432109876543210"), MongoDBBase.convertBsonValue("98765432109876543210", Number.class));
        assertEquals(1.5, MongoDBBase.convertBsonValue("1.5", Number.class));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.convertBsonValue("abc", Number.class));
    }

    @Test
    void convertBsonValueNumberRejectsNonNumbersWithIllegalArgument() {
        assertAll(() -> assertIae("java.lang.Number", () -> MongoDBBase.convertBsonValue(true, Number.class)),
                () -> assertIae("java.lang.Number", () -> MongoDBBase.convertBsonValue(new Document("x", 1), Number.class)),
                () -> assertIae("java.lang.Number", () -> MongoDBBase.convertBsonValue(new Date(0), Number[].class)),
                () -> assertIae("component type java.lang.Number", () -> MongoDBBase.readRow(new Document("a", true), Number[].class)),
                () -> assertIae("java.lang.Number", () -> MongoDBBase.toEntity(new Document("numbers", List.of(true)), NumberBean.class)),
                () -> assertIae("java.lang.Number", () -> MongoDBBase.toEntity(new Document("number", true), NumberBean.class)),
                () -> assertIae("java.lang.Number", () -> MongoDBBase.toEntity(new Document("number", List.of(1)), NumberBean.class)),
                () -> assertEquals(5L, MongoDBBase.toEntity(new Document("number", 5L), NumberBean.class).getNumber()),
                () -> assertEquals(7, MongoDBBase.toEntity(new Document("number", "7"), NumberBean.class).getNumber()),
                () -> assertEquals(5, MongoDBBase.convertBsonValue(5, Number.class)),
                () -> assertEquals(new BigInteger("12345678901234567890"), MongoDBBase.convertBsonValue("12345678901234567890", Number.class)));
    }

    @Test
    void numberTextRetainsDecimalsThatCannotRoundTripThroughDouble() {
        final BigDecimal exact = new BigDecimal("9007199254740993.123456789012345678");
        final Amounts amounts = new Amounts(Optional.of(exact), List.of(Optional.of(exact)));
        final var codec = MongoDBBase.codecRegistry.get(Document.class);
        final BsonDocument stored = new BsonDocument();
        try (var writer = new BsonDocumentWriter(stored)) {
            codec.encode(writer, MongoDBBase.toDocument(amounts), EncoderContext.builder().build());
        }
        try (var reader = new BsonDocumentReader(stored)) {
            final Document restored = codec.decode(reader, DecoderContext.builder().build());
            assertEquals(amounts, MongoDBBase.toEntity(restored, Amounts.class));
        }

        assertEquals(exact, MongoDBBase.convertBsonValue(exact.toPlainString(), Number.class));
        assertEquals(1.5D, MongoDBBase.convertBsonValue("1.5", Number.class));
        assertEquals(1.25F, MongoDBBase.convertBsonValue("1.25F", Number.class));
        assertEquals(-0.0D, MongoDBBase.convertBsonValue("-0.0", Number.class));
        assertEquals(new BigDecimal("1e-1000"), MongoDBBase.convertBsonValue("1e-1000", Number.class));
    }

    @Test
    void decimal128NotADecimalNumberIsIllegalArgumentNamingTheValue() {
        final ObjectId id = new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);

        assertAll(() -> assertExactlyIllegalArgument(() -> MongoDBBaseTestFixtures.generalCodecDecode(Decimal128.class, new BsonString("abc"))),
                () -> assertExactlyIllegalArgument(() -> MongoDBBaseTestFixtures.generalCodecDecode(Decimal128.class, new BsonString("{}"))),
                () -> assertExactlyIllegalArgument(() -> MongoDBBaseTestFixtures.generalCodecDecode(Decimal128.class, new BsonString("1e6145"))),
                () -> assertExactlyIllegalArgument(() -> MongoDBBaseTestFixtures.generalCodecDecode(Decimal128.class, new BsonObjectId(id))),
                () -> assertExactlyIllegalArgument(() -> MongoDBBaseTestFixtures.generalCodecDecode(Decimal128.class, org.bson.BsonBoolean.TRUE)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue(true, Decimal128.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue("1e6145", Decimal128.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue(new BigDecimal("1E+7000"), Decimal128.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.readRow(new Document("_id", id), Decimal128.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.readRow(new Document("amount", id), DecimalBean.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.readRow(new Document("amount", "abc"), DecimalBean.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.readRow(new Document("amount", true), DecimalBean.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.readRow(new Document("amount", "abc"), OptionalDecimalBean.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.readRow(new Document("amount", id), OptionalDecimalBean.class)), () -> {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(id, Decimal128.class));
                    assertEquals(IllegalArgumentException.class, e.getClass());
                    assertEquals("Cannot convert org.bson.types.ObjectId value 507f1f77bcf86cd799439011 to org.bson.types.Decimal128: "
                            + "not a decimal number a Decimal128 can hold (" + e.getCause().getMessage() + ")", e.getMessage());
                }, () -> {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBaseTestFixtures.generalCodecDecode(Decimal128.class, new BsonString("abc")));
                    assertEquals(IllegalArgumentException.class, e.getClass());
                    assertEquals("Cannot decode a BSON STRING value as org.bson.types.Decimal128: java.lang.String value abc is not a decimal number a "
                            + "Decimal128 can hold (" + e.getCause().getMessage() + ")", e.getMessage());
                }, () -> assertEquals(Decimal128.parse("2"), MongoDBBase.convertBsonValue(new BsonDecimal128(Decimal128.parse("2")), Decimal128.class)),
                () -> assertEquals(Decimal128.parse("7"), MongoDBBase.convertBsonValue(new BsonInt64(7), Decimal128.class)),
                () -> assertEquals(Decimal128.parse("1.5"), MongoDBBase.convertBsonValue(new BsonString("1.5"), Decimal128.class)));
    }

    @Test
    void decimal128NumbersAndNumericTextStillConvert() {
        final ObjectId id = new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);

        assertAll(() -> assertEquals(Decimal128.parse("1.5"), MongoDBBaseTestFixtures.generalCodecDecode(Decimal128.class, new BsonString("1.5"))),
                () -> assertEquals(Decimal128.NaN, MongoDBBaseTestFixtures.generalCodecDecode(Decimal128.class, new BsonString("NaN"))),
                () -> assertEquals(Decimal128.parse("5"), MongoDBBaseTestFixtures.generalCodecDecode(Decimal128.class, new BsonInt32(5))),
                () -> assertEquals(Decimal128.parse("1.5"), MongoDBBaseTestFixtures.generalCodecDecode(Decimal128.class, new BsonDouble(1.5))),
                () -> assertEquals(Decimal128.parse("1.5"), MongoDBBase.convertBsonValue(1.5, Decimal128.class)),
                () -> assertEquals(Decimal128.parse("1.5"), MongoDBBase.convertBsonValue("1.5", Decimal128.class)),
                () -> assertEquals(Decimal128.parse("1.5"),
                        MongoDBBase.readRow(new Document("_id", id).append("d", Decimal128.parse("1.5")), Decimal128.class)),
                () -> assertEquals(Decimal128.parse("5"), MongoDBBase.readRow(new Document("amount", 5), DecimalBean.class).getAmount()),
                () -> assertEquals(Decimal128.parse("2.5"),
                        MongoDBBase.readRow(new Document("amount", Decimal128.parse("2.5")), DecimalBean.class).getAmount()),
                () -> assertNull(MongoDBBase.readRow(new Document("amount", null), DecimalBean.class).getAmount()),
                () -> assertEquals(Optional.of(Decimal128.parse("1.5")),
                        MongoDBBase.readRow(new Document("amount", "1.5"), OptionalDecimalBean.class).getAmount()),
                () -> assertEquals(Optional.of(Decimal128.parse("5")), MongoDBBase.readRow(new Document("amount", 5), OptionalDecimalBean.class).getAmount()),
                () -> assertEquals(Optional.of(Decimal128.parse("2.5")),
                        MongoDBBase.readRow(new Document("amount", Decimal128.parse("2.5")), OptionalDecimalBean.class).getAmount()));
    }

    @Test
    void decimal128EmptyTextReadsAsNull() {
        final DecimalContainerBean bean = MongoDBBase.toEntity(new Document("d", "").append("od", "").append("ld", List.of("")), DecimalContainerBean.class);
        final Object decoded = MongoDBBaseTestFixtures.generalCodecDecode(Decimal128.class, new BsonString(""));

        assertAll(() -> assertNull(bean.getD()), () -> assertEquals(Optional.empty(), bean.getOd()),
                () -> assertEquals(Arrays.asList((Object) null), bean.getLd()), () -> assertNull(MongoDBBase.readRow(new Document("d", ""), Decimal128.class)),
                () -> assertNull(decoded), () -> assertNull(MongoDBBase.convertBsonValue("", Decimal128.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(" ", Decimal128.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("d", "abc"), DecimalContainerBean.class)));
    }

    @Test
    void bsonTimestampBeanPropertyReadsBackAsBSONTimestamp() {
        final Document document = new Document("_id", 1).append("ts", new BsonTimestamp(7, 3))
                .append("list", List.of(new BsonTimestamp(9, 2)))
                .append("opt", new BsonTimestamp(8, 1))
                .append("inner", new Document("ts", new BsonTimestamp(5, 5)));

        final TimestampBean bean = MongoDBBase.readRow(document, TimestampBean.class);

        assertAll(() -> assertEquals(new BSONTimestamp(7, 3), bean.getTs()), () -> assertEquals(List.of(new BSONTimestamp(9, 2)), bean.getList()),
                () -> assertEquals(new BSONTimestamp(8, 1), bean.getOpt().orElseThrow()), () -> assertEquals(new BSONTimestamp(5, 5), bean.getInner().getTs()),
                () -> assertEquals(new BSONTimestamp(7, 3), MongoDBBase.extractData(List.of(document), TimestampBean.class).getColumn("ts").get(0)));

        final TimestampBean written = new TimestampBean();
        written.setTs(new BSONTimestamp(11, 4));
        final TimestampInner inner = new TimestampInner();
        inner.setTs(new BSONTimestamp(12, 6));
        written.setInner(inner);

        final BsonValue encoded = MongoDBBaseTestFixtures.generalCodecEncode(TimestampBean.class, written);
        assertEquals(new BsonTimestamp(11, 4), encoded.asDocument().get("ts"));

        final TimestampBean readBack = MongoDBBaseTestFixtures.generalCodecDecode(TimestampBean.class, encoded);
        assertAll(() -> assertEquals(new BSONTimestamp(11, 4), readBack.getTs()), () -> assertEquals(new BSONTimestamp(12, 6), readBack.getInner().getTs()));
    }

    @Test
    void malformedBitSetTextIsRejectedInsteadOfReturningAPartialSet() {
        assertEquals(BitSet.valueOf(new long[] { 5 }), MongoDBBase.convertBsonValue("{0, 2}", BitSet.class));
        assertEquals(new BitSet(), MongoDBBase.convertBsonValue("{  }", BitSet.class));
        assertEquals(BitSet.valueOf(new long[] { 5 }), MongoDBBase.convertBsonValue("{ 0 , 2 \t}", BitSet.class));
        for (final String invalid : List.of("", "[1]", "{1", "{1, -1}", "{1,}", "{,}", "{1, ,2}", "{ 1 , }", "{ 2 3 }")) {
            final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(invalid, BitSet.class));
            assertTrue(error.getMessage().contains("not the text of a BitSet"), error::getMessage);
        }
    }

    // ---- Temporal, TimeZone, epoch & binary boundaries ----

    @Test
    void aJsonObjectStringIsParsedForTypedMapsButRetainsItsBsonStringTypeForDriverTargets() {
        final String text = "{\"n\":7}";
        final var embedded = new Document("n", 7).append("missing", null);
        final var input = new Document("document", embedded).append("wrapped", embedded).append("counts", text);
        final var result = MongoDBBase.toEntity(input, Documents.class);
        assertEquals(Map.of("n", 7L), result.counts());
        assertEquals(7, result.document().getInt32("n").getValue());
        assertTrue(result.document().isNull("missing"));
        assertEquals(result.document(), result.wrapped().orElseThrow());
        for (final var name : List.of("document", "wrapped")) {
            final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document(name, text), Documents.class));
            assertTrue(error.getMessage().contains("BSON STRING"), error::getMessage);
        }
    }

    @ParameterizedTest
    @MethodSource("validEpochs")
    void exactDecimalEpochsPreserveTheMillisecond(final Number number, final long millis) {
        assertEquals(Instant.ofEpochMilli(millis), MongoDBBase.convertBsonValue(number, Instant.class));
    }

    static Stream<Arguments> validEpochs() {
        return Stream.of(Arguments.of(Decimal128.NEGATIVE_ZERO, 0L), Arguments.of(new Decimal128(123L), 123L),
                Arguments.of(BigDecimal.valueOf(Long.MIN_VALUE), Long.MIN_VALUE), Arguments.of(BigDecimal.valueOf(Long.MAX_VALUE), Long.MAX_VALUE));
    }

    @Test
    void outOfRangeAndNonFiniteEpochsAreRejectedBeforeNarrowing() {
        final BigDecimal below = BigDecimal.valueOf(Long.MIN_VALUE).subtract(BigDecimal.ONE);
        final BigDecimal above = BigDecimal.valueOf(Long.MAX_VALUE).add(BigDecimal.ONE);
        for (final Number number : List.of(below, above, new Decimal128(below), new Decimal128(above), Decimal128.NaN, Decimal128.POSITIVE_INFINITY,
                Decimal128.NEGATIVE_INFINITY)) {
            final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(number, Instant.class), number::toString);
            assertTrue(error.getMessage().contains("not a number of epoch milliseconds a long can hold"), error::getMessage);
            for (final String key : List.of("instant", "wrapped")) {
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document(key, number), TemporalFields.class), key);
            }
        }
    }

    @Test
    void timeZoneSubclassPropertiesOnlyAcceptAnAlreadyCompatibleValue() {
        final var zone = new SimpleTimeZone(0, "local");
        assertSame(zone, MongoDBBase.toEntity(new Document("zone", zone), TemporalFields.class).zone);
        for (final Object input : List.of("UTC", true, new Document("rawOffset", 0).append("_id", "UTC"))) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", input), TemporalFields.class));
        }
    }

    @Test
    void integralEpochValuesKeepTheirPrecisionAcrossNumericContainers() {
        final LongAdder counter = new LongAdder();
        counter.add(Long.MAX_VALUE);
        for (final Number number : List.of((byte) -1, (short) 42, new AtomicInteger(7), new AtomicLong(Long.MAX_VALUE),
                new LongAccumulator(Long::sum, Long.MIN_VALUE), counter, BigInteger.valueOf(Long.MAX_VALUE))) {
            assertEquals(Instant.ofEpochMilli(number.longValue()), MongoDBBase.convertBsonValue(number, Instant.class), number::toString);
        }
    }

    @Test
    void timeZoneRequiresAValidIdOrALegacyDocumentWithBothFields() {
        assertEquals("Asia/Tokyo", MongoDBBase.convertBsonValue("{\"ID\":\"Asia/Tokyo\",\"rawOffset\":32400000}", TimeZone.class).getID());
        for (final String invalid : List.of("{", "{\"ID\":\"Asia/Tokyo\"}", "{\"rawOffset\":0}", "{\"ID\":3,\"rawOffset\":0}")) {
            final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(invalid, TimeZone.class));
            assertTrue(error.getMessage().contains("Not the id or the JSON text of a time zone"), error::getMessage);
        }
    }

    @Test
    void temporalArrayTextAcceptsAnArrayOrOneElement() {
        final OffsetTime time = OffsetTime.parse("07:30-05:00");
        assertEquals(List.of(time), List.of(MongoDBBase.convertBsonValue("07:30-05:00", OffsetTime[].class)));
        assertEquals(List.of(time, time), List.of(MongoDBBase.convertBsonValue("[\"07:30-05:00\",\"07:30-05:00\"]", OffsetTime[].class)));
        assertEquals(List.of(Instant.EPOCH), List.of(MongoDBBase.convertBsonValue("[0]", Instant[].class)));
    }

    @Test
    @ResourceLock(Resources.TIME_ZONE)
    void nestedEpochTextUsesUtcLikeDecodedBsonValuesInEveryPosition() {
        final TimeZone previous = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            final LocalDate epoch = LocalDate.ofEpochDay(0);
            final String text = "[[0]]";
            final Payload bean = MongoDBBase.toEntity(new Document("days", text), Payload.class);
            assertEquals(List.of(List.of(epoch)), bean.getDays());
            assertEquals(epoch, MongoDBBase.convertBsonValue(text, LocalDate[][].class)[0][0]);
            try (var reader = new BsonDocumentReader(new BsonDocument("days", new BsonString(text)))) {
                reader.readStartDocument();
                reader.readName();
                final var codec = new MongoDBBase.GeneralCodec<>(LocalDate[][].class);
                assertEquals(epoch, codec.decode(reader, DecoderContext.builder().build())[0][0]);
            }
        } finally {
            TimeZone.setDefault(previous);
        }
    }

    @Test
    void ignoredNullFieldNamesDoNotBlockEpochConversion() {
        final Document doc = new Document(null, 5).append("date", 0L);
        assertEquals(LocalDate.ofEpochDay(0), MongoDBBase.toEntity(doc, Payload.class).getDate());
    }

    @Test
    void stringKeyedPropertiesConvertInMemoryMapKeysAndRejectCollisions() {
        final Document doc = new Document("raw", Map.of(1, 7));
        assertEquals(Map.of("1", 7), MongoDBBase.toEntity(doc, Payload.class).getRaw());
        doc.put("raw", Map.of(1, 7, "1", 8));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, Payload.class));
    }

    @Test
    void aSingleBinaryIsOneElementWhenAContainerIsRequested() {
        final byte[] bytes = { 1, 2 };
        final ByteBuffer buffer = ByteBuffer.wrap(bytes);
        for (final Object value : List.of(bytes, buffer, new Binary(bytes))) {
            final Document doc = new Document("sequence", value).append("unique", value).append("data", value);
            final Payload bean = MongoDBBase.toEntity(doc, Payload.class);
            assertEquals(List.of(buffer), bean.getSequence());
            assertEquals(Set.of(buffer), bean.getUnique());
            assertArrayEquals(new byte[][] { bytes }, bean.getData());
            assertArrayEquals(new ByteBuffer[] { buffer }, MongoDBBase.convertBsonValue(value, ByteBuffer[].class));
            assertSame(value, doc.get("data"));
        }
        assertEquals(0, buffer.position());
    }

    @Test
    void aSingleBinaryRemainsWholeInsideWrappersAndNestedContainers() {
        final byte[] bytes = { 1, 2 };
        final ByteBuffer buffer = ByteBuffer.wrap(bytes);

        for (final Object value : List.of(bytes, buffer, new Binary(bytes))) {
            final Document document = new Document("bytes", value).append("buffers", value).append("wrapped", value);
            final BinaryGroups groups = MongoDBBase.toEntity(document, BinaryGroups.class);
            assertEquals(1, groups.bytes().size());
            assertArrayEquals(bytes, groups.bytes().getFirst().orElseThrow());
            assertEquals(List.of(List.of(buffer)), groups.buffers());
            assertEquals(Optional.of(List.of(Optional.of(buffer))), groups.wrapped());
            assertEquals(List.of(Optional.of(buffer)), MongoDBBase.convertBsonValue(value, WrappedBuffers.class));
            assertArrayEquals(new ByteBuffer[][] { { buffer } }, MongoDBBase.convertBsonValue(value, ByteBuffer[][].class));
        }

        assertEquals(0, buffer.position());
    }

    @Test
    void invalidDateTextPreservesTheParseFailureForArraysAndBoundCollections() {
        for (final Class<?> target : List.of(LocalDate[].class, Dates.class)) {
            for (final String text : List.of("2025-02-29", "[\"1970-01-01\"")) {
                final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(text, target));
                assertTrue(error.getMessage().contains(text), error::getMessage);
                assertInstanceOf(DateTimeException.class, error.getCause());
            }
        }
    }

    @Test
    void binaryPropertiesKeepTheDeclaredContainerAndLeaveTheSourceDocumentAlone() {
        final Binary a = new Binary(new byte[] { 1 });
        final Binary b = new Binary(new byte[] { 2 });
        final List<Binary> source = List.of(b, a, b);
        final Document byKey = new Document("second", b).append("first", a);
        final Document doc = new Document("unique", source).append("sequence", source).append("sorted", byKey);
        final Payload payload = MongoDBBase.toEntity(doc, Payload.class);
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 2 });

        assertEquals(List.of(second, first), List.copyOf(payload.getUnique()));
        assertEquals(List.of(second, first, second), payload.getSequence());
        assertEquals(List.of("first", "second"), List.copyOf(payload.getSorted().keySet()));
        assertEquals(Map.of("first", first, "second", second), payload.getSorted());
        assertSame(b, source.getFirst());
        assertSame(a, byKey.get("first"));
        assertSame(source, doc.get("sequence"));
    }

    @Test
    void convertingALaterMapValueRetainsEarlierColumnsAndSourceTypes() {
        final Document doc = new Document("a", 7L).append("b", 8).append("c", 9L);
        final var dataset = MongoDBBase.extractData(List.of(doc), LongValues.class);

        assertEquals(List.of(7L), dataset.getColumn("a"));
        assertEquals(List.of(8L), dataset.getColumn("b"));
        assertEquals(List.of(9L), dataset.getColumn("c"));
        assertEquals(8, doc.get("b"));
    }

    // ---- Binary, Code, CodeWithScope & Symbol subclass safety ----

    @Test
    void binaryFromDocumentInspectsCaseVariantDataField() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Document("DATA", "not-binary"), Binary.class));
    }

    @Test
    void userBinarySubclassInEveryPositionReadsTheLegacyDocument() {
        final Document legacy = new Document("type", 200).append("data", new Binary(new byte[] { 1, 2 }));
        final MyBinaryBean bean = MongoDBBase.toEntity(new Document("bin", legacy).append("bins", List.of(legacy)).append("maybe", legacy), MyBinaryBean.class);

        assertAll(() -> assertEquals((byte) -56, bean.getBin().getType()), () -> assertEquals((byte) -56, bean.getBins().get(0).getType()),
                () -> assertInstanceOf(MyBinary.class, bean.getBins().get(0)), () -> assertEquals((byte) -56, bean.getMaybe().get().getType()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("bins", List.of(new Document())), MyBinaryBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("bin", new Document("type", 0)), MyBinaryBean.class)));
    }

    @Test
    void codeSubclassesCannotAddAScopeOrReorderItsNestedDocuments() {
        final Document settings = new Document("first", 1).append("second", 2);
        final Document scope = new Document("settings", List.of(settings)).append("data", new Binary(new byte[] { 1, 2 }));
        final var code = new CodeWithScope("f()", scope);
        final ValidScope result = MongoDBBase.convertBsonValue(code, ValidScope.class);
        assertEquals("f()", result.getCode());
        assertEquals(scope, result.getScope());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(code, ReorderedScope.class));
        assertEquals(List.of("first", "second"), List.copyOf(settings.keySet()));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Code("f()"), ExtraScope.class));
    }

    @Test
    void scriptConstructorsCannotChangeNestedScopesOrTheLengthOfLists() {
        final var inner = new Document("enabled", true);
        final var scope = new Document("flags", List.of("a")).append("nested", new CodeWithScope("g()", inner));
        final var value = new CodeWithScope("f()", scope);
        final var restored = MongoDBBase.convertBsonValue(value, ValidScope.class);
        assertEquals(scope, restored.getScope());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, EnlargedList.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, ChangedScript.class));
        assertEquals(List.of("a"), scope.get("flags"));
        assertEquals(true, inner.get("enabled"));
    }

    @Test
    void aSubclassCannotSilentlyChangeItsNestedScopeDuringDecoding() {
        final Document scope = new Document("settings", new Document("enabled", true));
        final var value = new CodeWithScope("f()", scope);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, ChangingScope.class));
        assertEquals(true, scope.getEmbedded(List.of("settings", "enabled"), Boolean.class));

        final var stored = new BsonJavaScriptWithScope("f()", BsonDocument.parse("{\"settings\":{\"enabled\":true}}"));
        try (var reader = new BsonDocumentReader(new BsonDocument("script", stored))) {
            reader.readStartDocument();
            reader.readName();
            final var codec = new MongoDBBase.GeneralCodec<>(ChangingScope.class);
            final var context = DecoderContext.builder().build();
            assertThrows(IllegalArgumentException.class, () -> codec.decode(reader, context));
        }
    }

    @Test
    void legacyScriptsAndSymbolsRequireAConstructorThatPreservesTheirText() {
        final var javascript = new Document("code", "f()");
        final var symbol = new Document("symbol", "s");
        for (final Class<?> type : List.of(ChangedCode.class, ExtraScope.class)) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(javascript, type));
            assertThrows(IllegalArgumentException.class, () -> decodeLegacy(javascript, type));
        }
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(symbol, ChangedSymbol.class));
        assertThrows(IllegalArgumentException.class, () -> decodeLegacy(symbol, ChangedSymbol.class));
    }

    @Test
    void nativeLegacyDocumentsUseTheSameFieldsAsDecodedDocuments() {
        final BsonDocument script = new BsonDocument("code", new BsonString("f()")).append("scope", new BsonDocument("x", new BsonInt32(7)));
        final BsonDocument binary = new BsonDocument("type", new BsonInt32(200)).append("data", new BsonBinary(new byte[] { 1, 2 }));
        final BsonDocument zone = new BsonDocument("rawOffset", new BsonInt32(0)).append("_id", new BsonString("UTC"));
        final var expected = new CodeWithScope("f()", new Document("x", 7));

        for (final BsonDocument source : List.of(script, RawBsonDocument.parse(script.toJson()))) {
            assertEquals(expected, MongoDBBase.convertBsonValue(source, Code.class));
            assertEquals(expected, MongoDBBase.convertBsonValue(source, CodeWithScope.class));
            assertEquals(expected.getScope(), MongoDBBase.convertBsonValue(source, ValidScope.class).getScope());
        }
        for (final BsonDocument source : List.of(binary, RawBsonDocument.parse(binary.toJson()))) {
            assertEquals(new Binary((byte) 200, new byte[] { 1, 2 }), MongoDBBase.convertBsonValue(source, Binary.class));
            assertEquals((byte) 200, MongoDBBase.convertBsonValue(source, MyBinary.class).getType());
        }
        for (final BsonDocument source : List.of(zone, RawBsonDocument.parse(zone.toJson()))) {
            assertEquals("UTC", MongoDBBase.convertBsonValue(source, TimeZone.class).getID());
        }
    }

    @Test
    void aScopedScriptScalarNeedsBothFieldsToBeWritable() {
        for (final Document partial : List.of(new Document("code", "f()"), new Document("scope", new Document()),
                new Document("code", "f()").append("scope", null), new Document("code", null).append("scope", new Document()))) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(partial, CodeWithScope.class));
            assertThrows(IllegalArgumentException.class, () -> decodeLegacy(partial, CodeWithScope.class));
        }

        assertEquals(new Code("f()"), MongoDBBase.convertBsonValue(new Document("code", "f()"), Code.class));
        final var complete = new Document("code", "f()").append("scope", new Document());
        assertEquals(new CodeWithScope("f()", new Document()), MongoDBBase.convertBsonValue(complete, CodeWithScope.class));
    }

    @Test
    void legacyScopesAreCheckedBeforeAConstructorCanChangeTheSource() {
        final var scope = new Document("settings", new Document("enabled", true));
        final var legacy = new Document("code", "f()").append("scope", scope);
        final var result = MongoDBBase.convertBsonValue(legacy, ValidScope.class);
        assertEquals("f()", result.getCode());
        assertEquals(scope, decodeLegacy(legacy, ValidScope.class).getScope());
        assertEquals(scope, result.getScope());
        result.getScope().get("settings", Document.class).put("enabled", false);
        assertEquals(true, scope.getEmbedded(List.of("settings", "enabled"), Boolean.class));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(legacy, ChangingScope.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("value", legacy), Script.class));
        assertThrows(IllegalArgumentException.class, () -> decodeLegacy(legacy, ChangingScope.class));
        assertEquals(true, scope.getEmbedded(List.of("settings", "enabled"), Boolean.class));
    }

    @Test
    void anErrorThrownByASubclassConstructorIsNotReportedAsAConversionFailure() {
        final var document = new BsonDocument("v", new BsonJavaScript("x"));

        assertThrows(StackOverflowError.class, () -> decodeValue(document, ErrorCode.class));
        assertInstanceOf(IOException.class, assertThrows(IllegalArgumentException.class, () -> decodeValue(document, CheckedCode.class)).getCause());
    }

    @Test
    void literalFieldNamesAndEmptyDottedSegmentsArePreserved() {
        assertEquals(List.of("name"), MongoDBBase.splitPath("name"));
        assertEquals(List.of("", "a", "", "b", ""), MongoDBBase.splitPath(".a..b."));
    }

    @Test
    void convertBsonValueCoversDateTimeArrayTextBlankBoundArraysDecimalSourcesEpochsAndCyclicGuards() {
        // Bound date-time collection receiving JSON array text hits dateTimeCollectionOfText array branch (L4161-4168)
        final LocalDates parsedDates = MongoDBBase.convertBsonValue("[\"2020-01-01\", \"2020-01-02\"]", LocalDates.class);
        assertEquals(List.of(LocalDate.of(2020, 1, 1), LocalDate.of(2020, 1, 2)), parsedDates);
        assertEquals(List.of(), MongoDBBase.convertBsonValue("[]", LocalDates.class));

        // Blank string into array of bound collection returns null via N.convert(null, targetType) (L5529, L5536)
        assertNull(MongoDBBase.convertBsonValue("", BoundLongList[].class));
        assertEquals(List.of("   "), MongoDBBase.convertBsonValue("   ", BoundStringList.class));
        assertNull(MongoDBBase.convertBsonValue("   ", BoundLongList.class));

        // plainNumbers bulk path across decimal/integral/date/non-numeric and invalid 'n' token (L3476-3487)
        assertArrayEquals(new Double[] { 1.0, 2.5, -300.0, 40.0, null }, MongoDBBase.convertBsonValue("[1, +2.5, -3e2, 4E1, null]", Double[].class));
        assertArrayEquals(new Float[] { 1.5f }, MongoDBBase.convertBsonValue("[1.5]", Float[].class));
        assertArrayEquals(new BigDecimal[] { new BigDecimal("1.5") }, MongoDBBase.convertBsonValue("[1.5]", BigDecimal[].class));
        assertArrayEquals(new Short[] { (short) 2 }, MongoDBBase.convertBsonValue("[2]", Short[].class));
        assertArrayEquals(new Byte[] { (byte) 3 }, MongoDBBase.convertBsonValue("[3]", Byte[].class));
        assertArrayEquals(new BigInteger[] { BigInteger.TEN }, MongoDBBase.convertBsonValue("[10]", BigInteger[].class));
        assertArrayEquals(new LocalDate[] { LocalDate.of(1970, 1, 1) }, MongoDBBase.convertBsonValue("[0]", LocalDate[].class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("[1, nope]", Integer[].class));

        // BsonDouble -> Decimal128 (L5583) and exactDecimalSource short-circuit branches (L5632-5636)
        assertEquals(new Decimal128(new BigDecimal("1.5")), MongoDBBase.convertBsonValue(new BsonDouble(1.5), Decimal128.class));
        final Decimal128 dec = new Decimal128(new BigDecimal("42"));
        assertEquals("42", MongoDBBase.convertBsonValue(dec, CharSequence.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(dec, Boolean.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(dec, boolean.class));
        assertEquals(42.0d, MongoDBBase.convertBsonValue(dec, double.class));
        assertEquals(42.0f, MongoDBBase.convertBsonValue(dec, Float.class));
        assertEquals(42.0f, MongoDBBase.convertBsonValue(dec, float.class));
        assertArrayEquals(new Object[] { dec }, MongoDBBase.convertBsonValue(dec, Object[].class));
        assertEquals(List.of(dec), MongoDBBase.convertBsonValue(dec, List.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(dec, Map.class));
        assertThrows(RuntimeException.class, () -> MongoDBBase.convertBsonValue(Decimal128.NaN, Long.class));
        assertThrows(RuntimeException.class, () -> MongoDBBase.convertBsonValue(Decimal128.POSITIVE_INFINITY, Long.class));
        assertEquals(Double.NaN, MongoDBBase.convertBsonValue(Decimal128.NaN, Double.class));
        assertEquals(Double.POSITIVE_INFINITY, MongoDBBase.convertBsonValue(Decimal128.POSITIVE_INFINITY, Double.class));

        // Additional convertBsonValue branch targets (L5378, L5404, L5476, L5481, L5485, L5516-5517)
        assertEquals(Year.of(2020), MongoDBBase.convertBsonValue(Year.of(2020), Year.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new BsonArray(), BsonInt32.class));
        assertArrayEquals(new int[] { 1, 2 }, MongoDBBase.convertBsonValue(List.of(1, 2), int[].class));
        final String[] alreadyStrings = new String[] { "a" };
        assertSame(alreadyStrings, MongoDBBase.convertBsonValue(alreadyStrings, Object[].class));
        assertArrayEquals(new Number[] { 1 }, MongoDBBase.convertBsonValue(new int[] { 1 }, Number[].class));
        assertArrayEquals(new Number[] { 123 }, MongoDBBase.convertBsonValue(123, Number[].class));
        assertArrayEquals(new Number[] { 123 }, MongoDBBase.convertBsonValue("123", Number[].class));
        assertArrayEquals(new String[] { "1" }, MongoDBBase.convertBsonValue(new int[] { 1 }, String[].class));

        // fitsEpochMillis across all integral/floating Number types and boundary doubles (L4342, L4376, L4380)
        final LongAdder longAdder = new LongAdder();
        longAdder.add(1000L);
        final LongAccumulator longAcc = new LongAccumulator(Long::sum, 1000L);
        final DoubleAdder doubleAdder = new DoubleAdder();
        doubleAdder.add(1000.0);
        final DoubleAccumulator doubleAcc = new DoubleAccumulator(Double::sum, 1000.0);
        final Number customAt2Pow63 = new Number() {
            private static final long serialVersionUID = 1L;

            @Override
            public int intValue() {
                return 0;
            }

            @Override
            public long longValue() {
                return Long.MAX_VALUE;
            }

            @Override
            public float floatValue() {
                return 9.223372036854775807E18f;
            }

            @Override
            public double doubleValue() {
                return 9.223372036854775807E18;
            }
        };
        for (final Number n : List.of((short) 1000, (byte) 10, 1000.0f, new AtomicInteger(1000), new AtomicLong(1000L), longAdder, longAcc,
                com.landawn.abacus.util.MutableLong.of(1000L), com.landawn.abacus.util.MutableInt.of(1000),
                com.landawn.abacus.util.MutableShort.of((short) 1000), com.landawn.abacus.util.MutableByte.of((byte) 10), doubleAdder, doubleAcc,
                com.landawn.abacus.util.MutableDouble.of(1000.0), com.landawn.abacus.util.MutableFloat.of(1000.0f))) {
            assertNotNull(MongoDBBase.convertBsonValue(n, Instant.class));
        }
        // A custom Number can saturate longValue() even though its floating value is out of range.
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(customAt2Pow63, Instant.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(customAt2Pow63, LocalDate.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(9.223372036854775807E18, Instant.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(Double.NEGATIVE_INFINITY, Instant.class));

        // writtenTextClassOf / nonTextValue (L5824, L5849)
        assertEquals(Year.of(2020), MongoDBBase.convertBsonValue((short) 2020, Year.class));
        assertEquals(Year.of(10), MongoDBBase.convertBsonValue((byte) 10, Year.class));
        assertEquals(Year.of(2021), MongoDBBase.convertBsonValue(BigInteger.valueOf(2021), Year.class));
        assertEquals(Year.of(2022), MongoDBBase.convertBsonValue(new AtomicInteger(2022), Year.class));
        assertEquals(Year.of(2023), MongoDBBase.convertBsonValue(new AtomicLong(2023), Year.class));
        assertEquals(ZoneOffset.ofTotalSeconds(3600), MongoDBBase.convertBsonValue((short) 3600, ZoneOffset.class));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(Boolean.TRUE, Year.class)).getMessage()
                .contains("an integral number or text"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(Boolean.TRUE, ZoneOffset.class)).getMessage()
                .contains("an integral number or text"));

        // legacyTimeZone rejections (L5804)
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Document("ID", "UTC"), TimeZone.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Document("rawOffset", 0).append("_id", 123), TimeZone.class));

        // checkAcyclicBsonValue / isCyclicOrTooDeep (L5652, L5671, L5693, L5700, L5718)
        final BsonDocument cyclicBson = new BsonDocument();
        cyclicBson.put("self", cyclicBson);
        final BsonJavaScriptWithScope cyclicJs = new BsonJavaScriptWithScope("fn()", cyclicBson);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(cyclicJs, BsonDocument.class));

        final Map<Object, Object> cyclicKeyMap = new java.util.IdentityHashMap<>();
        cyclicKeyMap.put(cyclicKeyMap, "v");
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(cyclicKeyMap, BsonDocument.class));

        List<Object> deep = new ArrayList<>();
        for (int i = 0; i < 270; i++) {
            final List<Object> next = new ArrayList<>();
            next.add(deep);
            deep = next;
        }
        final List<Object> tooDeep = deep;
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(tooDeep, BsonArray.class));

        // Mixed Document/BsonDocument rows in toList (L6275, L6282, L6529, L6533, L6856-6865)
        assertThrows(IllegalArgumentException.class,
                () -> read(SimpleTimeZone.class, new Document("_id", 1), new Document("_id", 2), new Document("tz", "UTC")));

        assertEquals(List.of(Map.of("a", 1L), Map.of("a", 2L), Map.of("a", 3L)),
                read(BoundStringLongMap.class, new Document("a", 1), new BsonDocument("a", new BsonInt32(2)), new Document("a", 3)));

        // decodedRows mixed Document/BsonDocument/Document through extractData (L6529, L6533)
        final var mixedNativeDs = MongoDBBase.extractData(null, List.of(new Document("a", 1), new BsonDocument("a", new BsonInt32(2)), new Document("a", 3)),
                BoundStringLongMap.class);
        assertEquals(List.of(1L, 2L, 3L), mixedNativeDs.getColumn("a"));

        // isScalarRow Binary/Code/Symbol subclasses (L6856, L6859-6860)
        assertEquals(List.of(new BinarySub((byte) 0, new byte[] { 1 })), read(BinarySub.class, new Binary(new byte[] { 1 })));
        assertEquals(List.of(new CodeSub("x")), read(CodeSub.class, new Code("x")));
        assertEquals(List.of(new SymbolSub("s")), read(SymbolSub.class, new Symbol("s")));

        assertEquals(List.of(new BsonBinary(new byte[] { 1 })), read(BsonBinary.class, new Binary(new byte[] { 1 })));
        assertEquals(List.of(new BsonJavaScript("x")), read(BsonJavaScript.class, new Code("x")));
        assertEquals(List.of(new BsonSymbol("s")), read(BsonSymbol.class, new Symbol("s")));
        assertEquals(List.of(new BsonString("UTC")), read(BsonString.class, TimeZone.getTimeZone("UTC")));
        assertEquals(List.of(1), read(Integer.class, new BsonDocument("a", new BsonInt32(1))));
        assertThrows(IllegalArgumentException.class, () -> read(Integer.class, new BsonArray(List.of(new BsonInt32(1)))));
        assertEquals("abc", read(Pattern.class, new BsonRegularExpression("abc")).get(0).pattern());
        assertEquals(new BSONTimestamp(10, 2), read(BSONTimestamp.class, new BsonTimestamp(10, 2)).get(0));
    }

    // ---- Helpers ----

    private static <T> List<T> read(final Class<T> target, final Object... rows) {
        @SuppressWarnings("unchecked")
        final MongoIterable<Object> source = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(source, Arrays.asList(rows));
        return MongoDBBase.toList(source, target);
    }

    private static Containers containers(final String name, final Object value) {
        return MongoDBBase.toEntity(new Document(name, value), Containers.class);
    }

    private static void assertExactlyIllegalArgument(final Executable executable) {
        MongoDBBaseTestFixtures.assertExactlyIllegalArgument(executable);
    }

    private static void assertIae(final String expectedFragment, final Executable call) {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, call);
        assertTrue(ex.getMessage().contains(expectedFragment), () -> "Expected '" + expectedFragment + "' in: " + ex.getMessage());
    }

    private static <T> T decodeLegacy(final Document value, final Class<T> type) {
        try (var reader = new BsonDocumentReader(new BsonDocument("v", value.toBsonDocument()))) {
            reader.readStartDocument();
            reader.readName();
            return new MongoDBBase.GeneralCodec<>(type).decode(reader, DecoderContext.builder().build());
        }
    }

    private static <T> T decodeValue(final BsonDocument document, final Class<T> type) {
        try (var reader = new BsonDocumentReader(document)) {
            reader.readStartDocument();
            reader.readBsonType();
            reader.readName();
            return new MongoDBBase.GeneralCodec<>(type).decode(reader, DecoderContext.builder().build());
        }
    }

    // ---- Fixture types ----

    public static class BeanRow {
        private String value;

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    public static class Address {
        public String city;
        public Integer zip;
    }

    public static class Children extends ArrayList<Children> {
        private static final long serialVersionUID = 1L;
    }

    public static class TextBinary extends Binary {
        private static final long serialVersionUID = 1L;

        public TextBinary(final byte[] data) {
            super(data);
        }
    }

    public static class Containers {
        public String[] array;
        public List<String> list;
        public List<Object> objects;
        public List<Pattern> patterns;
        public Children children;
        public SequencedSet<Long> set;
        public SequencedCollection<Long> sequence;
        public ArrayBlockingQueue<Long> queue;
        public CopyOnWriteArrayList<String> snapshot;
        public CharSequence[] texts;
        public List<Binary> binaries;
        public SequencedSet<Binary> binarySet;
        public List<BsonBinary> bsonBinaries;
        public List<TextBinary> textBinaries;
        public List<Date[]> dateArrays;
        public Optional<Object[]> optionalArray;
        public Map<String, BsonTimestamp[]> timestampArrays;
        public Date[][] dateMatrix;
    }

    public record Fields(String[] array, Map<String, Object> map, Address address, List<Address> addresses) {
    }

    public static class LongList extends ArrayList<Long> {
    }

    public static class LongMap extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class Properties {
        public Map<String, Object> map;
        public Address address;
        public List<Address> addresses;
        public Address[] array;
        public List<Document> documents;
        public Set<Optional<Map<String, Object>>> optionalMaps;
        public LongMap[] longMaps;
        public List<List<Address>> nested;
        @Type("JSON<com.landawn.abacus.da.mongodb.MongoDBBaseScalarConversionTest.Address>")
        public Address json;
        public List<Object> objects;
        public Object object;
    }

    public static class BigDecList extends ArrayList<BigDecimal> {
        private static final long serialVersionUID = 1L;
    }

    public static class IntList extends ArrayList<Integer> {
        private static final long serialVersionUID = 1L;
    }

    public static class StrList extends ArrayList<String> {
        private static final long serialVersionUID = 1L;
    }

    public static class ColumnId {
        @Column("_id")
        private Long key;

        public Long getKey() {
            return key;
        }

        public void setKey(final Long key) {
            this.key = key;
        }
    }

    public static class NamedId {
        private UUID _id;

        public UUID get_id() {
            return _id;
        }

        public void set_id(final UUID _id) {
            this._id = _id;
        }
    }

    public static class NumericId {
        @Id
        private long id;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }
    }

    public record RecordId(@Column("_id") long key, String name) {
    }

    public record TextIdRecord(String _id) {
    }

    public static class BsonId {
        @Column("_id")
        public BsonObjectId key;
    }

    public static class BsonValueId {
        @Column("_id")
        public BsonValue key;
    }

    public record CharsId(@Column("_id") CharSequence key) {
    }

    public static class ListId {
        @Column("_id")
        public List<ObjectId> key;
    }

    public record WrappedId(@Column("_id") Optional<String> key) {
    }

    public static class Codecs {
        @Type("List<Base64Encoded>")
        public List<byte[]> bytes;
        @Type("List<JSON<List<Long>>>")
        public List<List<Long>> lists;
        @Type("List<JSON<List<String>>>")
        public List<List<String>> texts;
        @Type("XML<List<Long>>")
        public List<Long> xml;
        @Type("List<XML<List<Long>>>")
        public List<List<Long>> xmls;
    }

    public static class NumberBean {
        private Number number;
        private List<Number> numbers;

        public Number getNumber() {
            return number;
        }

        public void setNumber(final Number number) {
            this.number = number;
        }

        public List<Number> getNumbers() {
            return numbers;
        }

        public void setNumbers(final List<Number> numbers) {
            this.numbers = numbers;
        }
    }

    public record Amounts(Optional<Number> total, List<Optional<Number>> values) {
    }

    public static class DecimalBean {
        private Decimal128 amount;

        public Decimal128 getAmount() {
            return amount;
        }

        public void setAmount(final Decimal128 amount) {
            this.amount = amount;
        }
    }

    public static class OptionalDecimalBean {
        private Optional<Decimal128> amount;

        public Optional<Decimal128> getAmount() {
            return amount;
        }

        public void setAmount(final Optional<Decimal128> amount) {
            this.amount = amount;
        }
    }

    public static class DecimalContainerBean {
        private Decimal128 d;
        private Optional<Decimal128> od;
        private List<Decimal128> ld;

        public Decimal128 getD() {
            return d;
        }

        public void setD(final Decimal128 d) {
            this.d = d;
        }

        public Optional<Decimal128> getOd() {
            return od;
        }

        public void setOd(final Optional<Decimal128> od) {
            this.od = od;
        }

        public List<Decimal128> getLd() {
            return ld;
        }

        public void setLd(final List<Decimal128> ld) {
            this.ld = ld;
        }
    }

    public static class TimestampBean {
        private BSONTimestamp ts;
        private List<BSONTimestamp> list;
        private Optional<BSONTimestamp> opt;
        private TimestampInner inner;

        public BSONTimestamp getTs() {
            return ts;
        }

        public void setTs(final BSONTimestamp ts) {
            this.ts = ts;
        }

        public List<BSONTimestamp> getList() {
            return list;
        }

        public void setList(final List<BSONTimestamp> list) {
            this.list = list;
        }

        public Optional<BSONTimestamp> getOpt() {
            return opt;
        }

        public void setOpt(final Optional<BSONTimestamp> opt) {
            this.opt = opt;
        }

        public TimestampInner getInner() {
            return inner;
        }

        public void setInner(final TimestampInner inner) {
            this.inner = inner;
        }
    }

    public static class TimestampInner {
        private BSONTimestamp ts;

        public BSONTimestamp getTs() {
            return ts;
        }

        public void setTs(final BSONTimestamp ts) {
            this.ts = ts;
        }
    }

    public record Documents(BsonDocument document, Optional<RawBsonDocument> wrapped, Map<String, Long> counts) {
    }

    public static class TemporalFields {
        public Instant instant;
        public Optional<Instant> wrapped;
        public SimpleTimeZone zone;
    }

    public record BinaryGroups(List<Optional<byte[]>> bytes, List<List<ByteBuffer>> buffers, Optional<List<Optional<ByteBuffer>>> wrapped) {
    }

    public static class WrappedBuffers extends ArrayList<Optional<ByteBuffer>> {
        private static final long serialVersionUID = 1L;
    }

    public static class Dates extends ArrayList<LocalDate> {
        private static final long serialVersionUID = 1L;
    }

    public static class LongValues extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    @Data
    public static class Payload {
        private LocalDate date;
        private List<List<LocalDate>> days;
        private Map<String, Object> raw;
        private byte[][] data;
        private Set<ByteBuffer> unique;
        private LinkedList<ByteBuffer> sequence;
        private TreeMap<String, ByteBuffer> sorted;
    }

    public static class MyBinary extends Binary {
        private static final long serialVersionUID = 1L;

        public MyBinary(final byte type, final byte[] data) {
            super(type, data);
        }
    }

    public static class MyBinaryBean {
        private MyBinary bin;
        private List<MyBinary> bins;
        private Optional<MyBinary> maybe;

        public MyBinary getBin() {
            return bin;
        }

        public void setBin(final MyBinary bin) {
            this.bin = bin;
        }

        public List<MyBinary> getBins() {
            return bins;
        }

        public void setBins(final List<MyBinary> bins) {
            this.bins = bins;
        }

        public Optional<MyBinary> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<MyBinary> maybe) {
            this.maybe = maybe;
        }
    }

    public static class ReorderedScope extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public ReorderedScope(final String code, final Document scope) {
            super(code, scope);
            final Document settings = scope.getList("settings", Document.class).getFirst();
            settings.put("first", settings.remove("first"));
        }
    }

    public static class ValidScope extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public ValidScope(final String code, final Document scope) {
            super(code, scope);
        }
    }

    public static class ExtraScope extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public ExtraScope(final String code) {
            super(code, new Document("injected", true));
        }
    }

    public static class EnlargedList extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public EnlargedList(final String code, final Document scope) {
            super(code, scope);
            scope.getList("flags", String.class).add("added");
        }
    }

    public static class ChangedScript extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public ChangedScript(final String code, final Document scope) {
            super(code, scope);
            scope.get("nested", CodeWithScope.class).getScope().put("enabled", false);
        }
    }

    public static class ChangingScope extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public ChangingScope(final String code, final Document scope) {
            super(code, scope);
            scope.get("settings", Document.class).remove("enabled");
        }
    }

    public static class ChangedCode extends Code {
        private static final long serialVersionUID = 1L;

        public ChangedCode(final String code) {
            super(code + "x");
        }
    }

    public static class ChangedSymbol extends Symbol {
        private static final long serialVersionUID = 1L;

        public ChangedSymbol(final String symbol) {
            super(symbol + "x");
        }
    }

    public record Script(ChangingScope value) {
    }

    public static class ErrorCode extends Code {
        private static final long serialVersionUID = 1L;

        public ErrorCode(final String code) {
            super(code);
            throw new StackOverflowError();
        }
    }

    public static class CheckedCode extends Code {
        private static final long serialVersionUID = 1L;

        public CheckedCode(final String code) throws IOException {
            super(code);
            throw new IOException("checked");
        }
    }

    public static class LocalDates extends ArrayList<LocalDate> {
        private static final long serialVersionUID = 1L;
    }

    public static class BoundLongList extends ArrayList<Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class BoundStringList extends ArrayList<String> {
        private static final long serialVersionUID = 1L;
    }

    public static class BoundStringLongMap extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class BinarySub extends Binary {
        private static final long serialVersionUID = 1L;

        public BinarySub(final byte type, final byte[] data) {
            super(type, data);
        }
    }

    public static class CodeSub extends Code {
        private static final long serialVersionUID = 1L;

        public CodeSub(final String code) {
            super(code);
        }
    }

    public static class SymbolSub extends Symbol {
        public SymbolSub(final String symbol) {
            super(symbol);
        }
    }
}
