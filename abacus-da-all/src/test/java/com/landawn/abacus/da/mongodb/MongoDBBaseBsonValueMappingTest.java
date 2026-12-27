/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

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
import static org.mockito.Mockito.mock;

import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;
import java.util.regex.Pattern;

import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonBoolean;
import org.bson.BsonDateTime;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonJavaScript;
import org.bson.BsonJavaScriptWithScope;
import org.bson.BsonMinKey;
import org.bson.BsonNull;
import org.bson.BsonNumber;
import org.bson.BsonObjectId;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonSymbol;
import org.bson.BsonTimestamp;
import org.bson.BsonUndefined;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.RawBsonArray;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.types.BSONTimestamp;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;
import com.mongodb.BasicDBObject;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoIterable;

/**
 * Tests for {@link MongoDBBase} native BSON value mapping: {@link BsonValue}, {@link BsonDocument},
 * {@link RawBsonDocument}, {@link BsonArray}, {@link RawBsonArray}, {@link Binary}, {@link Code},
 * {@link CodeWithScope}, {@link Symbol}, and legacy BSON-value document decoding across {@code toEntity},
 * {@code convertBsonValue}, {@code readRow}, {@code toList}, and {@code extractData}.
 */
class MongoDBBaseBsonValueMappingTest {

    private static final ObjectId ID = new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);
    private static final Date DATE = new Date(0);

    // ---- Native BsonValue fields inside in-memory Documents ----

    @Test
    void nativeScalarsSupplyTheirJavaValues() {
        assertEquals("x", item("text", new BsonString("x")).text);
        assertEquals("3", item("text", new BsonInt32(3)).text);
        assertEquals(3, item("count", new BsonInt32(3)).count);
        assertEquals(4L, item("total", new BsonInt32(4)).total);
        assertEquals(new BigDecimal("2.50"), item("price", new BsonDecimal128(Decimal128.parse("2.50"))).price);
        assertEquals(LocalDate.of(1970, 1, 2), item("day", new BsonDateTime(86_400_000L)).day);
        assertArrayEquals(new byte[] { 1, 2 }, item("data", new BsonBinary(new byte[] { 1, 2 })).data);
        assertEquals("n", item("note", new BsonString("n")).note.get());
        assertEquals(5L, item("limit", new BsonInt64(5)).limit.get());
    }

    @Test
    void typedContainersConvertEachNativeEntry() {
        final BsonDocument counts = new BsonDocument("a", new BsonInt32(1)).append("b", BsonNull.VALUE);
        final Map<String, Integer> read = item("counts", counts).counts;
        assertEquals(1, read.get("a"));
        assertNull(read.get("b"));
        assertEquals(Map.of("g", List.of(1L, 2L)), item("groups", new BsonDocument("g", new BsonArray(List.of(new BsonInt32(1), new BsonInt64(2))))).groups);
        assertEquals(List.of("x", "7"), item("tags", new BsonArray(List.of(new BsonString("x"), new BsonInt32(7)))).tags);
        assertEquals(List.of("x"), item("tags", new BsonString("x")).tags);
        assertArrayEquals(new Integer[] { 1, null }, item("sizes", Arrays.asList(new BsonInt32(1), BsonNull.VALUE)).sizes);
        assertEquals(new BsonInt32(1), counts.get("a"), "the source document is not modified");
    }

    @Test
    void recordsAndNestedBeansDecodeNativeValues() {
        final Document fields = new Document("text", new BsonString("x")).append("count", new BsonInt32(3))
                .append("counts", new BsonDocument("a", new BsonInt32(1)))
                .append("note", BsonNull.VALUE);
        assertEquals(new NativeRow("x", 3, Map.of("a", 1), com.landawn.abacus.util.u.Optional.empty()), MongoDBBase.toEntity(fields, NativeRow.class));
    }

    @Test
    void nativeNullsAreAbsentUnlessTheTypeHoldsThem() {
        assertNull(item("text", BsonNull.VALUE).text);
        assertEquals(0, item("count", BsonNull.VALUE).count);
        assertNull(item("counts", BsonNull.VALUE).counts);
        assertFalse(item("note", BsonNull.VALUE).note.isPresent());
        assertFalse(item("limit", BsonNull.VALUE).limit.isPresent());
        assertSame(BsonNull.VALUE, item("nativeNull", BsonNull.VALUE).nativeNull.get());
        assertSame(BsonNull.VALUE, item("any", BsonNull.VALUE).any);
    }

    @Test
    void positionsThatAcceptNativeValuesKeepThem() {
        final BsonString text = new BsonString("x");
        final BsonDocument nested = new BsonDocument("a", text);
        assertSame(text, item("nativeText", text).nativeText);
        assertSame(text, item("any", text).any);
        assertSame(text, item("fields", nested).fields.get("a"));
        assertSame(text, item("document", nested).document.get("a"));
        assertSame(text, item("nativeValues", new BsonArray(List.of(text))).nativeValues.get(0));
    }

    @Test
    void embeddedBeansDecodeOnlyFieldsThatNeedJavaValues() {
        final BsonString text = new BsonString("x");
        final BsonArray entries = new BsonArray(List.of(BsonNull.VALUE, new BsonInt32(7)));
        final BsonDocument source = new BsonDocument("any", text).append("nil", BsonNull.VALUE)
                .append("entries", entries)
                .append("counts", new BsonDocument("a", new BsonInt32(1)))
                .append("text", text);
        for (final BsonDocument row : List.of(source, new RawBsonDocument(source, new BsonDocumentCodec()))) {
            final Envelope result = MongoDBBase.toEntity(new Document("item", row).append("items", List.of(row)), Envelope.class);
            final NativeEmbedded expected = new NativeEmbedded(text, BsonNull.VALUE, entries, Map.of("a", 1), "x");
            assertEquals(expected, result.item());
            assertEquals(List.of(expected), result.items());
        }
    }

    @Test
    void nativeStringInAnEmbeddedBeanCannotSupplyAMap() {
        final BsonDocument source = new BsonDocument("counts", new BsonString("{\"a\":1}"));
        for (final BsonDocument row : List.of(source, new RawBsonDocument(source, new BsonDocumentCodec()))) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("item", row), Envelope.class));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("items", List.of(row)), Envelope.class));
        }
    }

    @Test
    void columnMappedIdentifierIsDecodedFromNativeValues() {
        assertEquals("x", MongoDBBase.toEntity(new Document("_id", new BsonString("x")), TextKey.class).key);
        assertEquals(ID.toHexString(), MongoDBBase.toEntity(new Document("_id", new BsonObjectId(ID)), TextKey.class).key);
        assertNull(MongoDBBase.toEntity(new Document("_id", BsonNull.VALUE), TextKey.class).key);
        assertEquals(5L, MongoDBBase.toEntity(new Document("_id", new BsonInt64(5)), NumberKey.class).key);
        assertEquals(new BsonInt64(5), MongoDBBase.toEntity(new Document("_id", new BsonInt64(5)), NativeKey.class).key);
    }

    @Test
    void incompatibleNativeValuesAreRejected() {
        assertThrows(NumberFormatException.class, () -> item("total", new BsonString("x")));
        assertThrows(IllegalArgumentException.class, () -> item("counts", new BsonInt32(1)));
        assertThrows(IllegalArgumentException.class, () -> item("counts", new BsonString("{\"a\": 1}")));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new BsonString("{}"), TextKey[].class));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.convertBsonValue(1.5, Integer[].class));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.convertBsonValue(new BsonDouble(1.5), Integer[].class));
        assertArrayEquals(new Integer[] { 2 }, MongoDBBase.convertBsonValue(new BsonInt32(2), Integer[].class));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.convertBsonValue(new BsonUndefined(), Integer[].class));
    }

    // ---- Native BsonDocument & RawBsonDocument rows ----

    @Test
    void nativeRowsReadAsTheirDecodedDocuments() {
        final ObjectId id = new ObjectId();
        final BsonDocument row = new BsonDocument("_id", new BsonObjectId(id)).append("name", new BsonString("bob"))
                .append("age", new BsonInt32(5))
                .append("born", new BsonDateTime(0))
                .append("tags", new BsonArray(List.of(new BsonString("a"), new BsonString("b"))))
                .append("address", new BsonDocument("city", new BsonString("Paris")).append("zip", new BsonInt64(7)))
                .append("raw", new BsonInt32(3));

        for (final Person person : read(Person.class, row, RawBsonDocument.parse(row.toJson()))) {
            assertEquals(id.toHexString(), person.id);
            assertEquals("bob", person.name);
            assertEquals(5L, person.age);
            assertEquals(DATE, person.born);
            assertArrayEquals(new String[] { "a", "b" }, person.tags);
            assertEquals("Paris", person.address.city);
            assertEquals(7, person.address.zip);
            assertEquals(new BsonInt32(3), person.raw);
        }
    }

    @Test
    void embeddedNativeDocumentsSupplyDecodedBeanPropertiesAndPreserveNativeTargets() {
        final BsonDocument address = new BsonDocument("city", new BsonString("Paris")).append("zip", new BsonInt64(7));
        for (final BsonDocument nativeRow : List.of(address, new RawBsonDocument(address, new BsonDocumentCodec()))) {
            final Document source = new Document("address", nativeRow).append("addresses", List.of(nativeRow)).append("raw", nativeRow);
            final EmbeddedAddress bean = MongoDBBase.toEntity(source, EmbeddedAddress.class);
            assertEquals("Paris", bean.address().city);
            assertEquals(7, bean.addresses().getFirst().zip);
            assertSame(nativeRow, bean.raw());
            assertSame(nativeRow, source.get("address"));
            assertEquals("Paris", MongoDBBase.convertBsonValue(nativeRow, Address.class).city);
        }

        final BsonDocument cycle = new BsonDocument();
        cycle.put("self", cycle);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("address", cycle), EmbeddedAddress.class));
    }

    @Test
    void theSelectedFieldOfANativeRowIsDecoded() {
        final BsonDocument name = new BsonDocument("_id", new BsonInt32(1)).append("v", new BsonString("bob"));

        assertEquals(Arrays.asList("bob", null, null), read(String.class, name, new BsonDocument("v", BsonNull.VALUE), new BsonDocument()));
        assertEquals(List.of(1L, 2L), read(Long.class, new BsonDocument("v", new BsonInt32(1)), new BsonDocument("v", new BsonInt64(2))));
        assertArrayEquals(new String[] { "a" }, read(String[].class, new BsonDocument("v", new BsonArray(List.of(new BsonString("a"))))).getFirst());
        assertEquals(List.of("x"), read(String.class, new BsonDocument("_id", new BsonString("x"))));
    }

    @Test
    void nativeValuesStayNativeWhereTheTargetAcceptsThem() {
        final BsonString value = new BsonString("bob");
        final BsonDocument row = new BsonDocument("v", value);

        assertSame(value, read(BsonString.class, row).getFirst());
        assertSame(value, read(Comparable.class, row).getFirst());
        assertSame(BsonNull.VALUE, read(BsonNull.class, new BsonDocument("v", BsonNull.VALUE)).getFirst());
        assertSame(value, read(LinkedHashMap.class, row).getFirst().get("v"));
    }

    @Test
    void aNativeFieldFillsAnArrayOrCollectionOfNativeValues() {
        final BsonString text = new BsonString("[1, 2]");

        for (final BsonValue value : List.of(new BsonInt32(5), text, new BsonDateTime(0), new BsonObjectId())) {
            final BsonDocument row = new BsonDocument("_id", new BsonInt32(1)).append("v", value);

            assertArrayEquals(new BsonValue[] { value }, read(BsonValue[].class, row).getFirst());
            assertArrayEquals(new Object[] { value }, read(Object[].class, row).getFirst());
            assertEquals(List.of(value), read(List.class, row).getFirst());
            assertEquals(Set.of(value), read(Set.class, RawBsonDocument.parse(row.toJson())).getFirst());
        }

        assertArrayEquals(new BsonString[] { text }, read(BsonString[].class, new BsonDocument("v", text)).getFirst());
        final List<Object[]> mixed = read(Object[].class, new Document("v", 5), new BsonDocument("v", new BsonInt32(5)));
        assertArrayEquals(new Object[] { 5 }, mixed.getFirst());
        assertArrayEquals(new Object[] { new BsonInt32(5) }, mixed.getLast());
    }

    @Test
    void aNativeNullInsideATypedArrayOrMapIsNull() {
        final BsonArray array = new BsonArray(List.of(new BsonInt32(1), BsonNull.VALUE, new BsonInt64(2)));
        final BsonDocument row = new BsonDocument("v", array);

        for (final BsonDocument each : List.of(row, new RawBsonDocument(row, new BsonDocumentCodec()))) {
            assertArrayEquals(new BsonInt32[] { new BsonInt32(1), null, new BsonInt32(2) }, read(BsonInt32[].class, each).getFirst());
            assertEquals(Arrays.asList(new BsonInt32(1), null, new BsonInt32(2)), read(IntList.class, each).getFirst());
            assertArrayEquals(new BsonValue[] { new BsonInt32(1), BsonNull.VALUE, new BsonInt64(2) }, read(BsonValue[].class, each).getFirst());
        }

        final BsonDocument fields = new BsonDocument("a", BsonNull.VALUE).append("b", new BsonInt64(2));
        final IntMap expected = new IntMap();
        expected.put("a", null);
        expected.put("b", new BsonInt32(2));
        assertEquals(expected, read(IntMap.class, fields).getFirst());
        assertEquals(Arrays.asList(null, new BsonInt32(2)), MongoDBBase.extractData(List.of("a", "b"), List.of(fields), IntMap.class).getRow(0));
    }

    @Test
    void aNativeNullIsNoValueOfAnotherBsonType() {
        final BsonDocument row = new BsonDocument("v", BsonNull.VALUE);

        assertEquals(Collections.singletonList(null), read(BsonString.class, row));
        assertNull(MongoDBBase.extractData(List.of("v"), List.of(row), BsonString.class).get(0, 0));
        assertSame(BsonNull.VALUE, MongoDBBase.extractData(List.of("v"), List.of(row), BsonNull.class).get(0, 0));
        assertSame(BsonNull.VALUE, MongoDBBase.extractData(List.of("v"), List.of(row), BsonValue.class).get(0, 0));
    }

    @Test
    void aNativeCellOfASerializableDatasetIsDecodedNextToADocumentRow() {
        final ObjectId id = new ObjectId();
        final Dataset cells = MongoDBBase.extractData(List.of("v"),
                List.of(new Document("v", 5), new BsonDocument("v", new BsonInt32(5)), new BsonDocument("v", new BsonObjectId(id))), Serializable.class);

        assertEquals(List.of(5, 5, id), cells.getColumn("v"));
    }

    @Test
    void aCyclicNativeRowIsRejected() {
        final BsonDocument row = new BsonDocument();
        row.append("address", row);

        assertThrows(IllegalArgumentException.class, () -> read(Person.class, row));
        final BsonArray array = new BsonArray();
        array.add(array);
        assertThrows(IllegalArgumentException.class, () -> read(String.class, new BsonDocument("v", array)));
    }

    @Test
    void bsonScalarsWithoutGettersAreNotReadThroughTheirDebugText() {
        for (final BsonValue value : List.of(new BsonObjectId(), BsonNull.VALUE, new BsonMinKey(), new BsonTimestamp(1, 2))) {
            final var error = assertThrows(IllegalArgumentException.class, () -> read(String.class, value));
            assertTrue(error.getMessage().startsWith("Cannot convert document"), error.getMessage());
        }
    }

    @Test
    void aDatasetReadsNativeRowsLikeTheirDecodedDocuments() {
        final Document document = new Document("name", "bob").append("age", 5);
        final BsonDocument row = document.toBsonDocument();

        for (final BsonDocument each : List.of(row, RawBsonDocument.parse(row.toJson()))) {
            final Dataset people = MongoDBBase.extractData(List.of("name", "age"), List.of(document, each), Person.class);
            assertEquals(List.of("bob", "bob"), people.getColumn("name"));
            assertEquals(List.of(5L, 5L), people.getColumn("age"));

            assertEquals(List.of("bob"), MongoDBBase.extractData(List.of("name"), List.of(each), String.class).getColumn("name"));
            assertEquals(List.of(5L), MongoDBBase.extractData(List.of("age"), List.of(each), Long.class).getColumn("age"));
            assertEquals(List.of("5"), MongoDBBase.extractData(List.of("name", "age"), List.of(each), String[].class).getColumn("age"));
            assertEquals("bob", ((Holder<?>) MongoDBBase.extractData(List.of("name"), List.of(each), Holder.class).get(0, 0)).value());
        }

        final BsonDocument ages = new BsonDocument("age", new BsonInt32(5));
        assertEquals(List.of(5L), MongoDBBase.extractData(List.of(ages), LongMap.class).getColumn("age"));
        assertEquals(5L, read(LongMap.class, ages).getFirst().get("age"));
    }

    @Test
    void nativePositionalRowsConvertEachFieldRegardlessOfRowOrder() {
        final BsonDocument nativeRow = new BsonDocument("a", BsonNull.VALUE).append("b", new BsonInt64(2));
        final Document decoded = new Document("a", 3).append("b", 4);

        for (final Class<?> type : List.of(BsonInt32[].class, IntList.class)) {
            for (final BsonDocument row : List.of(nativeRow, RawBsonDocument.parse(nativeRow.toJson()))) {
                for (final boolean nativeFirst : new boolean[] { true, false }) {
                    final Dataset data = MongoDBBase.extractData(List.of("b", "a"), nativeFirst ? List.of(row, decoded) : List.of(decoded, row), type);
                    assertEquals(Arrays.asList(new BsonInt32(2), null), data.getRow(nativeFirst ? 0 : 1));
                    assertEquals(List.of(new BsonInt32(4), new BsonInt32(3)), data.getRow(nativeFirst ? 1 : 0));
                }
            }
        }

        final BsonDocument missing = new BsonDocument("s", BsonNull.VALUE);
        final Document text = new Document("s", "123");
        assertEquals(Arrays.asList(null, new BsonString("123")),
                MongoDBBase.extractData(List.of("s"), List.of(missing, text), BsonString[].class).getColumn("s"));
        assertEquals(Arrays.asList(new BsonString("123"), null),
                MongoDBBase.extractData(List.of("s"), List.of(text, missing), BsonString[].class).getColumn("s"));
        assertSame(BsonNull.VALUE, MongoDBBase.extractData(List.of("s"), List.of(missing), BsonValue[].class).get(0, 0));
    }

    @Test
    void nativePositionalRowsWithoutSelectedNamesTakeTheColumnsOfTheFirstRow() {
        final BsonDocument nativeRow = new BsonDocument("a", new BsonInt32(1)).append("b", new BsonInt32(1));
        final BsonDocument reordered = new BsonDocument("b", new BsonInt32(4)).append("a", new BsonInt32(3));
        final BsonDocument partial = new BsonDocument("a", new BsonInt32(5)).append("other", new BsonString("text"));
        final Document decoded = new Document("b", 7).append("a", 6);

        for (final Class<?> type : List.of(BsonInt32[].class, BsonValue[].class, IntList.class, IntSet.class)) {
            for (final BsonDocument row : List.of(nativeRow, RawBsonDocument.parse(nativeRow.toJson()))) {
                final Dataset data = MongoDBBase.extractData(Arrays.asList(null, row, reordered, partial, decoded, new Object[] { new BsonInt32(8), null }),
                        type);

                assertEquals(List.of("a", "b"), data.columnNames(), type::getName);
                assertEquals(Arrays.asList(null, new BsonInt32(1), new BsonInt32(3), new BsonInt32(5), new BsonInt32(6), new BsonInt32(8)), data.getColumn("a"),
                        type::getName);
                assertEquals(Arrays.asList(null, new BsonInt32(1), new BsonInt32(4), null, new BsonInt32(7), null), data.getColumn("b"), type::getName);
            }
        }
    }

    @Test
    void nativePositionalRowsWithoutSelectedNamesConvertLikeSelectedOnes() {
        final BsonDocument row = new BsonDocument("a", new BsonInt64(1)).append("b", BsonNull.VALUE);

        for (final Class<?> type : List.of(BsonInt32[].class, BsonValue[].class, IntList.class)) {
            assertEquals(MongoDBBase.extractData(List.of("a", "b"), List.of(row), type), MongoDBBase.extractData(List.of(row), type), type::getName);
        }

        assertEquals(Arrays.asList(new BsonInt32(1), null), MongoDBBase.extractData(List.of(row), BsonInt32[].class).getRow(0));
        assertEquals(List.of(new BsonInt64(1), BsonNull.VALUE), MongoDBBase.extractData(List.of(row), BsonValue[].class).getRow(0));

        final BsonDocument dotted = new BsonDocument("a.b", new BsonInt32(1));
        final BsonDocument nested = new BsonDocument("a", new BsonDocument("b", new BsonInt32(2)));
        assertEquals(Arrays.asList(new BsonInt32(1), null), MongoDBBase.extractData(List.of(dotted, nested), BsonInt32[].class).getColumn("a.b"));

        for (final Class<?> type : List.of(BsonInt32[].class, IntList.class)) {
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(List.of(new BsonDocument("name", new BsonString("x"))), type));
            assertTrue(failure.getMessage().contains("cannot be converted") || failure.getMessage().contains("BsonInt32"), failure.getMessage());
        }

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(new Document("a", 1), row), BsonInt32[].class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(row), Long[].class));
    }

    @Test
    void aDatasetKeepsNativeValuesForTargetsThatAcceptThem() {
        final BsonString value = new BsonString("bob");
        final List<BsonDocument> rows = List.of(new BsonDocument("name", value));

        for (final Class<?> target : List.of(Map.class, Document.class, BsonDocument.class, BsonString.class, BsonValue.class, Object.class, List.class)) {
            assertSame(value, MongoDBBase.extractData(List.of("name"), rows, target).get(0, 0), target::getName);
        }
    }

    // ---- BSON scalar rows & projection contracts ----

    @Test
    void aMissingProjectionNameFailsWhenTheFirstDocumentArrives() {
        final var mapper = MongoCollectionSupport.scalarMapper(null, String.class);
        assertNull(mapper.apply(null));
        assertThrows(IllegalArgumentException.class, () -> mapper.apply(new Document("value", "x")));
    }

    @Test
    void multipleColumnsAcceptPositionalRowsButRejectAnActualScalar() {
        final var names = List.of("a", "b");
        final var result = MongoDBBase.extractData(names, Arrays.asList(null, List.of("x", "y")), Code.class);
        assertEquals(Arrays.asList(null, "x"), result.getColumn("a"));
        assertEquals(Arrays.asList(null, "y"), result.getColumn("b"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(names, Arrays.asList(null, new Code("x")), Code.class));
    }

    @Test
    void readsTheDriversRegexFlagsAndTimestampComponents() {
        final var patterns = read(Pattern.class, null, new BsonRegularExpression("abc", "im"));
        assertEquals(2, patterns.size());
        assertEquals("abc", patterns.getLast().pattern());
        assertEquals(Pattern.CASE_INSENSITIVE | Pattern.MULTILINE, patterns.getLast().flags());
        assertEquals(List.of(new BSONTimestamp(12, 7)), read(BSONTimestamp.class, new BsonTimestamp(12, 7)));
    }

    @Test
    void readsNumericBsonValuesUsingTheDecimalConversion() {
        assertEquals(List.of(new Decimal128(5), new Decimal128(9007199254740993L), Decimal128.parse("1.200")),
                read(Decimal128.class, new BsonInt32(5), new BsonInt64(9007199254740993L), new BsonString("1.200")));
        assertThrows(IllegalArgumentException.class, () -> read(Decimal128.class, new BsonString("invalid")));
    }

    @Test
    void standaloneAndProjectedValuesShareNumericChecksAndRejectUnrelatedBsonKinds() {
        final var integer = new BsonInt32(42);
        final var longer = new BsonInt64(42);
        assertEquals(List.of(longer, longer), read(BsonInt64.class, integer, longer));
        assertEquals(List.of(longer, longer), read(BsonInt64.class, longer, integer));
        assertThrows(ArithmeticException.class, () -> read(BsonInt32.class, integer, new BsonInt64(Long.MAX_VALUE)));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(integer, BsonString.class));

        for (final var value : List.of(new BsonBinary(new byte[] { 5 }), new BsonRegularExpression("x"), new BsonString("42"))) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(value, BsonInt32.class));
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("n", value), BsonInt32.class));
            assertThrows(IllegalArgumentException.class, () -> read(BsonInt32.class, new BsonDocument("n", value)));
            assertThrows(IllegalArgumentException.class, () -> read(BsonInt32.class, integer, value));
        }
    }

    @Test
    void anAlreadyDecodedFirstRowMayBeFollowedByItsBsonFormAndViceVersa() {
        final var first = new Code("a");
        final var nativeRow = new BsonJavaScript("b");
        final var rows = read(Code.class, first, nativeRow);
        assertSame(first, rows.getFirst());
        assertEquals("b", rows.getLast().getCode());
        assertEquals(List.of("b", "a"), read(ScriptCode.class, nativeRow, first).stream().map(Code::getCode).toList());
        final var bson = read(BsonValue.class, nativeRow, first);
        assertSame(nativeRow, bson.getFirst());
        assertEquals(new BsonJavaScript("a"), bson.getLast());
        assertEquals(List.of(new BsonSymbol("sym")), read(BsonValue.class, new Symbol("sym")));
        assertEquals(List.of(new Symbol("sym")), read(Symbol.class, new BsonSymbol("sym")));
        assertEquals(List.of(new BsonString("UTC")), read(BsonString.class, TimeZone.getTimeZone("UTC")));
    }

    @Test
    void preservesTheBinarySubtypeAndRejectsIncompatibleScalars() {
        final var binary = new BsonBinary((byte) 0x80, new byte[] { 1, 2 });
        assertEquals(new Binary(binary.getType(), binary.getData()), read(Binary.class, binary).getFirst());
        for (final Object value : List.of(new BsonString("x"), new BsonInt32(3), new Symbol("s"), new Code("f()"), binary)) {
            final var error = assertThrows(IllegalArgumentException.class, () -> read(String.class, "first", value));
            assertTrue(error.getMessage().startsWith("Cannot convert document"), error.getMessage());
        }
        assertThrows(IllegalArgumentException.class, () -> read(Integer.class, new BsonInt32(3)));
        assertThrows(IllegalArgumentException.class, () -> read(Code.class, new BsonString("f()")));
        final var bad = new Binary(binary.getData());
        final var error = assertThrows(IllegalArgumentException.class, () -> read(Code.class, new Code("first"), bad));
        assertTrue(error.getMessage().startsWith("Cannot convert document: " + bad), error.getMessage());
    }

    // ---- BSON value rows treated as scalars in extractData & toList ----

    @Test
    void bsonValueTypesWithGettersAreBeanClasses() {
        assertTrue(Beans.isBeanClass(Binary.class));
        assertTrue(Beans.isBeanClass(Code.class));
        assertTrue(Beans.isBeanClass(Symbol.class));
        assertTrue(Beans.isBeanClass(BsonString.class));
    }

    @Test
    void mapTargetWithSelectedColumnsReadsBsonValueRowsAsScalars() {
        final Binary binary = new Binary(new byte[] { 1, 2 });
        final Code code = new Code("function() {}");
        final Symbol symbol = new Symbol("sym");
        final BsonString bsonString = new BsonString("text");
        final BsonInt32 bsonInt = new BsonInt32(7);

        final Dataset dataset = MongoDBBase.extractData(List.of("v"), Arrays.asList(new Document("v", 1), binary, code, symbol, bsonString, bsonInt),
                Map.class);
        final List<Map> rows = dataset.toList(Map.class);

        assertEquals(6, rows.size());
        assertEquals(1, rows.get(0).get("v"));
        assertSame(binary, rows.get(1).get("v"));
        assertSame(code, rows.get(2).get("v"));
        assertSame(symbol, rows.get(3).get("v"));
        assertSame(bsonString, rows.get(4).get("v"));
        assertSame(bsonInt, rows.get(5).get("v"));
    }

    @Test
    void mapTargetWithoutSelectedColumnsRejectsBsonValueRowsLikeOtherScalars() {
        final List<?> rows = Arrays.asList(new Document("v", 1), new Binary(new byte[] { 1, 2 }));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(null, rows, Map.class));
        assertTrue(e.getMessage().contains("Binary"), e.getMessage());
    }

    @Test
    void beanTargetPassesBsonValueRowsThroughInsteadOfCopyingThemIntoEmptyBeans() {
        final Binary binary = new Binary(new byte[] { 1, 2 });

        List<Map> rows = MongoDBBase.extractData(List.of("v"), Arrays.asList(new Document("v", binary), binary), ValueHolderBean.class).toList(Map.class);
        assertEquals(2, rows.size());
        assertSame(binary, rows.get(0).get("v"));
        assertSame(binary, rows.get(1).get("v"));

        final ValueHolderBean holder = new ValueHolderBean();
        holder.setV(binary);
        rows = MongoDBBase.extractData(List.of("v"), Arrays.asList(holder, binary), ValueHolderBean.class).toList(Map.class);
        assertEquals(2, rows.size());
        assertSame(binary, rows.get(0).get("v"));
        assertSame(binary, rows.get(1).get("v"));
    }

    @Test
    void bsonContainersAreStillMapsAndCollections() {
        final BsonDocument bsonDocument = new BsonDocument("v", new BsonInt32(1));
        final List<Map> rows = MongoDBBase.extractData(List.of("v"), Arrays.asList(new Document("v", 0), bsonDocument), Map.class).toList(Map.class);

        assertEquals(2, rows.size());
        assertEquals(new BsonInt32(1), rows.get(1).get("v"));

        final List<?> positional = Arrays.asList(new Document("v", 0), new BsonArray(List.of(new BsonInt32(2))));
        assertEquals(new BsonInt32(2), MongoDBBase.extractData(List.of("v"), positional, Map.class).toList(Map.class).get(1).get("v"));
    }

    @Test
    void toListRejectsUnwrappableBsonValueRowsAndStillConvertsBinary() {
        final List<Object[]> rejected = List.of(new Object[] { new BsonString("x"), String.class }, new Object[] { new Code("f()"), String.class },
                new Object[] { new Symbol("s"), String.class }, new Object[] { new BsonInt32(5), Integer.class });

        for (final Object[] c : rejected) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> read((Class<?>) c[1], c[0]), String.valueOf(c[0]));
            assertTrue(e.getMessage().startsWith("Cannot convert document"), e.getMessage());
        }

        assertArrayEquals(new byte[] { 1, 2 }, read(byte[].class, new Binary(new byte[] { 1, 2 })).get(0));
    }

    @Test
    void firstRowOrPositionalFirstRowReadsBsonValueRowsAsScalars() {
        final Binary binary = new Binary(new byte[] { 1, 2 });
        final Code code = new Code("f()");

        final List<Object[]> positional = MongoDBBase.extractData(List.of("v"), Arrays.asList(new Object[] { 1 }, binary, null, code), Object[].class)
                .toList(Object[].class);
        assertEquals(4, positional.size());
        assertEquals(1, positional.get(0)[0]);
        assertSame(binary, positional.get(1)[0]);
        assertSame(code, positional.get(3)[0]);

        final List<Map> maps = MongoDBBase.extractData(List.of("v"), Arrays.asList(binary, new Object[] { 2 }), Map.class).toList(Map.class);
        assertSame(binary, maps.get(0).get("v"));
        assertEquals(2, maps.get(1).get("v"));

        final IllegalArgumentException noColumns = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(null, List.of(binary), Map.class));
        assertTrue(noColumns.getMessage().contains("without selectPropNames"), noColumns.getMessage());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("a", "b"), List.of(binary), Object[].class));

        assertEquals("str", MongoDBBase.extractData(List.of("v"), List.of("str"), Map.class).toList(Map.class).get(0).get("v"));
    }

    @Test
    void documentFirstRowWithObjectArrayTargetReadsBsonValueRowAsScalar() {
        final Binary binary = new Binary(new byte[] { 1, 2 });
        final Code code = new Code("f()");

        final List<Object[]> rows = MongoDBBase.extractData(List.of("v"), Arrays.asList(new Document("v", 1), binary, code), Object[].class)
                .toList(Object[].class);

        assertEquals(3, rows.size());
        assertEquals(1, rows.get(0)[0]);
        assertSame(binary, rows.get(1)[0]);
        assertSame(code, rows.get(2)[0]);
    }

    // ---- BsonDocument, RawBsonDocument & RawBsonArray row / value conversions ----

    @Test
    void readRowBsonDocumentRowTypeEncodesTheRow() {
        final ObjectId id = new ObjectId();
        final BsonDocument row = MongoDBBase.readRow(new Document("_id", id).append("a", 1).append("s", "x"), BsonDocument.class);

        assertEquals(new BsonObjectId(id), row.get("_id"));
        assertEquals(new BsonInt32(1), row.get("a"));
        assertEquals(new BsonString("x"), row.get("s"));
    }

    @Test
    void readRowRawBsonDocumentRowTypeEncodesTheRow() {
        final ObjectId id = new ObjectId();
        final RawBsonDocument row = MongoDBBase.readRow(new Document("_id", id).append("a", 1), RawBsonDocument.class);

        assertEquals(new BsonObjectId(id), row.get("_id"));
        assertEquals(new BsonInt32(1), row.get("a"));
    }

    @Test
    void readRowOtherBsonDocumentSubclassIsRejectedClearly() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.readRow(new Document("a", 1), CustomBsonDocument.class));
        assertTrue(e.getMessage().contains("BsonDocument and RawBsonDocument"));
    }

    @Test
    void toListBsonDocumentRowTypesEncodeEveryRow() {
        final Map<String, Object> plainMap = new LinkedHashMap<>();
        plainMap.put("b", "y");

        final List<BsonDocument> bson = read(BsonDocument.class, new Document("a", 1), plainMap);
        assertEquals(List.of(new BsonDocument("a", new BsonInt32(1)), new BsonDocument("b", new BsonString("y"))), bson);

        final List<RawBsonDocument> raw = read(RawBsonDocument.class, new Document("a", 1), plainMap);
        assertEquals(new BsonInt32(1), raw.get(0).get("a"));
        assertEquals(new BsonString("y"), raw.get(1).get("b"));
    }

    @Test
    void toListBeanRowsRequestedAsBsonDocumentEncodeTheBeanProperties() {
        final CityBean address = new CityBean();
        address.setCity("Paris");

        assertEquals(List.of(new BsonDocument("city", new BsonString("Paris"))), read(BsonDocument.class, address));
        assertEquals(new BsonString("Paris"), read(RawBsonDocument.class, address).get(0).get("city"));
    }

    @Test
    void convertBsonValueEmbeddedDocumentToBsonValueTypeThrowsIllegalArgument() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Document("x", 1), Binary.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("c", new Document("x", 1)), Code.class));

        final Binary binary = new Binary(new byte[] { 1 });
        assertSame(binary, MongoDBBase.convertBsonValue(binary, Binary.class));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Document(), Code.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Document("code", null), Code.class));
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.convertBsonValue(new Document("type", (byte) 0), Binary.class));
        assertInstanceOf(NullPointerException.class, e.getCause());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new BsonDocument("value", new BsonInt32(1)), BsonInt32.class));
    }

    @Test
    void convertBsonValueEmbeddedDocumentOfTheClassPropertiesStillConverts() {
        assertEquals(new Code("x"), MongoDBBase.convertBsonValue(new Document("code", "x"), Code.class));
        assertEquals(new Code("x"), MongoDBBase.readRow(new Document("c", new Document("code", "x")), Code.class));

        final Binary binary = MongoDBBase.convertBsonValue(new Document("data", new byte[] { 1, 2 }).append("type", (byte) 5), Binary.class);
        assertEquals(new Binary((byte) 5, new byte[] { 1, 2 }), binary);
        assertEquals(new Binary(new byte[] { 3 }), MongoDBBase.convertBsonValue(new Document("data", new byte[] { 3 }), Binary.class));
    }

    @Test
    void convertBsonValueJavaValueToMatchingBsonValueClassIsEncoded() {
        assertEquals(new BsonString("a"), MongoDBBase.convertBsonValue("a", BsonString.class));
        assertEquals(new BsonInt32(7), MongoDBBase.convertBsonValue(7, BsonInt32.class));
        assertEquals(new BsonInt32(7), MongoDBBase.convertBsonValue(7, BsonValue.class));
        assertEquals(new BsonInt64(7L), MongoDBBase.convertBsonValue(7L, BsonNumber.class));
        assertEquals(new BsonDocument("x", new BsonInt32(1)), MongoDBBase.convertBsonValue(new Document("x", 1), BsonValue.class));

        final BsonString same = new BsonString("s");
        assertSame(same, MongoDBBase.convertBsonValue(same, BsonValue.class));
        assertNull(MongoDBBase.convertBsonValue(null, BsonString.class));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(7, BsonString.class));
    }

    @Test
    void convertBsonValueBsonValueOfAnotherClassKeepsTheRegularConversion() {
        assertEquals(new BsonInt64(5L), MongoDBBase.convertBsonValue(new BsonInt32(5), BsonInt64.class));
        assertEquals(new BsonInt32(5), MongoDBBase.convertBsonValue(new BsonInt64(5L), BsonInt32.class));

        assertEquals(List.of(new BsonInt64(1L), new BsonInt64(2L)),
                read(BsonInt64.class, new BsonDocument("v", new BsonInt32(1)), new BsonDocument("v", new BsonInt64(2L))));
    }

    @Test
    void convertBsonValueJavaNumberOfAnotherNumericBsonClassConverts() {
        assertEquals(new BsonInt64(1L), MongoDBBase.convertBsonValue(1, BsonInt64.class));
        assertEquals(new BsonInt32(2), MongoDBBase.convertBsonValue(2L, BsonInt32.class));
        assertEquals(new BsonDouble(3.0), MongoDBBase.convertBsonValue(3, BsonDouble.class));
        assertEquals(new BsonDecimal128(Decimal128.parse("4")), MongoDBBase.convertBsonValue(4L, BsonDecimal128.class));
        assertEquals(new BsonInt64(5L), MongoDBBase.readRow(new Document("v", 5), BsonInt64.class));

        assertEquals(List.of(new BsonInt64(1L), new BsonInt64(2L)), read(BsonInt64.class, new Document("v", 1), new Document("v", 2L)));

        assertThrows(ArithmeticException.class, () -> MongoDBBase.convertBsonValue(1L << 40, BsonInt32.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(1, BsonString.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(1L, BsonDateTime.class));
    }

    @Test
    void readRowAndToListScalarBsonValueRowTypesReadTheSoleField() {
        assertEquals(new BsonString("a"), MongoDBBase.readRow(new Document("_id", new ObjectId()).append("name", "a"), BsonString.class));
        assertEquals(new BsonInt32(3), MongoDBBase.readRow(new Document("n", 3), BsonValue.class));
        assertEquals(List.of(new BsonInt32(1), new BsonInt32(2)), read(BsonInt32.class, new Document("v", 1), new Document("v", 2)));
    }

    @Test
    void convertBsonValueEmbeddedDocumentAsRawBsonDocumentIsEncoded() {
        final RawBsonDocument raw = MongoDBBase.convertBsonValue(new Document("a", 1).append("s", "x"), RawBsonDocument.class);

        assertAll(() -> assertEquals(new BsonInt32(1), raw.get("a")), () -> assertEquals(new BsonString("x"), raw.get("s")),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(1, RawBsonDocument.class)));
    }

    @Test
    void rawBsonArrayPropertyReadsTheStoredArray() {
        final RawArrayHolder holder = MongoDBBase.toEntity(new Document("items", new ArrayList<>(List.of(1, "x"))), RawArrayHolder.class);
        final RawArrayHolder written = new RawArrayHolder();
        written.setItems(MongoDBBase.convertBsonValue(List.of(3, 4), RawBsonArray.class));
        final RawArrayHolder back = MongoDBBase.toEntity(MongoDBBaseTestFixtures.roundTripDocument(MongoDBBase.toDocument(written)), RawArrayHolder.class);

        assertAll(() -> assertInstanceOf(RawBsonArray.class, holder.getItems()),
                () -> assertEquals(List.of(new BsonInt32(1), new BsonString("x")), new ArrayList<>(holder.getItems())),
                () -> assertEquals(List.of(new BsonInt32(3), new BsonInt32(4)), new ArrayList<>(back.getItems())),
                () -> assertTrue(MongoDBBase.toEntity(new Document("items", new ArrayList<>()), RawArrayHolder.class).getItems().isEmpty()));
    }

    @Test
    void convertBsonValueRawBsonArrayFromListsArraysAndBsonValues() {
        final RawBsonArray fromArray = MongoDBBase.convertBsonValue(new Object[] { 1, "x" }, RawBsonArray.class);
        final RawBsonArray fromBsonArray = MongoDBBase.convertBsonValue(new BsonArray(List.of(new BsonInt32(9))), RawBsonArray.class);
        final RawBsonDocument fromBsonDocument = MongoDBBase.convertBsonValue(new BsonDocument("a", new BsonInt32(1)), RawBsonDocument.class);
        final RawBsonArray same = fromArray;

        assertAll(() -> assertEquals(List.of(new BsonInt32(1), new BsonString("x")), new ArrayList<>(fromArray)),
                () -> assertEquals(List.of(new BsonInt32(9)), new ArrayList<>(fromBsonArray)), () -> assertEquals(new BsonInt32(1), fromBsonDocument.get("a")),
                () -> assertSame(same, MongoDBBase.convertBsonValue(same, RawBsonArray.class)),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(1, RawBsonArray.class)).getMessage()
                        .contains("BSON INT32")),
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Document("a", 1), RawBsonArray.class)).getMessage()
                                .contains("BSON DOCUMENT")));
    }

    @Test
    void rawBsonValuePropertiesFromBsonValuesHeldByTheDocument() {
        final RawArrayHolder holder = MongoDBBase.toEntity(
                new Document("items", new BsonArray(List.of(new BsonString("p")))).append("raw", new BsonDocument("r", new BsonInt32(2))),
                RawArrayHolder.class);

        assertAll(() -> assertEquals(List.of(new BsonString("p")), new ArrayList<>(holder.getItems())),
                () -> assertEquals(new BsonInt32(2), holder.getRaw().get("r")));
    }

    @Test
    void toListRawBsonArrayRowTypeReadsTheSoleArrayField() {
        final List<RawBsonArray> rows = read(RawBsonArray.class, new Document("_id", 1).append("arr", new ArrayList<>(List.of(1, 2))));

        assertEquals(List.of(new BsonInt32(1), new BsonInt32(2)), new ArrayList<>(rows.get(0)));
    }

    // ---- BsonValue-typed entity properties, abstract BsonValue & numeric narrowing ----

    @Test
    void bsonValuePropertiesWrittenThroughTheCodecReadBack() {
        final Document stored = MongoDBBaseTestFixtures.roundTripDocument(MongoDBBase.toDocument(sampleHolder()));
        assertEquals(5L, stored.get("count"));
        assertEquals("x", stored.get("label"));

        final BsonValueHolder back = MongoDBBase.toEntity(stored, BsonValueHolder.class);

        assertAll(() -> assertEquals(new BsonInt64(5L), back.getCount()), () -> assertEquals(new BsonString("x"), back.getLabel()),
                () -> assertEquals(new BsonInt32(7), back.getAny()), () -> assertEquals(BsonBoolean.TRUE, back.getFlag()),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), back.getExtra()),
                () -> assertEquals(new BsonArray(List.of(new BsonString("p"), new BsonInt32(2))), back.getItems()),
                () -> assertEquals(new BsonString("q"), back.getRaw().get("r")));
    }

    @Test
    void bsonValueEntityDecodedByTheTypedCollectionCodec() {
        final Codec<BsonValueHolder> codec = MongoDBBase.codecRegistry.get(BsonValueHolder.class);
        final BsonDocument bson = new BsonDocument();
        codec.encode(new BsonDocumentWriter(bson), sampleHolder(), EncoderContext.builder().build());

        final BsonValueHolder back = codec.decode(new BsonDocumentReader(bson), DecoderContext.builder().build());

        assertAll(() -> assertEquals(new BsonInt64(5L), back.getCount()), () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), back.getExtra()));
    }

    @Test
    void bsonValuePropertyReceivesAnotherNumericBsonType() {
        final BsonValueHolder holder = MongoDBBase.toEntity(new Document("count", 5).append("any", "s"), BsonValueHolder.class);

        assertAll(() -> assertEquals(new BsonInt64(5L), holder.getCount()), () -> assertEquals(new BsonString("s"), holder.getAny()));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("label", 5), BsonValueHolder.class));
    }

    @Test
    void bsonValuePropertyOfAnEmbeddedBeanOrDottedPathIsConverted() {
        final Parent nested = MongoDBBase.toEntity(new Document("name", "p").append("child", new Document("count", 3L)), Parent.class);
        final Parent dotted = MongoDBBase.toEntity(new Document("name", "p").append("child.count", 4L), Parent.class);

        assertAll(() -> assertEquals(new BsonInt64(3L), nested.getChild().getCount()), () -> assertEquals(new BsonInt64(4L), dotted.getChild().getCount()),
                () -> assertEquals("p", dotted.getName()));
    }

    @Test
    void bsonValuePropertyAlreadyOfItsClassIsKept() {
        final BsonInt64 count = new BsonInt64(9L);
        final BsonDocument extra = new BsonDocument("z", new BsonInt32(0));
        final BsonValueHolder holder = MongoDBBase.toEntity(new Document("count", count).append("extra", extra), BsonValueHolder.class);

        assertAll(() -> assertSame(count, holder.getCount()), () -> assertSame(extra, holder.getExtra()));
    }

    @Test
    void beanLikeBsonValuePropertyFromAnEmbeddedDocumentKeepsTheBeanMapping() {
        assertEquals(new BsonInt64(6L), MongoDBBase.toEntity(new Document("count", new Document("value", 6L)), BsonValueHolder.class).getCount());
    }

    @Test
    void abstractBsonValueElementsAndComponentsAreEncoded() {
        final AbstractBsonContainers containers = MongoDBBase
                .toEntity(new Document("values", new ArrayList<>(List.of(5, "x"))).append("numbers", new Document("n", 5)), AbstractBsonContainers.class);
        final Object first = containers.getValues().get(0);
        final Object number = containers.getNumbers().get("n");
        final AbstractBsonRecord rec = MongoDBBase.toEntity(new Document("value", 5).append("number", 6L), AbstractBsonRecord.class);

        assertAll(() -> assertEquals(new BsonInt32(5), first), () -> assertEquals(new BsonString("x"), containers.getValues().get(1)),
                () -> assertEquals(new BsonInt32(5), number), () -> assertEquals(new BsonInt32(5), rec.value()),
                () -> assertEquals(new BsonInt64(6L), rec.number()));
    }

    @Test
    void abstractBsonValuePropertyOfAnEmbeddedDocumentOrArrayIsEncoded() {
        final BsonValue fromDocument = MongoDBBase.toEntity(new Document("any", new Document("a", 1)), BsonValueHolder.class).getAny();
        final BsonValue fromList = MongoDBBase.toEntity(new Document("any", new ArrayList<>(List.of(1, "x"))), BsonValueHolder.class).getAny();
        final AbstractBsonRecord rec = MongoDBBase.toEntity(new Document("value", new Document("a", 1)).append("number", 2), AbstractBsonRecord.class);

        assertAll(() -> assertInstanceOf(BsonDocument.class, fromDocument), () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), fromDocument),
                () -> assertInstanceOf(BsonArray.class, fromList), () -> assertEquals(new BsonArray(List.of(new BsonInt32(1), new BsonString("x"))), fromList),
                () -> assertInstanceOf(BsonDocument.class, rec.value()), () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), rec.value()));
    }

    @Test
    void abstractBsonValueElementsAndMapValuesOfAnEmbeddedDocumentOrArrayAreEncoded() {
        final AbstractBsonContainers containers = MongoDBBase
                .toEntity(new Document("values", new ArrayList<>(List.of(new Document("a", 1), new ArrayList<>(List.of(1))))), AbstractBsonContainers.class);
        final BsonValueMapHolder map = MongoDBBase.toEntity(new Document("values", new Document("d", new Document("x", 1))), BsonValueMapHolder.class);
        final Object documentElement = containers.getValues().get(0);
        final Object arrayElement = containers.getValues().get(1);
        final Object mapValue = map.getValues().get("d");

        assertAll(() -> assertInstanceOf(BsonDocument.class, documentElement), () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), documentElement),
                () -> assertInstanceOf(BsonArray.class, arrayElement), () -> assertEquals(new BsonArray(List.of(new BsonInt32(1))), arrayElement),
                () -> assertInstanceOf(BsonDocument.class, mapValue), () -> assertEquals(new BsonDocument("x", new BsonInt32(1)), mapValue));
    }

    @Test
    void numericBsonValuePropertyNarrowsAsTheJavaPropertyDoes() {
        final Decimal128 decimal = new Decimal128(new BigDecimal("5.5"));

        final NumericHolder fromDouble = MongoDBBase.toEntity(new Document("bigBson", 5.5).append("big", 5.5), NumericHolder.class);
        final NumericHolder fromDecimal = MongoDBBase.toEntity(new Document("bigBson", decimal).append("big", decimal), NumericHolder.class);
        final NumericHolder inRange = MongoDBBase.toEntity(new Document("smallBson", 7L).append("small", 7L), NumericHolder.class);

        assertAll(() -> assertEquals(new BsonInt64(fromDouble.getBig()), fromDouble.getBigBson()),
                () -> assertEquals(new BsonInt64(5L), fromDouble.getBigBson()),
                () -> assertEquals(new BsonInt64(fromDecimal.getBig()), fromDecimal.getBigBson()), () -> assertEquals(new BsonInt32(7), inRange.getSmallBson()),
                () -> assertEquals(7, inRange.getSmall()),
                () -> assertThrows(ArithmeticException.class, () -> MongoDBBase.toEntity(new Document("small", Long.MAX_VALUE), NumericHolder.class)),
                () -> assertThrows(ArithmeticException.class, () -> MongoDBBase.toEntity(new Document("smallBson", Long.MAX_VALUE), NumericHolder.class)),
                () -> assertThrows(ArithmeticException.class, () -> MongoDBBase.toEntity(new Document("bigBson", 1e300), NumericHolder.class)),
                () -> assertThrows(ArithmeticException.class, () -> MongoDBBase.convertBsonValue(new BsonInt64(Long.MIN_VALUE), BsonInt32.class)));
    }

    // ---- Foreign documents & legacy Binary/Code/Symbol documents ----

    @Test
    void generalCodecBsonValueClassRejectsDocumentOfAnotherValue() {
        final IllegalArgumentException foreign = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBaseTestFixtures.generalCodecDecode(BsonInt64.class, new BsonDocument("x", new BsonInt32(1))));

        assertAll(() -> assertTrue(foreign.getMessage().contains("holds none of the BsonInt64 properties [value]"), foreign.getMessage()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBaseTestFixtures.generalCodecDecode(BsonString.class, new BsonDocument("x", new BsonString("a")))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBaseTestFixtures.generalCodecDecode(BsonBoolean.class, new BsonDocument("flag", BsonBoolean.TRUE))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBaseTestFixtures.generalCodecDecode(BsonInt64.class, new BsonDocument("_id", new BsonInt32(5)))),
                () -> assertEquals(new BsonInt64(5), MongoDBBaseTestFixtures.generalCodecDecode(BsonInt64.class, new BsonDocument("value", new BsonInt64(5)))),
                () -> assertEquals(new BsonInt64(5), MongoDBBaseTestFixtures.generalCodecDecode(BsonInt64.class, new BsonDocument("value", new BsonInt32(5)))),
                () -> assertEquals(new BsonString("a"),
                        MongoDBBaseTestFixtures.generalCodecDecode(BsonString.class, new BsonDocument("value", new BsonString("a")))),
                () -> assertEquals(BsonBoolean.TRUE,
                        MongoDBBaseTestFixtures.generalCodecDecode(BsonBoolean.class, new BsonDocument("value", BsonBoolean.TRUE))),
                () -> assertEquals(new BsonInt64(5), MongoDBBaseTestFixtures.generalCodecDecode(BsonInt64.class, new BsonInt64(5))));
    }

    @Test
    void bsonValuePropertyRejectsEmbeddedDocumentOfAnotherValue() {
        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("number", new Document("x", 1)), SimpleBsonValueBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("text", new Document("x", 1)), SimpleBsonValueBean.class)),
                () -> assertEquals(new BsonInt64(5),
                        MongoDBBase.toEntity(new Document("number", new Document("value", 5)), SimpleBsonValueBean.class).getNumber()),
                () -> assertEquals(new BsonString("a"),
                        MongoDBBase.toEntity(new Document("text", new Document("value", "a")), SimpleBsonValueBean.class).getText()),
                () -> assertEquals(new BsonInt64(5), MongoDBBase.toEntity(new Document("number", 5), SimpleBsonValueBean.class).getNumber()));
    }

    @Test
    void toEntityBsonValuePropertyMismatchedValueIsRejected() {
        for (final Document doc : List.of(new Document("b", "xy"), new Document("b", new ObjectId()), new Document("b", 5), new Document("c", "x"),
                new Document("c", "{}"), new Document("w", "x"), new Document("s", "x"))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(doc, BsonValueBean.class),
                    doc.toString());
            assertTrue(e.getMessage().contains("it is stored as a BSON"), e.getMessage());
        }
    }

    @Test
    void toEntityBsonValuePropertyEmbeddedDocumentIsRejected() {
        final Document x = new Document("x", 1);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("c", x), BsonValueBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("codes", List.of(x)), BsonValueBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("c", x), CodeRecord.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("inner", new Document("c", x)), Outer.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("inner.c", "x"), Outer.class)));
    }

    @Test
    void toEntityBsonValuePropertyConvertibleValues() {
        final Document scope = new Document("n", 1);
        final BsonValueBean fromBytes = MongoDBBase.toEntity(new Document("b", new byte[] { 1, 2 }), BsonValueBean.class);
        final BsonValueBean legacyBinary = MongoDBBase.toEntity(new Document("b", legacyBinaryDocument(0)), BsonValueBean.class);
        final BsonValueBean legacyCode = MongoDBBase.toEntity(new Document("c", new Document("code", "x")), BsonValueBean.class);
        final BsonValueBean legacyScope = MongoDBBase.toEntity(new Document("w", new Document("code", "y").append("scope", scope)), BsonValueBean.class);
        final BsonValueBean same = MongoDBBase.toEntity(new Document("c", new Code("z")).append("s", new Symbol("t")), BsonValueBean.class);
        final BsonValueBean elements = MongoDBBase.toEntity(new Document("codes", List.of(new Document("code", "e"))), BsonValueBean.class);
        final CodeRecord record = MongoDBBase.toEntity(new Document("c", new Code("r")).append("b", new byte[] { 4 }), CodeRecord.class);

        assertAll(() -> assertArrayEquals(new byte[] { 1, 2 }, fromBytes.getB().getData()),
                () -> assertArrayEquals(new byte[] { 3 }, legacyBinary.getB().getData()), () -> assertEquals(new Code("x"), legacyCode.getC()),
                () -> assertEquals(new CodeWithScope("y", scope), legacyScope.getW()), () -> assertEquals(new Code("z"), same.getC()),
                () -> assertEquals(new Symbol("t"), same.getS()), () -> assertEquals(List.of(new Code("e")), elements.getCodes()),
                () -> assertEquals(new Code("r"), record.c()), () -> assertArrayEquals(new byte[] { 4 }, record.b().getData()));
    }

    @Test
    void legacyBsonValueDocumentsReadInEveryPosition() {
        final Binary three = new Binary(new byte[] { 3 });

        for (final Map<String, Object> legacy : List.<Map<String, Object>> of(legacyBinaryDocument(0), legacyBinaryDocument(0L),
                new Document("data", new Binary(new byte[] { 3 })), new BasicDBObject("type", 0).append("data", new Binary(new byte[] { 3 })))) {
            final LegacyBean bean = MongoDBBase.toEntity(new Document("b", legacy).append("lb", List.of(legacy))
                    .append("ab", List.of(legacy))
                    .append("ob", legacy)
                    .append("mb", new Document("k", legacy)), LegacyBean.class);
            final LegacyRecord record = MongoDBBase.toEntity(new Document("b", legacy).append("lb", List.of(legacy)), LegacyRecord.class);

            assertAll(legacy.toString(), () -> assertEquals(three, bean.getB()), () -> assertEquals(List.of(three), bean.getLb()),
                    () -> assertArrayEquals(new Binary[] { three }, bean.getAb()), () -> assertEquals(Optional.of(three), bean.getOb()),
                    () -> assertEquals(Map.of("k", three), bean.getMb()), () -> assertEquals(three, record.b()),
                    () -> assertEquals(List.of(three), record.lb()), () -> assertEquals(three, MongoDBBase.readRow(new Document("a", legacy), Binary.class)),
                    () -> assertEquals(three, MongoDBBase.convertBsonValue(legacy, Binary.class)));
        }

        for (final int subtype : new int[] { 4, -128, 128, 255 }) {
            final Binary expected = new Binary((byte) subtype, new byte[] { 3 });
            final LegacyBean bean = MongoDBBase.toEntity(new Document("lb", List.of(legacyBinaryDocument(subtype))).append("b", legacyBinaryDocument(subtype)),
                    LegacyBean.class);

            assertAll("subtype " + subtype, () -> assertEquals(List.of(expected), bean.getLb()), () -> assertEquals(expected, bean.getB()),
                    () -> assertEquals(expected, MongoDBBase.readRow(new Document("a", legacyBinaryDocument(subtype)), Binary.class)));
        }

        final Document scope = new Document("n", 1);
        final LegacyBean codes = MongoDBBase.toEntity(new Document("lc", List.of(new Document("code", "x"), new Document("code", "y").append("scope", scope)))
                .append("lw", List.of(new Document("code", "y").append("scope", scope)))
                .append("ls", List.of(new Document("symbol", "s"))), LegacyBean.class);
        final LegacyRecord codeRecord = MongoDBBase.toEntity(new Document("c", new Document("code", "x")).append("s", new Document("symbol", "s")),
                LegacyRecord.class);

        assertAll(() -> assertEquals(List.of(new Code("x"), new CodeWithScope("y", scope)), codes.getLc()),
                () -> assertEquals(List.of(new CodeWithScope("y", scope)), codes.getLw()), () -> assertEquals(List.of(new Symbol("s")), codes.getLs()),
                () -> assertEquals(new Code("x"), codeRecord.c()), () -> assertEquals(new Symbol("s"), codeRecord.s()));

        final BsonDocument legacyBson = new BsonDocument("type", new BsonInt32(0)).append("data", new BsonBinary(new byte[] { 3 }));
        final BsonDocument bsonScope = new BsonDocument("n", new BsonInt32(1));
        final LegacyBean decoded = decodeLegacyBean(new BsonDocument("b", legacyBson).append("lb", new BsonArray(List.of(legacyBson)))
                .append("ab", new BsonArray(List.of(legacyBson)))
                .append("ob", legacyBson)
                .append("mb", new BsonDocument("k", legacyBson))
                .append("lc", new BsonArray(List.of(new BsonDocument("code", new BsonString("x")))))
                .append("lw", new BsonArray(List.of(new BsonDocument("code", new BsonString("y")).append("scope", bsonScope))))
                .append("ls", new BsonArray(List.of(new BsonDocument("symbol", new BsonString("s"))))));

        assertAll(() -> assertEquals(three, decoded.getB()), () -> assertEquals(List.of(three), decoded.getLb()),
                () -> assertArrayEquals(new Binary[] { three }, decoded.getAb()), () -> assertEquals(Optional.of(three), decoded.getOb()),
                () -> assertEquals(Map.of("k", three), decoded.getMb()), () -> assertEquals(List.of(new Code("x")), decoded.getLc()),
                () -> assertEquals(List.of(new CodeWithScope("y", scope)), decoded.getLw()), () -> assertEquals(List.of(new Symbol("s")), decoded.getLs()));
    }

    @Test
    void nonLegacyBsonValueDocumentsAreRejected() {
        for (final Document doc : List.of(new Document("type", 0), new Document(), new Document("x", 1), new Document("type", 0).append("data", null))) {
            assertAll(doc.toString(), () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("b", doc), LegacyBean.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("lb", List.of(doc)), LegacyBean.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("b", doc), LegacyRecord.class)),
                    () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("a", doc), Binary.class)));
        }

        final Document x = new Document("x", 1);

        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("ls", List.of(new Document("code", "x"))), LegacyBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("s", new Document("code", "x")), LegacyRecord.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("lc", List.of(new Document("symbol", "x"))), LegacyBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("lw", List.of(x)), LegacyBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("w",
                        x), BsonValueBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("lb", List.of(legacyBinaryDocument(300))), LegacyBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("b", legacyBinaryDocument(-129)), LegacyBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("a", legacyBinaryDocument(300)), Binary.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("lb", List.of(new Document("type", 0).append("data", 5))), LegacyBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("b", new Document("type", 0).append("data", 5)), LegacyBean.class)),
                () -> assertThrows(NumberFormatException.class,
                        () -> MongoDBBase.toEntity(new Document("lb", List.of(new Document("type", 0).append("data", "abc"))), LegacyBean.class)));
    }

    @Test
    void aSingleLegacyBsonValueOrTimeZoneDocumentIsTheElementOfACollectionOrArray() {
        final Binary three = new Binary(new byte[] { 3 });
        final Document zone = new Document("rawOffset", 32400000).append("_id", "Asia/Tokyo");
        final TimeZone tokyo = TimeZone.getTimeZone("Asia/Tokyo");
        final Document source = new Document("lb", legacyBinaryDocument(0)).append("ab", legacyBinaryDocument(0))
                .append("lc", new Document("code", "x"))
                .append("ls", new Document("symbol", "s"))
                .append("zones", zone)
                .append("zoneArray", zone);
        final LegacyBean bean = MongoDBBase.toEntity(source, LegacyBean.class);
        final SingleValueBean singles = MongoDBBase.toEntity(source, SingleValueBean.class);
        final SingleValueRecord record = MongoDBBase.toEntity(source, SingleValueRecord.class);

        assertAll(() -> assertEquals(List.of(three), bean.getLb()), () -> assertArrayEquals(new Binary[] { three }, bean.getAb()),
                () -> assertEquals(List.of(new Code("x")), bean.getLc()), () -> assertEquals(List.of(new Symbol("s")), bean.getLs()),
                () -> assertEquals(List.of(tokyo), singles.zones), () -> assertArrayEquals(new TimeZone[] { tokyo }, singles.zoneArray),
                () -> assertEquals(List.of(three), record.lb()), () -> assertEquals(List.of(tokyo), record.zones()),
                () -> assertArrayEquals(new Binary[] { three }, MongoDBBase.convertBsonValue(legacyBinaryDocument(0), Binary[].class)),
                () -> assertArrayEquals(new TimeZone[] { tokyo }, MongoDBBase.convertBsonValue(zone, TimeZone[].class)));
    }

    @Test
    void aSingleUnrelatedDocumentIsRejectedAsTheElementOfABsonValueCollectionOrArray() {
        for (final Document stored : List.of(new Document("x", 1), new Document("x", null))) {
            for (final String property : List.of("lb", "ab", "lc", "lw", "ls")) {
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document(property, stored), LegacyBean.class), property);
            }

            for (final String property : List.of("codeArray", "maybeCodes", "codesByName", "ints", "zones", "zoneArray")) {
                final Object value = "codesByName".equals(property) ? new Document("a", stored) : stored;
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document(property, value), SingleValueBean.class), property);
            }

            for (final Class<?> target : List.of(Code[].class, Binary[].class, Symbol[].class, BsonInt32[].class)) {
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(stored, target), target.getSimpleName());
            }
        }
    }

    @Test
    void aSingleDocumentForAListOfTypedMapsIsReadLikeTheElementOfAnArray() {
        final TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            final Map<String, LocalDate> days = Map.of("a", LocalDate.of(1970, 1, 1));
            final Map<String, Code> codes = Map.of("a", new Code("x()"));

            for (final Document stored : List.of(new Document("a", new Date(0)), new Document("a", new BsonDateTime(0)))) {
                for (final Object value : List.of(stored, List.of(stored))) {
                    final TypedMapsBean bean = MongoDBBase.toEntity(new Document("days", value).append("dayArray", value), TypedMapsBean.class);
                    final TypedMapsRecord record = MongoDBBase.toEntity(new Document("days", value), TypedMapsRecord.class);

                    assertAll(value.toString(), () -> assertEquals(List.of(days), bean.days), () -> assertArrayEquals(new Map[] { days }, bean.dayArray),
                            () -> assertEquals(List.of(days), record.days()));
                }
            }

            final Document code = new Document("a", new Document("code", "x()"));
            assertAll(() -> assertEquals(List.of(codes), MongoDBBase.toEntity(new Document("codes", code), TypedMapsBean.class).codes),
                    () -> assertEquals(List.of(codes), MongoDBBase.toEntity(new Document("codes", List.of(code)), TypedMapsBean.class).codes));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    void aSingleNativeDocumentForAnArrayOfARecordIsReadLikeThatOfABean() {
        final Document source = new Document("documents", BsonDocument.parse("{x: 7}")).append("maybes", BsonDocument.parse("{x: 7}"));
        final DocumentArraysBean bean = MongoDBBase.toEntity(source, DocumentArraysBean.class);
        final DocumentArraysRecord record = MongoDBBase.toEntity(source, DocumentArraysRecord.class);
        final Document document = new Document("x", new BsonInt32(7)); // as a Document property of the same value

        assertAll(() -> assertArrayEquals(new Document[] { document }, bean.documents),
                () -> assertArrayEquals(new Document[] { document }, record.documents()),
                () -> assertArrayEquals(new Optional[] { Optional.of(document) }, bean.maybes),
                () -> assertArrayEquals(new Optional[] { Optional.of(document) }, record.maybes()));
    }

    @Test
    void aSingleDocumentForAListOfComparablesIsItsTextInEitherForm() {
        final Document decoded = new Document("x", 7);
        final List<Comparable<?>> expected = MongoDBBase.toEntity(new Document("values", decoded), ComparablesBean.class).values;
        final List<Comparable<?>> read = MongoDBBase.toEntity(new Document("values", BsonDocument.parse("{x: 7}")), ComparablesBean.class).values;

        assertAll(() -> assertEquals(decoded, Document.parse((String) expected.getFirst())), () -> assertEquals(expected, read));
    }

    @Test
    void aSingleNativeDocumentIsTheElementOfACollectionPropertyLikeItsDecodedDocument() {
        for (final BsonDocument stored : List.of(new BsonDocument("value", new BsonInt32(5)), new BsonDocument("a", BsonNull.VALUE),
                new BsonDocument("a", new BsonInt32(1)).append("c", new BsonInt32(4)))) {
            final Document decoded = Document.parse(stored.toJson());
            final CollectionBean expected = MongoDBBase.toEntity(new Document("counts", decoded), CollectionBean.class);
            final CollectionBean bean = MongoDBBase.toEntity(new Document("counts", stored).append("texts", stored).append("array", stored),
                    CollectionBean.class);
            final CollectionRecord record = MongoDBBase.toEntity(new Document("counts", stored).append("texts", stored), CollectionRecord.class);

            assertAll(stored.toJson(), () -> assertEquals(expected.counts, bean.counts), () -> assertEquals(expected.counts, record.counts()),
                    () -> assertEquals(record.texts(), bean.texts), () -> assertEquals(1, bean.texts.size()),
                    () -> assertArrayEquals(bean.texts.toArray(), bean.array), () -> assertEquals(decoded, Document.parse(bean.texts.getFirst())));
        }
    }

    @Test
    void nativeJsonArrayTextOrBlankTextSuppliesTheWholeTypedCollection() {
        final Document stored = new Document("longs", new BsonString("[1, 2]")).append("decimals", new BsonString(" [1.50]"))
                .append("maybe", new BsonString("[3]"));
        final CollectionBean bean = MongoDBBase.toEntity(stored, CollectionBean.class);
        final CollectionRecord record = MongoDBBase.toEntity(stored, CollectionRecord.class);

        assertAll(() -> assertEquals(List.of(1L, 2L), bean.longs), () -> assertEquals(List.of(1L, 2L), record.longs()),
                () -> assertEquals(List.of(new BigDecimal("1.50")), bean.decimals), () -> assertEquals(Optional.of(List.of(3L)), bean.maybe),
                () -> assertNull(MongoDBBase.toEntity(new Document("longs", new BsonString("")), CollectionBean.class).longs),
                () -> assertNull(MongoDBBase.toEntity(new Document("longs", new BsonString("")), CollectionRecord.class).longs()));
    }

    @Test
    void nativeTextOfOneElementKeepsItsExactValue() {
        final CollectionBean bean = MongoDBBase.toEntity(new Document("longs", new BsonString("007")).append("decimals", new BsonString("1.50"))
                .append("texts", new BsonString("a"))
                .append("natives", new BsonString("[1, 2]")), CollectionBean.class);

        assertAll(() -> assertEquals(List.of(7L), bean.longs), () -> assertEquals(List.of(new BigDecimal("1.50")), bean.decimals),
                () -> assertEquals(List.of("a"), bean.texts), () -> assertEquals(List.of(new BsonString("[1, 2]")), bean.natives));
    }

    @Test
    void bsonValueDocumentsWithOwnKeysReadInEveryPosition() {
        final Document empty = MongoDBBase.toDocument(new Code(null));

        assertEquals(new Document(), empty);
        assertEquals(new Document(), MongoDBBase.toDocument(new Symbol(null)));

        final BsonValueBean props = MongoDBBase.toEntity(new Document("c", empty).append("s", new Document()).append("w", new Document()), BsonValueBean.class);
        final LegacyBean elements = MongoDBBase.toEntity(
                new Document("lc",
                        List.of(new Document(), new Document("code", null), new Document("code", "x").append("extra", 1),
                                new Document("code", "y").append("scope", null))).append("ls", List.of(new Document())).append("lw", List.of(new Document())),
                LegacyBean.class);
        final LegacyRecord record = MongoDBBase.toEntity(new Document("c", new Document()).append("s", new Document()), LegacyRecord.class);
        final BsonValueBean decodedProps = new MongoDBBase.GeneralCodec<>(BsonValueBean.class).decode(
                new BsonDocumentReader(new BsonDocument("c", new BsonDocument()).append("s", new BsonDocument()).append("w", new BsonDocument())),
                DecoderContext.builder().build());
        final LegacyBean decodedElements = decodeLegacyBean(
                new BsonDocument("lc", new BsonArray(List.of(new BsonDocument()))).append("ls", new BsonArray(List.of(new BsonDocument())))
                        .append("lw", new BsonArray(List.of(new BsonDocument()))));

        assertAll(() -> assertNull(props.getC().getCode()), () -> assertNull(props.getS().getSymbol()), () -> assertNull(props.getW().getCode()),
                () -> assertNull(props.getW().getScope()), () -> assertNull(elements.getLc().get(0).getCode()),
                () -> assertNull(elements.getLc().get(1).getCode()), () -> assertEquals("x", elements.getLc().get(2).getCode()),
                () -> assertEquals("y", elements.getLc().get(3).getCode()), () -> assertNull(elements.getLs().get(0).getSymbol()),
                () -> assertNull(elements.getLw().get(0).getCode()), () -> assertNull(record.c().getCode()), () -> assertNull(record.s().getSymbol()),
                () -> assertNull(decodedProps.getC().getCode()), () -> assertNull(decodedProps.getS().getSymbol()),
                () -> assertNull(decodedProps.getW().getCode()), () -> assertNull(decodedElements.getLc().get(0).getCode()),
                () -> assertNull(decodedElements.getLs().get(0).getSymbol()), () -> assertNull(decodedElements.getLw().get(0).getCode()));

        final Binary three = new Binary(new byte[] { 3 });

        for (final Document legacy : List.of(legacyBinaryDocument(0).append("x", 1), new Document("data", new Binary(new byte[] { 3 })).append("x", 1),
                new Document("type", null).append("data", new Binary(new byte[] { 3 })))) {
            final LegacyBean bean = MongoDBBase.toEntity(
                    new Document("b", legacy).append("lb", List.of(legacy)).append("ob", legacy).append("mb", new Document("k", legacy)), LegacyBean.class);
            final LegacyRecord binaryRecord = MongoDBBase.toEntity(new Document("b", legacy).append("lb", List.of(legacy)), LegacyRecord.class);

            assertAll(legacy.toString(), () -> assertEquals(three, bean.getB()), () -> assertEquals(List.of(three), bean.getLb()),
                    () -> assertEquals(Optional.of(three), bean.getOb()), () -> assertEquals(Map.of("k", three), bean.getMb()),
                    () -> assertEquals(three, binaryRecord.b()), () -> assertEquals(List.of(three), binaryRecord.lb()),
                    () -> assertEquals(three, MongoDBBase.readRow(new Document("a", legacy), Binary.class)));
        }
    }

    @Test
    void toEntityBinaryPropertyUuidThrowsCodecConfigurationException() {
        assertThrows(CodecConfigurationException.class, () -> MongoDBBase.toEntity(new Document("b", UUID.randomUUID()), BsonValueBean.class));
        assertThrows(CodecConfigurationException.class, () -> MongoDBBase.readRow(new Document("b", UUID.randomUUID()), BsonValueBean.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void convertBsonValueValueNotStoredAsBinaryCodeOrSymbolIsIllegalArgument() {
        final Document idOnly = new Document("_id", ID);

        assertAll(() -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.readRow(idOnly, Binary.class)),
                () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.extractData(List.of(idOnly), Binary.class)),
                () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.extractData(List.of("_id"), List.of(idOnly), Binary.class)),
                () -> {
                    final FindIterable<Document> findIterable = mock(FindIterable.class);
                    MongoIterableStubs.stubRows(findIterable, List.of(idOnly));
                    MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.extractData(findIterable, Binary.class));
                }, () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.readRow(new Document("_id", "abc"), Code.class)),
                () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.readRow(new Document("_id", 5), Symbol.class)),
                () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue("{}", Code.class)),
                () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue("{}", Symbol.class)),
                () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue("{}", Binary.class)),
                () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue(new BsonBinary(new byte[] { 1 }), Code.class)),
                () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue(new BsonString("s"), Symbol.class)),
                () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue(new BsonJavaScript("f"), CodeWithScope.class)),
                () -> MongoDBBaseTestFixtures
                        .assertExactlyIllegalArgument(() -> MongoDBBaseTestFixtures.generalCodecDecode(Binary.class, new BsonObjectId(ID))),
                () -> MongoDBBaseTestFixtures.assertExactlyIllegalArgument(() -> MongoDBBaseTestFixtures.generalCodecDecode(Code.class, new BsonInt32(5))));

        assertAll(() -> assertBinary(new byte[] { 1, 2 }, MongoDBBase.convertBsonValue(new byte[] { 1, 2 }, Binary.class)),
                () -> assertBinary(new byte[] { 3 }, MongoDBBase.convertBsonValue(ByteBuffer.wrap(new byte[] { 3 }), Binary.class)),
                () -> assertBinary(new byte[] { 4 }, MongoDBBase.convertBsonValue(new BsonBinary(new byte[] { 4 }), Binary.class)),
                () -> assertBinary(new byte[] { 5 }, MongoDBBase.readRow(new Document("_id", ID).append("b", new Binary(new byte[] { 5 })), Binary.class)),
                () -> assertEquals(new Code("f"), MongoDBBase.convertBsonValue(new BsonJavaScript("f"), Code.class)),
                () -> assertEquals(new CodeWithScope("f", new Document("a", 1)),
                        MongoDBBase.convertBsonValue(new BsonJavaScriptWithScope("f", new BsonDocument("a", new BsonInt32(1))), Code.class)),
                () -> assertEquals(new Symbol("s"), MongoDBBase.convertBsonValue(new BsonSymbol("s"), Symbol.class)),
                () -> assertEquals(new Code("x"), MongoDBBase.convertBsonValue(new Document("code", "x"), Code.class)),
                () -> assertNull(MongoDBBase.readRow(new Document("_id", null), Binary.class)));
    }

    // ---- Cyclic documents & lists ----

    @Test
    void cyclicDocumentsAndListsThrowIllegalArgumentExceptionNotStackOverflowError() {
        final Document cyclicDoc = new Document("k", 1);
        cyclicDoc.put("self", cyclicDoc);

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(cyclicDoc, BsonDocument.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(cyclicDoc, RawBsonDocument.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(cyclicDoc, Binary.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(cyclicDoc, BsonDocument.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(cyclicDoc, BsonArray.class));

        final List<Object> a = new ArrayList<>();
        final List<Object> b = new ArrayList<>();
        a.add(b);
        b.add(a);

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(a, BsonArray.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(a, RawBsonArray.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(a, BsonString.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(a, Decimal128.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("x", a), Decimal128.class));

        final Document shared = new Document("v", 7);
        final Document dag = new Document("first", shared).append("second", shared);
        final BsonDocument encodedDag = MongoDBBase.convertBsonValue(dag, BsonDocument.class);
        assertEquals(new BsonInt32(7), encodedDag.getDocument("first").getInt32("v"));
        assertEquals(new BsonInt32(7), encodedDag.getDocument("second").getInt32("v"));
    }

    @Test
    void legacyBinaryDocumentsNonStringKeysAndNativeArrayNullHandlingCoverRemainingBranches() {
        // legacyBinary with Short, Byte, Long subtypes and non-integral subtype (L4965)
        assertEquals(new Binary((byte) 2, new byte[] { 9 }),
                MongoDBBase.convertBsonValue(new Document("type", (short) 2).append("data", new byte[] { 9 }), Binary.class));
        assertEquals(new Binary((byte) 3, new byte[] { 9 }),
                MongoDBBase.convertBsonValue(new Document("type", (byte) 3).append("data", new byte[] { 9 }), Binary.class));
        assertEquals(new Binary((byte) 4, new byte[] { 9 }),
                MongoDBBase.convertBsonValue(new Document("type", 4L).append("data", new byte[] { 9 }), Binary.class));
        assertEquals(new Binary((byte) 1, new byte[] { 9 }),
                MongoDBBase.convertBsonValue(new Document("type", 1.5).append("data", new byte[] { 9 }), Binary.class));

        // toBsonValueClassFromDocument with ByteBuffer/Collection/Object[]/Integer data (L4912)
        assertArrayEquals(new byte[] { 1, 2 },
                MongoDBBase
                        .toEntity(
                                new Document("binaries", List.of(new Document("type", (byte) 0).append("data", java.nio.ByteBuffer.wrap(new byte[] { 1, 2 })))),
                                NativeEdgeBean.class)
                        .getBinaries()
                        .get(0)
                        .getData());
        assertArrayEquals(new byte[] { 1, 2 }, MongoDBBase
                .toEntity(new Document("binaries", List.of(new Document("type", (byte) 0).append("data", List.of((byte) 1, (byte) 2)))), NativeEdgeBean.class)
                .getBinaries()
                .get(0)
                .getData());
        assertArrayEquals(new byte[] { 1, 2 },
                MongoDBBase
                        .toEntity(new Document("binaries", List.of(new Document("type", (byte) 0).append("data", new Object[] { (byte) 1, (byte) 2 }))),
                                NativeEdgeBean.class)
                        .getBinaries()
                        .get(0)
                        .getData());
        assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("binaries", List.of(new Document("type", (byte) 0).append("data", 123))), NativeEdgeBean.class));

        // legacyCodeWithScope non-String code / non-Map scope (L4932) and non-String map key in isBsonValueBeanDocument (L7034)
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Document("code", 1).append("scope", new Document()), Code.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Document("code", "f()").append("scope", "bad"), Code.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(Map.of(1, "x"), Code.class));

        // decodedField with BsonArray containing / not containing BsonNull for BsonValue[] vs BsonInt32[] (L6450-6451)
        final BsonDocument withNullArr = new BsonDocument("a", new BsonArray(List.of(new BsonInt32(1), BsonNull.VALUE)));
        final BsonDocument withoutNullArr = new BsonDocument("a", new BsonArray(List.of(new BsonInt32(1))));
        assertArrayEquals(new BsonValue[] { new BsonInt32(1), BsonNull.VALUE }, read(BsonValue[].class, withNullArr).get(0));
        assertArrayEquals(new BsonInt32[] { new BsonInt32(1), null }, read(BsonInt32[].class, withNullArr).get(0));
        assertArrayEquals(new BsonInt32[] { new BsonInt32(1) }, read(BsonInt32[].class, withoutNullArr).get(0));

        // decodedNativeValue with Nullable<BsonNull> (L6473), raw Optional with BsonNull (L6473),
        // BsonString into List<Map<String, Object>> (L6481), and BsonDocument into String (L6485)
        final NativeEdgeBean nativeEdge = MongoDBBase.toEntity(
                new Document("nullWrapper", BsonNull.VALUE).append("rawOpt", BsonNull.VALUE).append("optInt", new BsonInt32(5)), NativeEdgeBean.class);
        assertEquals(com.landawn.abacus.util.u.Nullable.of(BsonNull.VALUE), nativeEdge.getNullWrapper());
        assertEquals(Optional.of(5L), nativeEdge.getOptInt());
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("maps", new BsonString("{\"a\":1}")), NativeEdgeBean.class));
        assertEquals("{\"a\": 1}", MongoDBBase.toEntity(new Document("text", new BsonDocument("a", new BsonInt32(1))), NativeEdgeBean.class).getText());
    }

    // ---- Helpers ----

    private static NativeItem item(final String name, final Object value) {
        return MongoDBBase.toEntity(new Document(name, value), NativeItem.class);
    }

    private static <T> List<T> read(final Class<T> target, final Object... rows) {
        @SuppressWarnings("unchecked")
        final MongoIterable<Object> source = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(source, Arrays.asList(rows));
        return MongoDBBase.toList(source, target);
    }

    private static Document legacyBinaryDocument(final Object type) {
        return new Document("type", type).append("data", new Binary(new byte[] { 3 }));
    }

    private static LegacyBean decodeLegacyBean(final BsonDocument doc) {
        return new MongoDBBase.GeneralCodec<>(LegacyBean.class).decode(new BsonDocumentReader(doc), DecoderContext.builder().build());
    }

    private static BsonValueHolder sampleHolder() {
        final BsonValueHolder holder = new BsonValueHolder();
        holder.setCount(new BsonInt64(5L));
        holder.setLabel(new BsonString("x"));
        holder.setAny(new BsonInt32(7));
        holder.setFlag(BsonBoolean.TRUE);
        holder.setExtra(new BsonDocument("a", new BsonInt32(1)));
        holder.setItems(new BsonArray(List.of(new BsonString("p"), new BsonInt32(2))));
        holder.setRaw(new RawBsonDocument(new BsonDocument("r", new BsonString("q")), MongoDBBase.codecRegistry.get(BsonDocument.class)));
        return holder;
    }

    private static void assertBinary(final byte[] expected, final Binary actual) {
        assertEquals(0, actual.getType());
        assertArrayEquals(expected, actual.getData());
    }

    // ---- Fixture types ----

    public static class NativeItem {
        public String text;
        public int count;
        public Long total;
        public BigDecimal price;
        public LocalDate day;
        public byte[] data;
        public List<String> tags;
        public Integer[] sizes;
        public Map<String, Integer> counts;
        public Map<String, List<Long>> groups;
        public com.landawn.abacus.util.u.Optional<String> note;
        public Nullable<Long> limit;
        public BsonString nativeText;
        public Object any;
        public Map<String, Object> fields;
        public Document document;
        public List<BsonValue> nativeValues;
        public com.landawn.abacus.util.u.Optional<BsonNull> nativeNull;
    }

    public record NativeRow(String text, long count, Map<String, Integer> counts, com.landawn.abacus.util.u.Optional<String> note) {
    }

    public static class TextKey {
        @Column("_id")
        public String key;
    }

    public static class NumberKey {
        @Column("_id")
        public long key;
    }

    public static class NativeKey {
        @Column("_id")
        public BsonValue key;
    }

    public record NativeEmbedded(Object any, BsonNull nil, List<BsonValue> entries, Map<String, Integer> counts, String text) {
    }

    public record Envelope(NativeEmbedded item, List<NativeEmbedded> items) {
    }

    public static class Address {
        public String city;
        public Integer zip;
    }

    public static class Person {
        private String id;
        public String name;
        public Long age;
        public Date born;
        public String[] tags;
        public Address address;
        public BsonInt32 raw;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public record EmbeddedAddress(Address address, List<Address> addresses, BsonDocument raw) {
    }

    public static class LongMap extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class IntMap extends LinkedHashMap<String, BsonInt32> {
        private static final long serialVersionUID = 1L;
    }

    public static class IntSet extends LinkedHashSet<BsonInt32> {
        private static final long serialVersionUID = 1L;
    }

    public static class IntList extends ArrayList<BsonInt32> {
        private static final long serialVersionUID = 1L;
    }

    public static final class ScriptCode extends Code {
        private static final long serialVersionUID = 1L;

        public ScriptCode(final String code) {
            super(code);
        }
    }

    public static class ValueHolderBean {
        private Object v;

        public Object getV() {
            return v;
        }

        public void setV(final Object v) {
            this.v = v;
        }
    }

    public static class CityBean {
        private String city;

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }
    }

    @SuppressWarnings("serial")
    public static class CustomBsonDocument extends BsonDocument {
    }

    public static class BsonValueHolder {
        private String id;
        private BsonInt64 count;
        private BsonString label;
        private BsonValue any;
        private BsonBoolean flag;
        private BsonDocument extra;
        private BsonArray items;
        private RawBsonDocument raw;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public BsonInt64 getCount() {
            return count;
        }

        public void setCount(final BsonInt64 count) {
            this.count = count;
        }

        public BsonString getLabel() {
            return label;
        }

        public void setLabel(final BsonString label) {
            this.label = label;
        }

        public BsonValue getAny() {
            return any;
        }

        public void setAny(final BsonValue any) {
            this.any = any;
        }

        public BsonBoolean getFlag() {
            return flag;
        }

        public void setFlag(final BsonBoolean flag) {
            this.flag = flag;
        }

        public BsonDocument getExtra() {
            return extra;
        }

        public void setExtra(final BsonDocument extra) {
            this.extra = extra;
        }

        public BsonArray getItems() {
            return items;
        }

        public void setItems(final BsonArray items) {
            this.items = items;
        }

        public RawBsonDocument getRaw() {
            return raw;
        }

        public void setRaw(final RawBsonDocument raw) {
            this.raw = raw;
        }
    }

    public static class Parent {
        private String name;
        private BsonValueHolder child;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public BsonValueHolder getChild() {
            return child;
        }

        public void setChild(final BsonValueHolder child) {
            this.child = child;
        }
    }

    public static class AbstractBsonContainers {
        private List<BsonValue> values;
        private Map<String, BsonNumber> numbers;

        public List<BsonValue> getValues() {
            return values;
        }

        public void setValues(final List<BsonValue> values) {
            this.values = values;
        }

        public Map<String, BsonNumber> getNumbers() {
            return numbers;
        }

        public void setNumbers(final Map<String, BsonNumber> numbers) {
            this.numbers = numbers;
        }
    }

    public record AbstractBsonRecord(BsonValue value, BsonNumber number) {
    }

    public static class BsonValueMapHolder {
        private Map<String, BsonValue> values;

        public Map<String, BsonValue> getValues() {
            return values;
        }

        public void setValues(final Map<String, BsonValue> values) {
            this.values = values;
        }
    }

    public static class RawArrayHolder {
        private RawBsonArray items;
        private RawBsonDocument raw;

        public RawBsonArray getItems() {
            return items;
        }

        public void setItems(final RawBsonArray items) {
            this.items = items;
        }

        public RawBsonDocument getRaw() {
            return raw;
        }

        public void setRaw(final RawBsonDocument raw) {
            this.raw = raw;
        }
    }

    public static class NumericHolder {
        private BsonInt64 bigBson;
        private BsonInt32 smallBson;
        private Long big;
        private Integer small;

        public BsonInt64 getBigBson() {
            return bigBson;
        }

        public void setBigBson(final BsonInt64 bigBson) {
            this.bigBson = bigBson;
        }

        public BsonInt32 getSmallBson() {
            return smallBson;
        }

        public void setSmallBson(final BsonInt32 smallBson) {
            this.smallBson = smallBson;
        }

        public Long getBig() {
            return big;
        }

        public void setBig(final Long big) {
            this.big = big;
        }

        public Integer getSmall() {
            return small;
        }

        public void setSmall(final Integer small) {
            this.small = small;
        }
    }

    public static class SimpleBsonValueBean {
        private BsonInt64 number;
        private BsonString text;

        public BsonInt64 getNumber() {
            return number;
        }

        public void setNumber(final BsonInt64 number) {
            this.number = number;
        }

        public BsonString getText() {
            return text;
        }

        public void setText(final BsonString text) {
            this.text = text;
        }
    }

    public static class BsonValueBean {
        private Binary b;
        private Code c;
        private CodeWithScope w;
        private Symbol s;
        private List<Code> codes;
        private List<Binary> binaries;

        public Binary getB() {
            return b;
        }

        public void setB(final Binary b) {
            this.b = b;
        }

        public Code getC() {
            return c;
        }

        public void setC(final Code c) {
            this.c = c;
        }

        public CodeWithScope getW() {
            return w;
        }

        public void setW(final CodeWithScope w) {
            this.w = w;
        }

        public Symbol getS() {
            return s;
        }

        public void setS(final Symbol s) {
            this.s = s;
        }

        public List<Code> getCodes() {
            return codes;
        }

        public void setCodes(final List<Code> codes) {
            this.codes = codes;
        }

        public List<Binary> getBinaries() {
            return binaries;
        }

        public void setBinaries(final List<Binary> binaries) {
            this.binaries = binaries;
        }
    }

    public static class Outer {
        private BsonValueBean inner;

        public BsonValueBean getInner() {
            return inner;
        }

        public void setInner(final BsonValueBean inner) {
            this.inner = inner;
        }
    }

    public record CodeRecord(Code c, Binary b) {
    }

    public record LegacyRecord(Binary b, List<Binary> lb, Code c, Symbol s) {
    }

    public static class SingleValueBean {
        public Code[] codeArray;
        public Optional<Code[]> maybeCodes;
        public Map<String, Code[]> codesByName;
        public List<BsonInt32> ints;
        public List<TimeZone> zones;
        public TimeZone[] zoneArray;
    }

    public record SingleValueRecord(List<Binary> lb, List<TimeZone> zones) {
    }

    public static class CollectionBean {
        public List<Map<String, Integer>> counts;
        public List<String> texts;
        public String[] array;
        public List<Long> longs;
        public List<BigDecimal> decimals;
        public Optional<List<Long>> maybe;
        public List<BsonValue> natives;
    }

    public record CollectionRecord(List<Map<String, Integer>> counts, List<String> texts, List<Long> longs) {
    }

    public static class TypedMapsBean {
        public List<Map<String, LocalDate>> days;
        public Map<String, LocalDate>[] dayArray;
        public List<Map<String, Code>> codes;
    }

    public record TypedMapsRecord(List<Map<String, LocalDate>> days) {
    }

    public static class DocumentArraysBean {
        public Document[] documents;
        public Optional<Document>[] maybes;
    }

    public record DocumentArraysRecord(Document[] documents, Optional<Document>[] maybes) {
    }

    public static class ComparablesBean {
        public List<Comparable<?>> values;
    }

    public static class LegacyBean {
        private Binary b;
        private List<Binary> lb;
        private Binary[] ab;
        private Optional<Binary> ob;
        private Map<String, Binary> mb;
        private List<Code> lc;
        private List<CodeWithScope> lw;
        private List<Symbol> ls;

        public Binary getB() {
            return b;
        }

        public void setB(final Binary b) {
            this.b = b;
        }

        public List<Binary> getLb() {
            return lb;
        }

        public void setLb(final List<Binary> lb) {
            this.lb = lb;
        }

        public Binary[] getAb() {
            return ab;
        }

        public void setAb(final Binary[] ab) {
            this.ab = ab;
        }

        public Optional<Binary> getOb() {
            return ob;
        }

        public void setOb(final Optional<Binary> ob) {
            this.ob = ob;
        }

        public Map<String, Binary> getMb() {
            return mb;
        }

        public void setMb(final Map<String, Binary> mb) {
            this.mb = mb;
        }

        public List<Code> getLc() {
            return lc;
        }

        public void setLc(final List<Code> lc) {
            this.lc = lc;
        }

        public List<CodeWithScope> getLw() {
            return lw;
        }

        public void setLw(final List<CodeWithScope> lw) {
            this.lw = lw;
        }

        public List<Symbol> getLs() {
            return ls;
        }

        public void setLs(final List<Symbol> ls) {
            this.ls = ls;
        }
    }

    public static class NativeEdgeBean {
        private com.landawn.abacus.util.u.Nullable<BsonNull> nullWrapper;
        private List<Map<String, Object>> maps;
        private List<Binary> binaries;
        @SuppressWarnings("rawtypes")
        private Optional rawOpt;
        private Optional<Long> optInt;
        private String text;

        public com.landawn.abacus.util.u.Nullable<BsonNull> getNullWrapper() {
            return nullWrapper;
        }

        public void setNullWrapper(final com.landawn.abacus.util.u.Nullable<BsonNull> nullWrapper) {
            this.nullWrapper = nullWrapper;
        }

        public List<Map<String, Object>> getMaps() {
            return maps;
        }

        public void setMaps(final List<Map<String, Object>> maps) {
            this.maps = maps;
        }

        public List<Binary> getBinaries() {
            return binaries;
        }

        public void setBinaries(final List<Binary> binaries) {
            this.binaries = binaries;
        }

        @SuppressWarnings("rawtypes")
        public Optional getRawOpt() {
            return rawOpt;
        }

        @SuppressWarnings("rawtypes")
        public void setRawOpt(final Optional rawOpt) {
            this.rawOpt = rawOpt;
        }

        public Optional<Long> getOptInt() {
            return optInt;
        }

        public void setOptInt(final Optional<Long> optInt) {
            this.optInt = optInt;
        }

        public String getText() {
            return text;
        }

        public void setText(final String text) {
            this.text = text;
        }
    }
}
