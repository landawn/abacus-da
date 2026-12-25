/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonDateTime;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonNull;
import org.bson.BsonObjectId;
import org.bson.BsonString;
import org.bson.BsonUndefined;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;

/** Native BSON values that an in-memory document holds are read as the Java values the driver would decode them to. */
class MongoNativeValueTest {
    private static final ObjectId ID = new ObjectId("507f1f77bcf86cd799439011");

    public static class Item {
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
        public Optional<String> note;
        public Nullable<Long> limit;
        public BsonString nativeText;
        public Object any;
        public Map<String, Object> fields;
        public Document document;
        public List<BsonValue> nativeValues;
        public Optional<BsonNull> nativeNull;
    }

    public record Row(String text, long count, Map<String, Integer> counts, Optional<String> note) {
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

    private static Item item(final String name, final Object value) {
        return MongoDBBase.toEntity(new Document(name, value), Item.class);
    }

    @Test
    void scalarsSupplyTheirJavaValues() {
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
    void typedContainersConvertEachEntry() {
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
    void recordsAndNestedBeansFollowTheSameRules() {
        final Document fields = new Document("text", new BsonString("x")).append("count", new BsonInt32(3))
                .append("counts", new BsonDocument("a", new BsonInt32(1)))
                .append("note", BsonNull.VALUE);
        assertEquals(new Row("x", 3, Map.of("a", 1), Optional.empty()), MongoDBBase.toEntity(fields, Row.class));
    }

    @Test
    void nullsAreAbsentUnlessTheTypeHoldsThem() {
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

    public record Embedded(Object any, BsonNull nil, List<BsonValue> entries, Map<String, Integer> counts, String text) {
    }

    public record Envelope(Embedded item, List<Embedded> items) {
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
            final Embedded expected = new Embedded(text, BsonNull.VALUE, entries, Map.of("a", 1), "x");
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
    void columnMappedIdentifierIsDecoded() {
        assertEquals("x", MongoDBBase.toEntity(new Document("_id", new BsonString("x")), TextKey.class).key);
        assertEquals(ID.toHexString(), MongoDBBase.toEntity(new Document("_id", new BsonObjectId(ID)), TextKey.class).key);
        assertNull(MongoDBBase.toEntity(new Document("_id", BsonNull.VALUE), TextKey.class).key);
        assertEquals(5L, MongoDBBase.toEntity(new Document("_id", new BsonInt64(5)), NumberKey.class).key);
        assertEquals(new BsonInt64(5), MongoDBBase.toEntity(new Document("_id", new BsonInt64(5)), NativeKey.class).key);
    }

    @Test
    void incompatibleValuesAreStillRejected() {
        assertThrows(NumberFormatException.class, () -> item("total", new BsonString("x")));
        // A scalar is no document, even if its text could be parsed as one.
        assertThrows(IllegalArgumentException.class, () -> item("counts", new BsonInt32(1)));
        assertThrows(IllegalArgumentException.class, () -> item("counts", new BsonString("{\"a\": 1}")));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new BsonString("{}"), TextKey[].class));
        // As for the Double 1.5: a typed array does not drop the fraction.
        assertThrows(NumberFormatException.class, () -> MongoDBBase.convertBsonValue(1.5, Integer[].class));
        assertThrows(NumberFormatException.class, () -> MongoDBBase.convertBsonValue(new BsonDouble(1.5), Integer[].class));
        assertArrayEquals(new Integer[] { 2 }, MongoDBBase.convertBsonValue(new BsonInt32(2), Integer[].class));
        // The driver has no Java form for this type, it decodes to a native value again.
        assertThrows(NumberFormatException.class, () -> MongoDBBase.convertBsonValue(new BsonUndefined(), Integer[].class));
    }
}
