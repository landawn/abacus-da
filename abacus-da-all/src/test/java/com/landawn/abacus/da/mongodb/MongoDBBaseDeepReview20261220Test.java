/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SimpleTimeZone;
import java.util.TimeZone;
import java.util.UUID;

import org.bson.BsonArray;
import org.bson.BsonBinarySubType;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonInt32;
import org.bson.BsonReader;
import org.bson.BsonString;
import org.bson.BsonWriter;
import org.bson.Document;
import org.bson.RawBsonArray;
import org.bson.RawBsonDocument;
import org.bson.UuidRepresentation;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.configuration.CodecRegistries;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.types.BSONTimestamp;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.mongodb.BasicDBObject;
import com.mongodb.client.MongoIterable;

/**
 * Deterministic unit tests for the 2026-12-20 deep-review fixes in {@link MongoDBBase} and {@link MongoCollectionSupport}.
 */
public class MongoDBBaseDeepReview20261220Test {

    // ---- Test model types ----

    public static class BigDecList extends ArrayList<BigDecimal> {
        private static final long serialVersionUID = 1L;
    }

    public static class IntList extends ArrayList<Integer> {
        private static final long serialVersionUID = 1L;
    }

    public static class StrList extends ArrayList<String> {
        private static final long serialVersionUID = 1L;
    }

    public static class LongMap extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class PrecisionBean {
        private Instant instant;
        private Date date;
        private long millis;
        private BigInteger bigInt;

        public Instant getInstant() {
            return instant;
        }

        public void setInstant(final Instant instant) {
            this.instant = instant;
        }

        public Date getDate() {
            return date;
        }

        public void setDate(final Date date) {
            this.date = date;
        }

        public long getMillis() {
            return millis;
        }

        public void setMillis(final long millis) {
            this.millis = millis;
        }

        public BigInteger getBigInt() {
            return bigInt;
        }

        public void setBigInt(final BigInteger bigInt) {
            this.bigInt = bigInt;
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

    public static class PublicFieldOnly {
        public String name = "raw";
    }

    public record RecordWithLists(List<Integer> ints, List<ByteBuffer> bufs, List<String> strings) {
    }

    public static class NumericRowBean {
        private String count;

        public NumericRowBean() {
        }

        public NumericRowBean(final String count) {
            this.count = count;
        }

        public String getCount() {
            return count;
        }

        public void setCount(final String count) {
            this.count = count;
        }
    }

    // ---- Helper methods ----

    private static <T> BsonDocument encodeField(final Codec<T> codec, final T value) {
        final BsonDocument holder = new BsonDocument();
        try (BsonDocumentWriter writer = new BsonDocumentWriter(holder)) {
            writer.writeStartDocument();
            writer.writeName("v");
            codec.encode(writer, value, EncoderContext.builder().build());
            writer.writeEndDocument();
        }
        return holder;
    }

    private static <T> T decodeField(final Codec<T> codec, final BsonDocument holder) {
        try (BsonDocumentReader reader = new BsonDocumentReader(holder)) {
            reader.readStartDocument();
            reader.readName();
            final T decoded = codec.decode(reader, DecoderContext.builder().build());
            reader.readEndDocument();
            return decoded;
        }
    }

    // ---- F1: Decimal128 64-bit precision preservation ----

    @Test
    public void testDecimal128PreservesFull64BitPrecisionAcrossTargets() {
        // 2^53 + 1: narrowing through doubleValue() loses the low bit and produces 9007199254740992L.
        final long exact = 9_007_199_254_740_993L;
        final Decimal128 dec = Decimal128.parse("9007199254740993");
        final Decimal128 negZero = Decimal128.parse("-0.0");

        assertEquals(exact, MongoDBBase.convertBsonValue(dec, Long.class));
        assertEquals(exact, MongoDBBase.convertBsonValue(dec, long.class));
        assertEquals(BigInteger.valueOf(exact), MongoDBBase.convertBsonValue(dec, BigInteger.class));
        assertEquals(Instant.ofEpochMilli(exact), MongoDBBase.convertBsonValue(dec, Instant.class));
        assertEquals(new Date(exact), MongoDBBase.convertBsonValue(dec, Date.class));
        assertEquals(new Timestamp(exact), MongoDBBase.convertBsonValue(dec, Timestamp.class));
        assertEquals(LocalDateTime.ofInstant(Instant.ofEpochMilli(exact), ZoneOffset.UTC), MongoDBBase.convertBsonValue(dec, LocalDateTime.class));
        assertEquals(ZonedDateTime.ofInstant(Instant.ofEpochMilli(exact), ZoneOffset.UTC), MongoDBBase.convertBsonValue(dec, ZonedDateTime.class));
        assertEquals(OffsetDateTime.ofInstant(Instant.ofEpochMilli(exact), ZoneOffset.UTC), MongoDBBase.convertBsonValue(dec, OffsetDateTime.class));

        // Negative zero (-0.0) has no BigDecimal form; must convert cleanly to 0 / epoch 0 without ArithmeticException.
        assertEquals(0L, MongoDBBase.convertBsonValue(negZero, Long.class));
        assertEquals(Instant.EPOCH, MongoDBBase.convertBsonValue(negZero, Instant.class));
        assertEquals(new Date(0L), MongoDBBase.convertBsonValue(negZero, Date.class));
        assertEquals(LocalDateTime.ofInstant(Instant.EPOCH, ZoneOffset.UTC), MongoDBBase.convertBsonValue(negZero, LocalDateTime.class));

        // Non-finite Decimal128 values remain valid for Double without throwing in exactDecimalSource.
        assertTrue(Double.isNaN(MongoDBBase.convertBsonValue(Decimal128.parse("NaN"), Double.class)));
        assertTrue(Double.isInfinite(MongoDBBase.convertBsonValue(Decimal128.parse("Infinity"), Double.class)));

        // Mutable bean properties must also preserve exact 64-bit precision.
        final Document doc = new Document("instant", dec).append("date", dec).append("millis", dec).append("bigInt", dec);
        final PrecisionBean bean = MongoDBBase.toEntity(doc, PrecisionBean.class);
        assertEquals(Instant.ofEpochMilli(exact), bean.getInstant());
        assertEquals(new Date(exact), bean.getDate());
        assertEquals(exact, bean.getMillis());
        assertEquals(BigInteger.valueOf(exact), bean.getBigInt());
    }

    // ---- F2: GeneralCodec.decode at State.INITIAL for BsonDocument & RawBsonDocument ----

    @Test
    public void testGeneralCodecDecodesBsonDocumentAndRawBsonDocumentAtInitialState() {
        final BsonDocument source = new BsonDocument("a", new BsonInt32(1)).append("b", new BsonString("ok"));

        final MongoDBBase.GeneralCodec<BsonDocument> bsonDocCodec = new MongoDBBase.GeneralCodec<>(BsonDocument.class);
        try (BsonDocumentReader reader = new BsonDocumentReader(source)) {
            final BsonDocument decoded = bsonDocCodec.decode(reader, DecoderContext.builder().build());
            assertEquals(source, decoded);
        }

        // Also tolerate null DecoderContext at State.INITIAL.
        try (BsonDocumentReader reader = new BsonDocumentReader(source)) {
            final BsonDocument decoded = bsonDocCodec.decode(reader, null);
            assertEquals(source, decoded);
        }

        final MongoDBBase.GeneralCodec<RawBsonDocument> rawCodec = new MongoDBBase.GeneralCodec<>(RawBsonDocument.class);
        try (BsonDocumentReader reader = new BsonDocumentReader(source)) {
            final RawBsonDocument decoded = rawCodec.decode(reader, DecoderContext.builder().build());
            assertInstanceOf(RawBsonDocument.class, decoded);
            assertEquals(source, decoded);
        }
    }

    // ---- F3: GeneralCodec.withUuidRepresentation propagates to nested registry ----

    @Test
    public void testGeneralCodecWithUuidRepresentationPropagatesToArraysAndObjects() {
        final UUID id = UUID.fromString("12345678-1234-5678-9abc-def012345678");
        final CodecRegistry standardRegistry = CodecRegistries.withUuidRepresentation(MongoDBBase.codecRegistry, UuidRepresentation.STANDARD);

        final Codec<UUID[]> arrayCodec = standardRegistry.get(UUID[].class);
        final BsonDocument encodedArray = encodeField(arrayCodec, new UUID[] { id });
        assertEquals(1, encodedArray.getArray("v").size());
        assertEquals(BsonBinarySubType.UUID_STANDARD.getValue(), encodedArray.getArray("v").get(0).asBinary().getType());
        assertArrayEquals(new UUID[] { id }, decodeField(arrayCodec, encodedArray));

        final Codec<Object> objectCodec = new MongoDBBase.GeneralCodec<>(Object.class).withUuidRepresentation(UuidRepresentation.STANDARD);
        final BsonDocument encodedObj = encodeField(objectCodec, id);
        assertEquals(BsonBinarySubType.UUID_STANDARD.getValue(), encodedObj.getBinary("v").getType());
    }

    // ---- F4: convertBsonValue for bound Collection subclasses ----

    @Test
    public void testConvertBsonValueForBoundCollectionSubclasses() {
        // Scale preserved for BigDecimal elements; blank string yields null.
        final BigDecList decimals = MongoDBBase.convertBsonValue("1.00", BigDecList.class);
        assertEquals(1, decimals.size());
        assertEquals(new BigDecimal("1.00"), decimals.get(0));
        assertEquals(2, decimals.get(0).scale());
        assertNull(MongoDBBase.convertBsonValue("   ", BigDecList.class));

        // Object[] input treated as target kind and converted element-by-element.
        final BigDecList fromArray = MongoDBBase.convertBsonValue(new Object[] { "1.00", "2.50" }, BigDecList.class);
        assertEquals(List.of(new BigDecimal("1.00"), new BigDecimal("2.50")), fromArray);

        // IntList rejects fractional string instead of silently truncating to 1; blank yields null.
        assertThrows(RuntimeException.class, () -> MongoDBBase.convertBsonValue("1.1", IntList.class));
        assertNull(MongoDBBase.convertBsonValue("  ", IntList.class));
        assertEquals(List.of(42), MongoDBBase.convertBsonValue("42", IntList.class));

        // StrList preserves leading zeros, commas, and whitespace-only strings without splitting or nulling.
        assertEquals(List.of("007"), MongoDBBase.convertBsonValue("007", StrList.class));
        assertEquals(List.of("1, 2"), MongoDBBase.convertBsonValue("1, 2", StrList.class));
        assertEquals(List.of("   "), MongoDBBase.convertBsonValue("   ", StrList.class));
    }

    // ---- F5: Cyclic documents & 2-hop cyclic lists throw IAE, never StackOverflowError ----

    @Test
    public void testCyclicDocumentsAndListsThrowIllegalArgumentExceptionNotStackOverflowError() {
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

        // Non-cyclic shared-reference DAG must still succeed.
        final Document shared = new Document("v", 7);
        final Document dag = new Document("first", shared).append("second", shared);
        final BsonDocument encodedDag = MongoDBBase.convertBsonValue(dag, BsonDocument.class);
        assertEquals(new BsonInt32(7), encodedDag.getDocument("first").getInt32("v"));
        assertEquals(new BsonInt32(7), encodedDag.getDocument("second").getInt32("v"));
    }

    // ---- F6: GeneralCodec.parseLocale multi-variant BCP 47 with script ----

    @Test
    public void testParseLocaleMultiVariantWithScriptRoundTrips() {
        final Locale parsed = MongoDBBase.convertBsonValue("sl_SI_rozaj_biske_#Latn", Locale.class);
        assertEquals("sl", parsed.getLanguage());
        assertEquals("SI", parsed.getCountry());
        assertEquals("Latn", parsed.getScript());
        assertEquals("rozaj_biske", parsed.getVariant());
    }

    // ---- F7: RowListCollector preserves subtype & Document identity on mixed iterables ----

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testToListPreservesSubtypeAndDocumentIdentityOnMixedIterables() {
        final AdminUser admin = new AdminUser("alice", "super");
        final Document plainDoc = new Document("name", "bob");
        final MongoIterable<Object> mixedBeans = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(mixedBeans, List.of(admin, plainDoc));

        final List<BaseUser> users = MongoDBBase.toList(mixedBeans, BaseUser.class);
        assertEquals(2, users.size());
        assertSame(admin, users.get(0));
        assertEquals("super", ((AdminUser) users.get(0)).getRole());
        assertEquals("bob", users.get(1).getName());

        final Document rawDoc = new Document("name", "first");
        final MongoIterable<Object> mixedMaps = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(mixedMaps, List.of(rawDoc, new BaseUser("second")));

        final List<Map> maps = MongoDBBase.toList(mixedMaps, Map.class);
        assertEquals(2, maps.size());
        assertEquals(Map.of("name", "first"), maps.get(0));
        assertEquals("second", maps.get(1).get("name"));
    }

    // ---- F9: toJson(BasicDBObject) rejects null ----

    @Test
    public void testToJsonBasicDBObjectRejectsNull() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toJson((BasicDBObject) null));
    }

    // ---- F10: toBSONObject & toDBObject reject getter-less entities like toDocument ----

    @Test
    public void testToBsonObjectAndToDbObjectRejectGetterlessEntity() {
        final String expected = "No property getter/setter method found in the specified entity: " + PublicFieldOnly.class.getCanonicalName();
        final IllegalArgumentException bsonEx = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toBSONObject(new PublicFieldOnly()));
        final IllegalArgumentException dbEx = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toDBObject(new PublicFieldOnly()));

        assertEquals(expected, bsonEx.getMessage());
        assertEquals(expected, dbEx.getMessage());
    }

    // ---- F11: Record List<Integer> & List<ByteBuffer> handle blank text and base64 ----

    @Test
    public void testRecordCollectionComponentsHandleBlankStringsAndByteBufferText() {
        final RecordWithLists blank = MongoDBBase.toEntity(new Document("ints", "").append("bufs", "   ").append("strings", ""), RecordWithLists.class);
        assertNull(blank.ints());
        assertNull(blank.bufs());
        assertEquals(List.of(""), blank.strings());

        // "AQID" is standard Base64 for {1, 2, 3}.
        final RecordWithLists populated = MongoDBBase.toEntity(new Document("ints", "7").append("bufs", "AQID").append("strings", "hi"), RecordWithLists.class);
        assertEquals(List.of(7), populated.ints());
        assertEquals(1, populated.bufs().size());
        final ByteBuffer buf = populated.bufs().get(0);
        final byte[] bytes = new byte[buf.remaining()];
        buf.get(bytes);
        assertArrayEquals(new byte[] { 1, 2, 3 }, bytes);
        assertEquals(List.of("hi"), populated.strings());
    }

    // ---- F12: extractData(rows, LongMap.class) independent of first-row type ----

    @Test
    public void testExtractDataForBoundMapSubclassIsIndependentOfRowOrder() {
        final NumericRowBean beanRow = new NumericRowBean("10");
        final Document docRow = new Document("count", "20");

        final Dataset beanFirst = MongoDBBase.extractData(List.of(beanRow, docRow), LongMap.class);
        assertEquals(List.of("count"), beanFirst.columnNames());
        assertEquals(10L, (Long) beanFirst.get(0, 0));
        assertEquals(20L, (Long) beanFirst.get(1, 0));

        final Dataset docFirst = MongoDBBase.extractData(List.of(docRow, beanRow), LongMap.class);
        assertEquals(List.of("count"), docFirst.columnNames());
        assertEquals(20L, (Long) docFirst.get(0, 0));
        assertEquals(10L, (Long) docFirst.get(1, 0));
    }

    @Test
    public void primitiveArrayUsesTheSameCustomCodecAsBoxedArrayAndList() {
        final Codec<Integer> custom = new Codec<>() {
            @Override
            public Class<Integer> getEncoderClass() {
                return Integer.class;
            }

            @Override
            public void encode(final BsonWriter writer, final Integer value, final EncoderContext context) {
                writer.writeString("val" + value);
            }

            @Override
            public Integer decode(final BsonReader reader, final DecoderContext context) {
                return Integer.valueOf(reader.readString().substring(3));
            }
        };
        final CodecRegistry registry = CodecRegistries.fromRegistries(CodecRegistries.fromCodecs(custom), MongoDBBase.codecRegistry);
        final Document input = new Document("primitive", new int[] { 3, 4 }).append("boxed", new Integer[] { 3, 4 }).append("list", List.of(3, 4));
        final BsonDocument encoded = input.toBsonDocument(Document.class, registry);
        assertEquals(new BsonArray(List.of(new BsonString("val3"), new BsonString("val4"))), encoded.getArray("primitive"));
        assertEquals(encoded.getArray("list"), encoded.getArray("primitive"));
        assertEquals(encoded.getArray("boxed"), encoded.getArray("primitive"));
    }

    @Test
    public void testGeneralCodecEncodesAndDecodesAllPrimitiveAndObjectArrays() {
        final int[] ints = { 1, -2, 3 };
        final Codec<int[]> intCodec = MongoDBBase.codecRegistry.get(int[].class);
        assertArrayEquals(ints, decodeField(intCodec, encodeField(intCodec, ints)));

        final long[] longs = { 10L, Long.MAX_VALUE };
        final Codec<long[]> longCodec = MongoDBBase.codecRegistry.get(long[].class);
        assertArrayEquals(longs, decodeField(longCodec, encodeField(longCodec, longs)));

        final double[] doubles = { 1.5, -2.25 };
        final Codec<double[]> doubleCodec = MongoDBBase.codecRegistry.get(double[].class);
        assertArrayEquals(doubles, decodeField(doubleCodec, encodeField(doubleCodec, doubles)));

        final float[] floats = { 1.5f, -3.5f };
        final Codec<float[]> floatCodec = MongoDBBase.codecRegistry.get(float[].class);
        assertArrayEquals(floats, decodeField(floatCodec, encodeField(floatCodec, floats)));

        final short[] shorts = { 7, -8 };
        final Codec<short[]> shortCodec = MongoDBBase.codecRegistry.get(short[].class);
        assertArrayEquals(shorts, decodeField(shortCodec, encodeField(shortCodec, shorts)));

        final boolean[] booleans = { true, false, true };
        final Codec<boolean[]> boolCodec = MongoDBBase.codecRegistry.get(boolean[].class);
        assertArrayEquals(booleans, decodeField(boolCodec, encodeField(boolCodec, booleans)));

        final char[] chars = { 'a', 'Z' };
        final Codec<char[]> charCodec = MongoDBBase.codecRegistry.get(char[].class);
        assertArrayEquals(chars, decodeField(charCodec, encodeField(charCodec, chars)));

        final Object[] homogeneous = { "x", "y", "z" };
        final Codec<Object[]> objCodec = MongoDBBase.codecRegistry.get(Object[].class);
        assertArrayEquals(homogeneous, decodeField(objCodec, encodeField(objCodec, homogeneous)));

        final Object[] heterogeneous = { 1, null, "mid", 2L, true };
        assertArrayEquals(heterogeneous, decodeField(objCodec, encodeField(objCodec, heterogeneous)));
    }

    // ---- F14: addLegacyBsonTimestampSeconds tolerates custom SimpleTimeZone without ZoneId ----

    @Test
    public void testLegacyBsonTimestampParsingToleratesCustomSimpleTimeZoneDefault() {
        final TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(new SimpleTimeZone(3_600_000, "CUSTOM_NON_IANA_TZ"));
            final MongoDBBase.GeneralCodec<BSONTimestamp> codec = new MongoDBBase.GeneralCodec<>(BSONTimestamp.class);
            final BSONTimestamp decoded = decodeField(codec, new BsonDocument("v", new BsonString("TS time:Thu Jan 01 00:00:07 GMT 1970 inc:3")));
            assertEquals(new BSONTimestamp(7, 3), decoded);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    // ---- F15: Binary document conversion rejects case-variant DATA field ----

    @Test
    public void testBinaryFromDocumentInspectsCaseVariantDataField() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(new Document("DATA", "not-binary"), Binary.class));
    }

    // ---- Support F16: DocumentColumns fails fast on null + non-null row mix ----

    @Test
    public void testDocumentColumnsFailsFastOnNullAndNonNullRowMix() {
        final Document doc = new Document("a", 1);

        final MongoCollectionSupport.DocumentColumns docThenNull = new MongoCollectionSupport.DocumentColumns(null);
        docThenNull.accept(doc);
        docThenNull.accept(null);
        docThenNull.accept(new Document("b", 2));
        final IllegalArgumentException ex1 = assertThrows(IllegalArgumentException.class, docThenNull::toDataset);
        assertEquals("'row' cannot be null", ex1.getMessage());

        final MongoCollectionSupport.DocumentColumns nullThenDoc = new MongoCollectionSupport.DocumentColumns(null);
        nullThenDoc.accept(null);
        nullThenDoc.accept(doc);
        final IllegalArgumentException ex2 = assertThrows(IllegalArgumentException.class, nullThenDoc::toDataset);
        assertEquals("'row' cannot be null", ex2.getMessage());

        final MongoCollectionSupport.DocumentColumns allNull = new MongoCollectionSupport.DocumentColumns(null);
        allNull.accept(null);
        allNull.accept(null);
        assertEquals(0, allNull.toDataset().size());
    }

    // ---- Support: normalizeUpdate zero-copy when _id is absent ----

    @Test
    public void testUpdateDocumentAvoidsCopyWhenIdIsAbsentAndCopiesWhenIdIsPresent() {
        final Document withoutId = new Document("name", "alice").append("age", 30);
        final Document wrappedWithoutId = (Document) MongoCollectionSupport.updateDocument(withoutId);
        assertSame(withoutId, wrappedWithoutId.get("$set"));

        final Document withId = new Document("_id", 1).append("name", "bob");
        final Document wrappedWithId = (Document) MongoCollectionSupport.updateDocument(withId);
        assertNotSame(withId, wrappedWithId.get("$set"));
        assertEquals(new Document("name", "bob"), wrappedWithId.get("$set"));
        assertEquals(1, withId.get("_id"));
    }

    // ---- Support: extractDottedColumns converts bound Map values ----

    @Test
    public void testExtractDottedColumnsConvertsBoundMapValues() {
        final List<Document> rows = List.of(new Document("meta", new Document("count", "42")), new Document("meta", new Document("count", 9)));
        final Dataset ds = MongoCollectionSupport.extractDottedColumns(List.of("meta.count"), rows, LongMap.class);
        assertEquals(List.of("meta.count"), ds.columnNames());
        assertEquals(42L, (Long) ds.get(0, 0));
        assertEquals(9L, (Long) ds.get(1, 0));
    }

    // ---- Support: singleValueCellMapper & isSingleValueRowType ----

    @Test
    public void testSingleValueCellMapperAndRowTypeClassifier() {
        assertTrue(MongoCollectionSupport.isSingleValueRowType(Binary.class));
        assertTrue(MongoCollectionSupport.isSingleValueRowType(TimeZone.class));
        assertFalse(MongoCollectionSupport.isSingleValueRowType(Document.class));
        assertFalse(MongoCollectionSupport.isSingleValueRowType(Object.class));
        assertFalse(MongoCollectionSupport.isSingleValueRowType(Map.class));
        assertFalse(MongoCollectionSupport.isSingleValueRowType(BaseUser.class));

        final var holderMapper = MongoCollectionSupport.singleValueCellMapper("v", Holder.class);
        assertNull(holderMapper.apply(new Document("_id", 1)));
        assertNull(holderMapper.apply(new Document("v", null)));
        assertEquals("ok", ((Holder<?>) holderMapper.apply(new Document("v", "ok"))).value());

        final var binaryMapper = MongoCollectionSupport.singleValueCellMapper("payload", Binary.class);
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> binaryMapper.apply(new Document("payload", "not-binary")));
        assertTrue(ex.getMessage().contains("Binary"), ex.getMessage());
        assertTrue(ex.getMessage().contains("payload"), ex.getMessage());
        assertInstanceOf(IllegalArgumentException.class, ex.getCause());

        final var dotted = MongoCollectionSupport.singleValueCellMapper("meta.payload", Binary.class);
        final IllegalArgumentException nested = assertThrows(IllegalArgumentException.class,
                () -> dotted.apply(new Document("meta", new Document("payload", "not-binary"))));
        assertTrue(nested.getMessage().contains("meta.payload"), nested.getMessage());

        final var tzMapper = MongoCollectionSupport.singleValueCellMapper("tz", TimeZone.class);
        final IllegalArgumentException tzEx = assertThrows(IllegalArgumentException.class, () -> tzMapper.apply(new Document("tz", "Not/A_Real_Zone")));
        assertTrue(tzEx.getMessage().contains("Not/A_Real_Zone") && tzEx.getMessage().contains("tz"), tzEx.getMessage());
    }
}
