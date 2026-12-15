package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.TimeZone;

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
import org.bson.BsonMaxKey;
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
import org.bson.RawBsonDocument;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.json.JsonReader;
import org.bson.types.BSONTimestamp;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.MaxKey;
import org.bson.types.MinKey;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;

import com.mongodb.client.FindIterable;

/**
 * Regression tests for a set of 2026-11-20 fixes of {@link MongoDBBase.GeneralCodec}.
 */
public class MongoDBBaseReview20261120Test {

    /** Writes {@code value} with a {@code GeneralCodec} of {@code cls} as the field {@code v} of a document and returns that BSON value. */
    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static BsonValue encode(final Class<?> cls, final Object value) {
        final BsonDocument document = new BsonDocument();
        final BsonDocumentWriter writer = new BsonDocumentWriter(document);
        writer.writeStartDocument();
        writer.writeName("v");
        new MongoDBBase.GeneralCodec(cls).encode(writer, value, EncoderContext.builder().build());
        writer.writeEndDocument();

        return document.get("v");
    }

    /** Reads the BSON value {@code value} with a {@code GeneralCodec} of {@code cls}. */
    private static <T> T decode(final Class<T> cls, final BsonValue value) {
        final BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument("v", value));
        reader.readStartDocument();
        reader.readName();

        return new MongoDBBase.GeneralCodec<>(cls).decode(reader, DecoderContext.builder().build());
    }

    /**
     * A value of a subclass that has a driver codec of its own is written with that codec: GeneralCodec&lt;Code&gt; wrote a
     * {@link CodeWithScope} with the {@link Code} codec, as plain JavaScript code, dropping its scope (earlier versions kept it). A subclass
     * without a driver codec of its own keeps the declared class's codec, and values of the class itself are unchanged.
     */
    @Test
    public void generalCodec_subclassWithItsOwnDriverCodec_isWrittenWithThatCodec() {
        final BsonValue withScope = encode(Code.class, new CodeWithScope("f()", new Document("a", 1)));

        assertInstanceOf(BsonJavaScriptWithScope.class, withScope, String.valueOf(withScope));
        assertEquals("f()", withScope.asJavaScriptWithScope().getCode());
        assertEquals(new BsonDocument("a", new BsonInt32(1)), withScope.asJavaScriptWithScope().getScope());

        final CodeWithScope readBack = decode(CodeWithScope.class, withScope);
        assertEquals(new CodeWithScope("f()", new Document("a", 1)), readBack);

        assertAll(() -> assertEquals("f()", encode(Code.class, new Code("f()")).asJavaScript().getCode()),
                // an anonymous Binary subclass has no driver codec: still written by the Binary codec, as BSON binary
                () -> {
                    final BsonValue binary = encode(Binary.class, new Binary((byte) 1, new byte[] { 7 }) {
                    });
                    assertInstanceOf(BsonBinary.class, binary);
                    assertEquals(1, binary.asBinary().getType());
                    assertArrayEquals(new byte[] { 7 }, binary.asBinary().getData());
                },
                // subclasses of BsonValue and BsonDocument: written as themselves, as before
                () -> assertEquals(new BsonInt64(5), encode(BsonValue.class, new BsonInt64(5))),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), encode(BsonDocument.class, RawBsonDocument.parse("{a: 1}"))),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), encode(BsonValue.class, RawBsonDocument.parse("{a: 1}"))));
    }

    /**
     * GeneralCodec&lt;BsonValue&gt; writes {@code BsonNull.VALUE} as BSON null and must read it back as that value (it read
     * {@code null}, so it did not round-trip its own output), as the driver's {@code BsonValueCodec} does. Object and the
     * BSON value classes BsonNull is not an instance of keep reading BSON null as {@code null}.
     */
    @Test
    public void generalCodec_bsonValueTarget_readsBsonNullBackAsBsonNullValue() {
        final BsonValue written = encode(BsonValue.class, BsonNull.VALUE);

        assertSame(BsonNull.VALUE, written);
        assertSame(BsonNull.VALUE, decode(BsonValue.class, written));

        assertAll(() -> assertSame(BsonNull.VALUE, decode(BsonNull.class, BsonNull.VALUE)), //
                () -> assertNull(decode(Object.class, BsonNull.VALUE)), //
                () -> assertNull(decode(BsonInt64.class, BsonNull.VALUE)), //
                () -> assertNull(decode(BsonNumber.class, BsonNull.VALUE)), //
                () -> assertNull(decode(Code.class, BsonNull.VALUE)));
    }

    /**
     * A BSON string that a BSON value class cannot be read from is an {@link IllegalArgumentException}, as the decode Javadoc
     * states and as for every other value such a class cannot be read from: {@code "5"} for BsonInt64 escaped as the abacus
     * {@code ParsingException} of a failed bean parse. The text earlier versions wrote is still read.
     */
    @Test
    public void generalCodec_unreadableTextForBsonValueClass_isIllegalArgument() {
        assertAll(() -> assertExactlyIllegalArgument(BsonInt64.class, "5"), //
                () -> assertExactlyIllegalArgument(BsonInt32.class, "5"), //
                () -> assertExactlyIllegalArgument(BsonBoolean.class, "true"), //
                () -> assertExactlyIllegalArgument(Binary.class, "x"), //
                () -> assertExactlyIllegalArgument(BsonInt64.class, "x"));

        assertAll(() -> assertSame(BsonNull.VALUE, decode(BsonNull.class, new BsonString("BsonNull"))),
                () -> assertEquals(new BsonTimestamp(7, 3), decode(BsonTimestamp.class, new BsonString(new BsonTimestamp(7, 3).toString()))),
                () -> assertEquals(new BsonString("5"), decode(BsonString.class, new BsonString("5"))),
                () -> assertEquals(new BsonString("5"), decode(BsonValue.class, new BsonString("5"))));
    }

    private static void assertExactlyIllegalArgument(final Class<?> cls, final String text) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> decode(cls, new BsonString(text)));

        assertEquals(IllegalArgumentException.class, e.getClass(), cls.getName() + " <- \"" + text + "\": " + e);
    }

    /**
     * A BSON value class with a driver codec is written as itself, never as text, and earlier versions wrote text only for
     * the classes without bean properties (their {@code toString}) and the containers (JSON). Any other BSON string read for
     * such a class must be an {@link IllegalArgumentException}: it was parsed as the JSON of the class's bean properties and
     * fabricated a value ({@code "{}"} as BsonInt64 0, BsonBoolean false, Code{code=null}; {@code {"value": 5}} as BsonInt64
     * 5) or failed with a NullPointerException ({@code "{}"} as Binary). What encode writes, the text and documents earlier
     * versions wrote, and the text of classes encode writes as text (Decimal128, ObjectId, MinKey) still read back.
     */
    @Test
    public void generalCodec_bsonValueClassText_readsOnlyTheTextEarlierVersionsWrote() {
        assertAll(() -> assertExactlyIllegalArgument(BsonInt64.class, "{}"), //
                () -> assertExactlyIllegalArgument(BsonInt64.class, "{\"value\": 5}"), //
                () -> assertExactlyIllegalArgument(BsonInt64.class, "{\"value\":5}"), //
                () -> assertExactlyIllegalArgument(BsonInt32.class, "{}"), //
                () -> assertExactlyIllegalArgument(BsonDouble.class, "{\"value\": 1.5}"), //
                () -> assertExactlyIllegalArgument(BsonDecimal128.class, "{\"value\": 5}"), //
                () -> assertExactlyIllegalArgument(BsonBoolean.class, "{}"), //
                () -> assertExactlyIllegalArgument(BsonDateTime.class, "{\"value\": 5}"), //
                () -> assertExactlyIllegalArgument(Binary.class, "{}"), //
                () -> assertExactlyIllegalArgument(Binary.class, "{\"type\": 0, \"data\": [1]}"), //
                () -> assertExactlyIllegalArgument(BsonBinary.class, "{\"type\": 0, \"data\": [1]}"), //
                () -> assertExactlyIllegalArgument(Code.class, "{}"), //
                () -> assertExactlyIllegalArgument(Code.class, "{\"code\": \"f\"}"), //
                () -> assertExactlyIllegalArgument(CodeWithScope.class, "{}"), //
                () -> assertExactlyIllegalArgument(Symbol.class, "{}"), //
                () -> assertExactlyIllegalArgument(BsonJavaScript.class, "{\"code\": \"f\"}"), //
                () -> assertExactlyIllegalArgument(BsonSymbol.class, "{\"symbol\": \"s\"}"), //
                () -> assertExactlyIllegalArgument(BsonRegularExpression.class, "{\"pattern\": \"a\", \"options\": \"i\"}"), //
                () -> assertExactlyIllegalArgument(BsonObjectId.class, "{}"), //
                // a reader not yet positioned on a value takes the string path too
                () -> assertThrows(IllegalArgumentException.class,
                        () -> new MongoDBBase.GeneralCodec<>(BsonInt64.class).decode(new JsonReader("\"{}\""), DecoderContext.builder().build())));

        final ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
        final Object[] ownValues = { new BsonInt64(5), new BsonInt32(5), new BsonDouble(1.5), new BsonDecimal128(Decimal128.parse("1.5")), BsonBoolean.TRUE,
                new BsonDateTime(5), new BsonBinary(new byte[] { 1 }), new BsonJavaScript("f"), new BsonSymbol("s"), new BsonRegularExpression("a", "i"),
                new BsonObjectId(id), new BsonTimestamp(7, 3), new Binary(new byte[] { 1 }), new Code("f"), new Symbol("s"), new BsonString("{}"),
                Decimal128.parse("1.5"), id, new MinKey() };

        for (final Object value : ownValues) {
            assertEquals(value, decode(value.getClass(), encode(value.getClass(), value)), value.getClass().getName());
        }

        assertAll(() -> assertEquals(new BsonObjectId(id), decode(BsonObjectId.class, new BsonString(new BsonObjectId(id).toString()))),
                () -> assertEquals(new BsonMinKey(), decode(BsonMinKey.class, new BsonString("BsonMinKey"))),
                () -> assertEquals(new BsonMaxKey(), decode(BsonMaxKey.class, new BsonString("BsonMaxKey"))),
                () -> assertInstanceOf(BsonUndefined.class, decode(BsonUndefined.class, new BsonString("org.bson.BsonUndefined@0"))),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), decode(BsonDocument.class, new BsonString("{\"a\": {\"value\": 1}}"))),
                () -> assertEquals(new BsonArray(List.of(new BsonInt32(1))), decode(BsonArray.class, new BsonString("[{\"value\": 1}]"))),
                // the document form earlier versions wrote
                () -> assertEquals(new BsonInt64(5), decode(BsonInt64.class, new BsonDocument("value", new BsonInt32(5)))),
                () -> assertEquals(new Code("f"), decode(Code.class, new BsonDocument("code", new BsonString("f")))),
                // BsonString and BsonValue read any text as the BsonString it is
                () -> assertEquals(new BsonString("{\"value\": 5}"), decode(BsonValue.class, new BsonString("{\"value\": 5}"))),
                () -> assertEquals(new BsonString("q"),
                        new MongoDBBase.GeneralCodec<>(BsonString.class).decode(new JsonReader("\"q\""), DecoderContext.builder().build())),
                () -> assertEquals(Decimal128.parse("5"), decode(Decimal128.class, new BsonString("5"))),
                () -> assertEquals(new MaxKey(), decode(MaxKey.class, new BsonString("MaxKey"))));
    }

    /**
     * A value that is not stored as Binary, Code or Symbol, read as one of them, is an {@link IllegalArgumentException}: an
     * {@code _id}-only document (a projection of a missing field) read into a Binary Dataset column or single value through
     * readRow failed with the abacus ParsingException ("Can't parse: 507f..."), as did a String, an Integer or an ObjectId held
     * by a Document read as Code or Symbol (by every query path, sync, async and reactive, which share extractData/readRow),
     * while "{}" became Code{code=null} or a null Symbol, and a ByteBuffer a null Binary. A value stored as the class reads back.
     */
    @Test
    public void convertBsonValue_valueNotStoredAsBinaryCodeOrSymbol_isIllegalArgument() {
        final ObjectId id = new ObjectId("507f1f77bcf86cd799439011");
        final Document idOnly = new Document("_id", id);

        assertAll(() -> assertExactlyIllegalArgument(() -> MongoDBBase.readRow(idOnly, Binary.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.extractData(List.of(idOnly), Binary.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.extractData(List.of("_id"), List.of(idOnly), Binary.class)), () -> {
                    final FindIterable<Document> findIterable = mock(FindIterable.class);
                    MongoIterableStubs.stubRows(findIterable, List.of(idOnly));
                    assertExactlyIllegalArgument(() -> MongoDBBase.extractData(findIterable, Binary.class));
                }, () -> assertExactlyIllegalArgument(() -> MongoDBBase.readRow(new Document("_id", "abc"), Code.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.readRow(new Document("_id", 5), Symbol.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue("{}", Code.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue("{}", Symbol.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue("{}", Binary.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue(new BsonBinary(new byte[] { 1 }), Code.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue(new BsonString("s"), Symbol.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue(new BsonJavaScript("f"), CodeWithScope.class)),
                // GeneralCodec reads a non-string BSON value of another type through the same conversion
                () -> assertExactlyIllegalArgument(() -> decode(Binary.class, new BsonObjectId(id))),
                () -> assertExactlyIllegalArgument(() -> decode(Code.class, new BsonInt32(5))));

        assertAll(() -> assertBinary(new byte[] { 1, 2 }, MongoDBBase.convertBsonValue(new byte[] { 1, 2 }, Binary.class)),
                () -> assertBinary(new byte[] { 3 }, MongoDBBase.convertBsonValue(ByteBuffer.wrap(new byte[] { 3 }), Binary.class)),
                () -> assertBinary(new byte[] { 4 }, MongoDBBase.convertBsonValue(new BsonBinary(new byte[] { 4 }), Binary.class)),
                () -> assertBinary(new byte[] { 5 }, MongoDBBase.readRow(new Document("_id", id).append("b", new Binary(new byte[] { 5 })), Binary.class)),
                () -> assertEquals(new Code("f"), MongoDBBase.convertBsonValue(new BsonJavaScript("f"), Code.class)),
                () -> assertEquals(new CodeWithScope("f", new Document("a", 1)),
                        MongoDBBase.convertBsonValue(new BsonJavaScriptWithScope("f", new BsonDocument("a", new BsonInt32(1))), Code.class)),
                () -> assertEquals(new Symbol("s"), MongoDBBase.convertBsonValue(new BsonSymbol("s"), Symbol.class)),
                () -> assertEquals(new Code("x"), MongoDBBase.convertBsonValue(new Document("code", "x"), Code.class)),
                () -> assertNull(MongoDBBase.readRow(new Document("_id", null), Binary.class)));
    }

    /**
     * GeneralCodec&lt;BSONTimestamp&gt; wrote the {@code toString} text {@code "TS time:<Date.toString()> inc:3"} and could not read
     * it back (IllegalArgumentException for its own output); it now writes a BSON timestamp, as the driver's codec does, and reads
     * one back. The text earlier versions wrote is still read: exactly in the JVM's zone, and in another zone only when the
     * zone name is unambiguous. A BsonTimestamp (a Document field written by the driver's codec) converts to BSONTimestamp.
     */
    @Test
    public void generalCodec_bsonTimestampLegacyClass_roundTripsAsBsonTimestamp() {
        final BSONTimestamp timestamp = new BSONTimestamp(1700000000, 3);
        final BsonValue written = encode(BSONTimestamp.class, timestamp);

        assertEquals(new BsonTimestamp(1700000000, 3), written);
        assertEquals(timestamp, decode(BSONTimestamp.class, written));
        assertEquals(new BsonTimestamp(1700000000, 3), encode(Object.class, timestamp));

        assertAll(() -> assertEquals(timestamp, MongoDBBase.convertBsonValue(new BsonTimestamp(1700000000, 3), BSONTimestamp.class)),
                () -> assertEquals(timestamp, MongoDBBase.readRow(new Document("_id", 1).append("t", new BsonTimestamp(1700000000, 3)), BSONTimestamp.class)),
                () -> assertEquals(new BsonTimestamp(1700000000, 3), MongoDBBase.convertBsonValue(timestamp, BsonTimestamp.class)),
                () -> assertEquals(new BSONTimestamp(), decode(BSONTimestamp.class, new BsonString("TS time:null inc:0"))),
                () -> assertExactlyIllegalArgument(BSONTimestamp.class, "TS time:null inc:1"), () -> assertExactlyIllegalArgument(BSONTimestamp.class, "x"),
                () -> assertExactlyIllegalArgument(BSONTimestamp.class, "{}"),
                () -> assertExactlyIllegalArgument(() -> decode(BSONTimestamp.class, new BsonInt64(5))),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue(new BsonInt64(5), BSONTimestamp.class)));

        final TimeZone defaultZone = TimeZone.getDefault();

        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            // 01:30 local twice on 2021-11-07: PDT, then PST
            final String pdt = new BSONTimestamp(1636273800, 1).toString();
            final String pst = new BSONTimestamp(1636277400, 2).toString();
            final String text = timestamp.toString();
            final String wrongDay = text.replace(text.substring(8, 11), "Mon".equals(text.substring(8, 11)) ? "Tue" : "Mon");

            assertAll(() -> assertEquals(new BSONTimestamp(1636273800, 1), decode(BSONTimestamp.class, new BsonString(pdt))),
                    () -> assertEquals(new BSONTimestamp(1636277400, 2), decode(BSONTimestamp.class, new BsonString(pst))),
                    () -> assertEquals(timestamp, decode(BSONTimestamp.class, new BsonString(text))),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, wrongDay),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, text.replace(" inc:3", " inc:99999999999")));

            // only what Date.toString and Integer.toString write: SMART resolution read 24:00:00 as the next midnight, and
            // Integer.parseInt read a leading zero or -0
            assertAll(() -> assertExactlyIllegalArgument(BSONTimestamp.class, "TS time:Mon Nov 13 24:00:00 PST 2023 inc:3"),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, "TS time:Thu Feb 30 10:00:00 PST 2023 inc:3"),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, text.replace(" inc:3", " inc:003")),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, text.replace(" inc:3", " inc:-0")),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, "TS time:null inc:00"),
                    () -> assertExactlyIllegalArgument(BSONTimestamp.class, "TS time:null inc:-0"),
                    () -> assertEquals(new BSONTimestamp(1700000000, -3), decode(BSONTimestamp.class, new BsonString(text.replace(" inc:3", " inc:-3")))));

            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Tokyo"));
            final String jst = timestamp.toString();

            TimeZone.setDefault(TimeZone.getTimeZone("Europe/Berlin"));
            // "JST" names one offset in every zone that uses it at that instant
            assertEquals(timestamp, decode(BSONTimestamp.class, new BsonString(jst)));

            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Kolkata"));
            final String ist = timestamp.toString();
            assertEquals(timestamp, decode(BSONTimestamp.class, new BsonString(ist)));

            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            // "IST" is India, Israel and Ireland: not read outside the writing zone rather than read as another instant
            assertExactlyIllegalArgument(BSONTimestamp.class, ist);
        } finally {
            TimeZone.setDefault(defaultZone);
        }
    }

    /** A bean with BSONTimestamp properties: plain, in a list, wrapped in an Optional and in a nested bean. */
    public static class TimestampBean {
        private BSONTimestamp ts;
        private List<BSONTimestamp> list;
        private java.util.Optional<BSONTimestamp> opt;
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

        public java.util.Optional<BSONTimestamp> getOpt() {
            return opt;
        }

        public void setOpt(final java.util.Optional<BSONTimestamp> opt) {
            this.opt = opt;
        }

        public TimestampInner getInner() {
            return inner;
        }

        public void setInner(final TimestampInner inner) {
            this.inner = inner;
        }
    }

    /** The nested bean of {@link TimestampBean}. */
    public static class TimestampInner {
        private BSONTimestamp ts;

        public BSONTimestamp getTs() {
            return ts;
        }

        public void setTs(final BSONTimestamp ts) {
            this.ts = ts;
        }
    }

    /** A bean with a Decimal128 property. */
    public static class DecimalBean {
        private Decimal128 amount;

        public Decimal128 getAmount() {
            return amount;
        }

        public void setAmount(final Decimal128 amount) {
            this.amount = amount;
        }
    }

    /** A bean with an Optional&lt;Decimal128&gt; property. */
    public static class OptionalDecimalBean {
        private java.util.Optional<Decimal128> amount;

        public java.util.Optional<Decimal128> getAmount() {
            return amount;
        }

        public void setAmount(final java.util.Optional<Decimal128> amount) {
            this.amount = amount;
        }
    }

    /**
     * A BSONTimestamp property is written by the driver's codec as a BSON timestamp, which a Document holds as a BsonTimestamp:
     * Beans.mapToBean failed on it ("Conversion returned java.lang.String for org.bson.types.BSONTimestamp"), so a bean with
     * such a property (also nested, or in a full GeneralCodec round trip) could not be read back, and an
     * Optional&lt;BSONTimestamp&gt; held the raw BsonTimestamp (heap pollution).
     */
    @Test
    public void bsonTimestampBeanProperty_readsBackAsBSONTimestamp() {
        final Document document = new Document("_id", 1).append("ts", new BsonTimestamp(7, 3))
                .append("list", List.of(new BsonTimestamp(9, 2)))
                .append("opt", new BsonTimestamp(8, 1))
                .append("inner", new Document("ts", new BsonTimestamp(5, 5)));

        final TimestampBean bean = MongoDBBase.readRow(document, TimestampBean.class);

        assertAll(() -> assertEquals(new BSONTimestamp(7, 3), bean.getTs()), //
                () -> assertEquals(List.of(new BSONTimestamp(9, 2)), bean.getList()), //
                () -> assertEquals(new BSONTimestamp(8, 1), bean.getOpt().orElseThrow()), //
                () -> assertEquals(new BSONTimestamp(5, 5), bean.getInner().getTs()), //
                () -> assertEquals(new BSONTimestamp(7, 3), MongoDBBase.extractData(List.of(document), TimestampBean.class).getColumn("ts").get(0)));

        final TimestampBean written = new TimestampBean();
        written.setTs(new BSONTimestamp(11, 4));
        final TimestampInner inner = new TimestampInner();
        inner.setTs(new BSONTimestamp(12, 6));
        written.setInner(inner);

        final BsonValue encoded = encode(TimestampBean.class, written);
        assertEquals(new BsonTimestamp(11, 4), encoded.asDocument().get("ts"));

        final TimestampBean readBack = decode(TimestampBean.class, encoded);
        assertAll(() -> assertEquals(new BSONTimestamp(11, 4), readBack.getTs()), //
                () -> assertEquals(new BSONTimestamp(12, 6), readBack.getInner().getTs()));
    }

    /**
     * A value that is not a decimal number, or one a Decimal128 cannot hold, read as Decimal128 failed with a bare
     * NumberFormatException ("Character array is missing "e" notation exponential mark." for an ObjectId) instead of the
     * IllegalArgumentException naming the value and the class that the BSON value classes, Binary, Code and Symbol get, in
     * GeneralCodec decode, in convertBsonValue (readRow, Dataset rows) and for a Decimal128 bean property. A numeric BsonValue
     * now converts too (it failed on its toString text).
     */
    @Test
    public void decimal128_notADecimalNumber_isIllegalArgumentNamingTheValue() {
        final ObjectId id = new ObjectId("507f1f77bcf86cd799439011");

        assertAll(() -> assertExactlyIllegalArgument(Decimal128.class, "abc"), //
                () -> assertExactlyIllegalArgument(Decimal128.class, "{}"), //
                () -> assertExactlyIllegalArgument(Decimal128.class, "1e6145"), //
                () -> assertExactlyIllegalArgument(() -> decode(Decimal128.class, new BsonObjectId(id))),
                () -> assertExactlyIllegalArgument(() -> decode(Decimal128.class, BsonBoolean.TRUE)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue(true, Decimal128.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue("1e6145", Decimal128.class)),
                () -> assertExactlyIllegalArgument(() -> MongoDBBase.convertBsonValue(new java.math.BigDecimal("1E+7000"), Decimal128.class)),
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
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> decode(Decimal128.class, new BsonString("abc")));
                    assertEquals(IllegalArgumentException.class, e.getClass());
                    assertEquals("Cannot decode a BSON STRING value as org.bson.types.Decimal128: java.lang.String value abc is not a decimal number a "
                            + "Decimal128 can hold (" + e.getCause().getMessage() + ")", e.getMessage());
                }, () -> assertEquals(Decimal128.parse("2"), MongoDBBase.convertBsonValue(new BsonDecimal128(Decimal128.parse("2")), Decimal128.class)),
                () -> assertEquals(Decimal128.parse("7"), MongoDBBase.convertBsonValue(new BsonInt64(7), Decimal128.class)),
                () -> assertEquals(Decimal128.parse("1.5"), MongoDBBase.convertBsonValue(new BsonString("1.5"), Decimal128.class)));
    }

    /** Numbers and numeric text keep converting to Decimal128 (a neighbour of the test above). */
    @Test
    public void decimal128_numbersAndNumericText_stillConvert() {
        final ObjectId id = new ObjectId("507f1f77bcf86cd799439011");

        assertAll(() -> assertEquals(Decimal128.parse("1.5"), decode(Decimal128.class, new BsonString("1.5"))),
                () -> assertEquals(Decimal128.NaN, decode(Decimal128.class, new BsonString("NaN"))),
                () -> assertEquals(Decimal128.parse("5"), decode(Decimal128.class, new BsonInt32(5))),
                () -> assertEquals(Decimal128.parse("1.5"), decode(Decimal128.class, new BsonDouble(1.5))),
                () -> assertEquals(Decimal128.parse("1.5"), MongoDBBase.convertBsonValue(1.5, Decimal128.class)),
                () -> assertEquals(Decimal128.parse("1.5"), MongoDBBase.convertBsonValue("1.5", Decimal128.class)),
                () -> assertEquals(Decimal128.parse("1.5"),
                        MongoDBBase.readRow(new Document("_id", id).append("d", Decimal128.parse("1.5")), Decimal128.class)),
                () -> assertEquals(Decimal128.parse("5"), MongoDBBase.readRow(new Document("amount", 5), DecimalBean.class).getAmount()),
                () -> assertEquals(Decimal128.parse("2.5"),
                        MongoDBBase.readRow(new Document("amount", Decimal128.parse("2.5")), DecimalBean.class).getAmount()),
                () -> assertNull(MongoDBBase.readRow(new Document("amount", null), DecimalBean.class).getAmount()),
                () -> assertEquals(java.util.Optional.of(Decimal128.parse("1.5")),
                        MongoDBBase.readRow(new Document("amount", "1.5"), OptionalDecimalBean.class).getAmount()),
                () -> assertEquals(java.util.Optional.of(Decimal128.parse("5")),
                        MongoDBBase.readRow(new Document("amount", 5), OptionalDecimalBean.class).getAmount()),
                () -> assertEquals(java.util.Optional.of(Decimal128.parse("2.5")),
                        MongoDBBase.readRow(new Document("amount", Decimal128.parse("2.5")), OptionalDecimalBean.class).getAmount()));
    }

    private static void assertBinary(final byte[] expected, final Binary actual) {
        assertEquals(0, actual.getType());
        assertArrayEquals(expected, actual.getData());
    }

    private static void assertExactlyIllegalArgument(final org.junit.jupiter.api.function.Executable executable) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, executable);

        assertEquals(IllegalArgumentException.class, e.getClass(), String.valueOf(e));
    }
}
