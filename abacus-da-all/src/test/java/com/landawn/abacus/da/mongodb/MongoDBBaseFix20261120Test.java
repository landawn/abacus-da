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

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.MonthDay;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.Year;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;
import java.util.TreeSet;

import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonJavaScript;
import org.bson.BsonJavaScriptWithScope;
import org.bson.BsonString;
import org.bson.BsonSymbol;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.types.BSONTimestamp;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Entity;
import com.mongodb.BasicDBObject;

/**
 * Regression tests for a set of 2026-11-20 fixes of {@link MongoDBBase}: the acronym id property ({@code getID}) and its
 * legacy documents, extractData with non-Document map rows, legacy BSONTimestamp text with literal GMT/UTC names, user
 * subclasses of Binary/Code/Symbol, bad java.time text, the written text of OffsetTime/Year/Locale/..., Optional-like
 * properties of types needing Mongo conversion, and container classes binding their type arguments.
 */
@SuppressWarnings("serial")
public class MongoDBBaseFix20261120Test {

    private static final ObjectId OID = new ObjectId("65530f000000000000000001");

    // ---------------------------------------------------------------- fixtures

    public static class AcronymIdBean {
        private String ID;
        private String name;

        public String getID() {
            return ID;
        }

        public void setID(final String v) {
            ID = v;
        }

        public String getName() {
            return name;
        }

        public void setName(final String v) {
            name = v;
        }
    }

    public static class AcronymObjectIdBean {
        private ObjectId ID;

        public ObjectId getID() {
            return ID;
        }

        public void setID(final ObjectId v) {
            ID = v;
        }
    }

    public static class UrlIdBean {
        private String URLId;

        public String getURLId() {
            return URLId;
        }

        public void setURLId(final String v) {
            URLId = v;
        }
    }

    public static class PlainIdBean {
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String v) {
            id = v;
        }
    }

    public static class Outer {
        private AcronymIdBean inner;

        public AcronymIdBean getInner() {
            return inner;
        }

        public void setInner(final AcronymIdBean v) {
            inner = v;
        }
    }

    public static class NameBean {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String v) {
            name = v;
        }
    }

    public static class ValidatedBinary extends Binary {
        private static final long serialVersionUID = 1L;

        public ValidatedBinary(final byte[] data) throws java.io.IOException {
            super(data);
            if (data.length == 0) {
                throw new IllegalArgumentException("empty binary");
            }
            if (data[0] != 1) {
                throw new java.io.IOException("unknown format");
            }
        }
    }

    public static class MyBinary extends Binary {
        public MyBinary(final byte[] data) {
            super(data);
        }
    }

    public static class TypedBinary extends Binary {
        public TypedBinary(final byte type, final byte[] data) {
            super(type, data);
        }
    }

    public static class NoStateCtorBinary extends Binary {
        public NoStateCtorBinary() {
            super(new byte[0]);
        }
    }

    public static class MyCode extends Code {
        public MyCode(final String code) {
            super(code);
        }
    }

    public static class MySymbol extends Symbol {
        public MySymbol(final String symbol) {
            super(symbol);
        }
    }

    public static class MyCodeWithScope extends CodeWithScope {
        public MyCodeWithScope(final String code, final Document scope) {
            super(code, scope);
        }
    }

    public static class SubclassHolder {
        private MyBinary binary;
        private List<MyBinary> binaries;
        private MyCode code;

        public MyBinary getBinary() {
            return binary;
        }

        public void setBinary(final MyBinary v) {
            binary = v;
        }

        public List<MyBinary> getBinaries() {
            return binaries;
        }

        public void setBinaries(final List<MyBinary> v) {
            binaries = v;
        }

        public MyCode getCode() {
            return code;
        }

        public void setCode(final MyCode v) {
            code = v;
        }
    }

    public static class TextBean {
        private OffsetTime offsetTime;
        private Period period;
        private Year year;
        private YearMonth yearMonth;
        private MonthDay monthDay;
        private ZoneId zoneId;
        private ZoneOffset zoneOffset;
        private Locale locale;
        private Charset charset;
        private BitSet bitSet;
        private List<Year> years;
        private List<ZoneId> zones;

        public OffsetTime getOffsetTime() {
            return offsetTime;
        }

        public void setOffsetTime(final OffsetTime v) {
            offsetTime = v;
        }

        public Period getPeriod() {
            return period;
        }

        public void setPeriod(final Period v) {
            period = v;
        }

        public Year getYear() {
            return year;
        }

        public void setYear(final Year v) {
            year = v;
        }

        public YearMonth getYearMonth() {
            return yearMonth;
        }

        public void setYearMonth(final YearMonth v) {
            yearMonth = v;
        }

        public MonthDay getMonthDay() {
            return monthDay;
        }

        public void setMonthDay(final MonthDay v) {
            monthDay = v;
        }

        public ZoneId getZoneId() {
            return zoneId;
        }

        public void setZoneId(final ZoneId v) {
            zoneId = v;
        }

        public ZoneOffset getZoneOffset() {
            return zoneOffset;
        }

        public void setZoneOffset(final ZoneOffset v) {
            zoneOffset = v;
        }

        public Locale getLocale() {
            return locale;
        }

        public void setLocale(final Locale v) {
            locale = v;
        }

        public Charset getCharset() {
            return charset;
        }

        public void setCharset(final Charset v) {
            charset = v;
        }

        public BitSet getBitSet() {
            return bitSet;
        }

        public void setBitSet(final BitSet v) {
            bitSet = v;
        }

        public List<Year> getYears() {
            return years;
        }

        public void setYears(final List<Year> v) {
            years = v;
        }

        public List<ZoneId> getZones() {
            return zones;
        }

        public void setZones(final List<ZoneId> v) {
            zones = v;
        }
    }

    public static class OptionalBean {
        private Optional<BsonValue> bsonValue;
        private Optional<BsonInt64> bsonInt64;
        private Optional<Number> number;
        private Optional<byte[]> bytes;
        private Optional<ByteBuffer> buffer;
        private Optional<Year> year;
        private Optional<Object> object;

        public Optional<BsonValue> getBsonValue() {
            return bsonValue;
        }

        public void setBsonValue(final Optional<BsonValue> v) {
            bsonValue = v;
        }

        public Optional<BsonInt64> getBsonInt64() {
            return bsonInt64;
        }

        public void setBsonInt64(final Optional<BsonInt64> v) {
            bsonInt64 = v;
        }

        public Optional<Number> getNumber() {
            return number;
        }

        public void setNumber(final Optional<Number> v) {
            number = v;
        }

        public Optional<byte[]> getBytes() {
            return bytes;
        }

        public void setBytes(final Optional<byte[]> v) {
            bytes = v;
        }

        public Optional<ByteBuffer> getBuffer() {
            return buffer;
        }

        public void setBuffer(final Optional<ByteBuffer> v) {
            buffer = v;
        }

        public Optional<Year> getYear() {
            return year;
        }

        public void setYear(final Optional<Year> v) {
            year = v;
        }

        public Optional<Object> getObject() {
            return object;
        }

        public void setObject(final Optional<Object> v) {
            object = v;
        }
    }

    public static class LongList extends ArrayList<Long> {
    }

    public static class LongSet extends TreeSet<Long> {
    }

    @Entity
    public static class LongMap extends LinkedHashMap<String, Long> {
    }

    public static class GenericList<T> extends ArrayList<T> {
    }

    public static class ContainerBean {
        private LongList longList;
        private LongSet longSet;
        private LongMap longMap;
        @SuppressWarnings("rawtypes")
        private GenericList generic;
        private List<LongList> nested;

        public LongList getLongList() {
            return longList;
        }

        public void setLongList(final LongList v) {
            longList = v;
        }

        public LongSet getLongSet() {
            return longSet;
        }

        public void setLongSet(final LongSet v) {
            longSet = v;
        }

        public LongMap getLongMap() {
            return longMap;
        }

        public void setLongMap(final LongMap v) {
            longMap = v;
        }

        @SuppressWarnings("rawtypes")
        public GenericList getGeneric() {
            return generic;
        }

        @SuppressWarnings("rawtypes")
        public void setGeneric(final GenericList v) {
            generic = v;
        }

        public List<LongList> getNested() {
            return nested;
        }

        public void setNested(final List<LongList> v) {
            nested = v;
        }
    }

    // ---------------------------------------------------------------- helpers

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

    @Test
    public void binarySubclassConstructorFailuresKeepTheirOriginalDetail() {
        final var empty = assertThrows(IllegalArgumentException.class, () -> decode(ValidatedBinary.class, new BsonBinary(new byte[0])));
        assertEquals("empty binary", empty.getMessage());

        final var unsupported = assertThrows(IllegalArgumentException.class, () -> decode(ValidatedBinary.class, new BsonBinary(new byte[] { 2 })));
        assertEquals("unknown format", assertInstanceOf(java.io.IOException.class, unsupported.getCause()).getMessage());
        assertArrayEquals(new byte[] { 1 }, decode(ValidatedBinary.class, new BsonBinary(new byte[] { 1 })).getData());
    }

    private static <T> T decode(final Class<T> cls, final BsonValue value) {
        final BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument("v", value));
        reader.readStartDocument();
        reader.readName();

        return new MongoDBBase.GeneralCodec<>(cls).decode(reader, DecoderContext.builder().build());
    }

    /** Encodes {@code doc} through the registry of {@link MongoDBBase} and decodes it back, as a stored document is read. */
    private static Document storeAndLoad(final Document doc) {
        final BsonDocument bson = new BsonDocument();
        MongoDBBase.codecRegistry.get(Document.class).encode(new BsonDocumentWriter(bson), doc, EncoderContext.builder().build());

        return MongoDBBase.codecRegistry.get(Document.class).decode(new BsonDocumentReader(bson), DecoderContext.builder().build());
    }

    private static BSONTimestamp decodeTimestampTextIn(final String readerZone, final String text) {
        final TimeZone original = TimeZone.getDefault();

        try {
            TimeZone.setDefault(TimeZone.getTimeZone(readerZone));
            return decode(BSONTimestamp.class, new BsonString(text));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    // ---------------------------------------------------------------- acronym id

    /** Guard (this change keeps the earlier write form): an acronym ID property is written as _id and read back from it. */
    @Test
    public void acronymId_isWrittenAsUnderscoreId_andReadBack() {
        final AcronymIdBean bean = new AcronymIdBean();
        bean.setID("abc");
        bean.setName("n");

        final Document doc = MongoDBBase.toDocument(bean);
        final AcronymIdBean back = MongoDBBase.toEntity(doc, AcronymIdBean.class);

        assertAll(() -> assertEquals("abc", doc.get("_id")), () -> assertFalse(doc.containsKey("ID")), () -> assertFalse(doc.containsKey("id")),
                () -> assertEquals("abc", back.getID()), () -> assertEquals("n", back.getName()));
    }

    /** A document earlier versions wrote for an acronym id ({ID: <user id>, _id: <generated ObjectId>}) keeps the stored id. */
    @Test
    public void acronymId_legacyDocument_keepsStoredId() {
        final Document legacy = new Document("ID", "abc").append("_id", OID).append("name", "n");
        final Document reordered = new Document("_id", OID).append("ID", "abc");
        final BsonDocument legacyBson = new BsonDocument("ID", new BsonString("abc")).append("_id", new org.bson.BsonObjectId(OID));

        assertAll(() -> assertEquals("abc", MongoDBBase.toEntity(legacy, AcronymIdBean.class).getID()),
                () -> assertEquals("n", MongoDBBase.toEntity(legacy, AcronymIdBean.class).getName()),
                () -> assertEquals("abc", MongoDBBase.toEntity(reordered, AcronymIdBean.class).getID()),
                () -> assertEquals("abc", MongoDBBase.readRow(legacy, AcronymIdBean.class)
                        .getID()),
                () -> assertEquals("abc", ((AcronymIdBean) new MongoDBBase.GeneralCodec<>(AcronymIdBean.class).decode(new BsonDocumentReader(legacyBson),
                        DecoderContext.builder().build())).getID()),
                () -> assertSame(legacy.get("_id"), OID, "the source document is not modified"));
    }

    /** An ObjectId-typed acronym id and a registered acronym id ({@code URLId}) recover the stored id too. */
    @SuppressWarnings("deprecation")
    @Test
    public void acronymId_legacyDocument_objectIdAndRegisteredProperty() {
        final ObjectId stored = new ObjectId("507f1f77bcf86cd799439011");
        MongoDBBase.registerIdProperty(UrlIdBean.class, "URLId");
        final UrlIdBean url = new UrlIdBean();
        url.setURLId("u1");

        assertAll(() -> assertEquals(stored, MongoDBBase.toEntity(new Document("ID", stored).append("_id", OID), AcronymObjectIdBean.class).getID()),
                () -> assertEquals(new Document("_id", "u1"), MongoDBBase.toDocument(url)),
                () -> assertEquals("u1", MongoDBBase.toEntity(new Document("URLId", "u1").append("_id", OID), UrlIdBean.class).getURLId()));
    }

    /** Guard: without a stored value, and for a regular id property, the outer _id keeps its precedence; embedded documents are unaffected. */
    @Test
    public void acronymId_withoutStoredValue_andPlainId_keepUnderscoreIdPrecedence() {
        assertAll(() -> assertEquals(OID.toHexString(), MongoDBBase.toEntity(new Document("ID", null).append("_id", OID), AcronymIdBean.class).getID()),
                () -> assertEquals(OID.toHexString(), MongoDBBase.toEntity(new Document("_id", OID), AcronymIdBean.class).getID()),
                () -> assertEquals(OID.toHexString(), MongoDBBase.toEntity(new Document("_id", OID).append("id", "stored"), PlainIdBean.class).getId()),
                () -> assertEquals("abc",
                        MongoDBBase.toEntity(new Document("inner", new Document("ID", "abc").append("_id", OID)), Outer.class).getInner().getID()));
    }

    /**
     * Only a generated (ObjectId) _id next to the exact "ID" key is a legacy document (the last assertion fails on earlier versions, which
     * had no recovery); a String _id, or an "id" alias next to an ObjectId _id, keeps the _id as the identity, as in earlier versions
     * (those assertions guard against an intermediate fix that broke them).
     */
    @Test
    public void acronymId_legacyRecovery_onlyForObjectIdAndExactKey() {
        assertAll(() -> assertEquals("zzz", MongoDBBase.toEntity(new Document("_id", "zzz").append("ID", "abc"), AcronymIdBean.class).getID()),
                () -> assertEquals(OID.toHexString(), MongoDBBase.toEntity(new Document("_id", OID).append("id", "low"), AcronymIdBean.class).getID()),
                () -> assertEquals(OID.toHexString(), MongoDBBase.toEntity(new Document("_id", OID).append("iD", "low"), AcronymIdBean.class).getID()),
                () -> assertEquals("abc", MongoDBBase.toEntity(new Document("_id", OID).append("ID", "abc"), AcronymIdBean.class).getID()));
    }

    // ---------------------------------------------------------------- extractData

    /**
     * A BasicDBObject first row read into a value type Beans.isBeanClass accepts but that is no bean (GregorianCalendar,
     * ByteBuffer) is read like a Document row (earlier versions returned the map columns): as the single value of its sole
     * field, in the column that field names, and rejected alike when it has more than one field; a scalar target such as
     * String keeps the earlier map columns (guard).
     */
    @Test
    public void extractData_nonDocumentMapRows_areReadLikeDocumentRows() {
        final List<Object> basic = new ArrayList<>(List.of(new BasicDBObject("d", new java.util.Date(0))));
        final List<Object> documents = new ArrayList<>(List.of(new Document("d", new java.util.Date(0))));
        final List<Object> basicWithId = new ArrayList<>(List.of(new BasicDBObject("_id", 1).append("d", new java.util.Date(0))));
        final List<Object> documentsWithId = new ArrayList<>(List.of(new Document("_id", 1).append("d", new java.util.Date(0))));

        final com.landawn.abacus.util.Dataset basicCalendars = MongoDBBase.extractData(basic, GregorianCalendar.class);
        final com.landawn.abacus.util.Dataset documentCalendars = MongoDBBase.extractData(documents, GregorianCalendar.class);
        final IllegalArgumentException basicError = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(basicWithId, GregorianCalendar.class));
        final IllegalArgumentException documentError = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(documentsWithId, GregorianCalendar.class));
        final com.landawn.abacus.util.Dataset buffers = MongoDBBase
                .extractData(new ArrayList<>(List.of(new BasicDBObject("b", ByteBuffer.wrap(new byte[] { 7 })))), ByteBuffer.class);

        final com.landawn.abacus.util.Dataset strings = MongoDBBase.extractData(new ArrayList<>(List.of(new BasicDBObject("s", 5))), String.class);

        assertAll(() -> assertEquals(List.of("d"), basicCalendars.columnNames()), () -> assertEquals(List.of("d"), documentCalendars.columnNames()),
                () -> assertInstanceOf(GregorianCalendar.class, basicCalendars.toList(Object[].class).get(0)[0]),
                () -> assertEquals(0L, ((GregorianCalendar) basicCalendars.toList(Object[].class).get(0)[0]).getTimeInMillis()),
                () -> assertEquals(0L, ((GregorianCalendar) documentCalendars.toList(Object[].class).get(0)[0]).getTimeInMillis()),
                () -> assertEquals(documentError.getMessage(), basicError.getMessage()),
                () -> assertTrue(documentError.getMessage().contains("a scalar row needs exactly one column"), documentError.getMessage()),
                () -> assertEquals(List.of("b"), buffers.columnNames()),
                () -> assertEquals(ByteBuffer.wrap(new byte[] { 7 }), buffers.toList(Object[].class).get(0)[0]),
                () -> assertEquals(List.of("s"), strings.columnNames()), () -> assertEquals(5, strings.toList(Object[].class).get(0)[0]));
    }

    /** Guard: BasicDBObject rows still fill a Map, bean or Binary Dataset, and with a bean first row are converted to the bean. */
    @Test
    public void extractData_nonDocumentMapRows_mapBeanAndBinaryTargetsStillWork() {
        final NameBean bean = new NameBean();
        bean.setName("b");

        assertAll(
                () -> assertEquals(1, MongoDBBase.extractData(new ArrayList<>(List.of(new BasicDBObject("a", 1))), Map.class).toList(Object[].class).get(0)[0]),
                () -> assertEquals("x",
                        MongoDBBase.extractData(new ArrayList<>(List.of(new BasicDBObject("name", "x"))), NameBean.class)
                                .toList(NameBean.class)
                                .get(0)
                                .getName()),
                () -> assertEquals("x",
                        MongoDBBase.extractData(new ArrayList<>(List.of(bean, new BasicDBObject("name", "x"))), NameBean.class)
                                .toList(NameBean.class)
                                .get(1)
                                .getName()),
                () -> assertInstanceOf(Binary.class,
                        MongoDBBase.extractData(new ArrayList<>(List.of(new BasicDBObject("s", new byte[] { 1 }))), Binary.class)
                                .toList(Object[].class)
                                .get(0)[0]));
    }

    /** Document rows read into an array or collection row type hold the selected fields in the order of selectPropNames. */
    @Test
    public void extractData_documentRows_positionalTargets_followSelectPropNames() {
        final List<Object> rows = new ArrayList<>(List.of(new Document("a", "A").append("b", "B")));

        for (final Class<?> rowType : new Class<?>[] { Object[].class, List.class }) {
            assertAll(
                    () -> assertArrayEquals(new Object[] { "B", "A" }, MongoDBBase.extractData(List.of("b", "a"), rows, rowType).toList(Object[].class).get(0)),
                    () -> assertArrayEquals(new Object[] { "B" }, MongoDBBase.extractData(List.of("b"), rows, rowType).toList(Object[].class).get(0)),
                    () -> assertArrayEquals(new Object[] { "A", null },
                            MongoDBBase.extractData(List.of("a", "c"), rows, rowType).toList(Object[].class).get(0)));
        }

        // without selectPropNames such a row type is still rejected, as before
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(rows, Object[].class));
    }

    /**
     * Guard (earlier behaviour, broken by intermediate fixes): Map rows that are not Documents, read into an array, collection,
     * Object or scalar row type, are read by key as named columns, with or without selectPropNames (a row missing a selected
     * key gives null in that column, never another field's value).
     */
    @Test
    public void extractData_nonDocumentMapRows_positionalAndObjectTargets_readColumnsByName() {
        final java.util.TreeMap<String, Object> tree = new java.util.TreeMap<>(Map.of("a", "A", "b", "B"));
        final List<Object> treeRows = new ArrayList<>(List.of(tree));
        final List<Object> basicRows = new ArrayList<>(List.of(new BasicDBObject("a", "A").append("b", "B")));

        for (final Class<?> rowType : new Class<?>[] { Object[].class, List.class, java.util.Collection.class, Object.class, Integer.class, String.class,
                java.io.Serializable.class, java.util.HashSet.class }) {
            for (final List<Object> rows : List.of(treeRows, basicRows)) {
                final com.landawn.abacus.util.Dataset all = MongoDBBase.extractData(rows, rowType);

                assertAll(
                        () -> assertArrayEquals(new Object[] { "B", "A" },
                                MongoDBBase.extractData(List.of("b", "a"), rows, rowType).toList(Object[].class).get(0)),
                        () -> assertArrayEquals(new Object[] { "B" }, MongoDBBase.extractData(List.of("b"), rows, rowType).toList(Object[].class).get(0)),
                        () -> assertEquals(List.of("a", "b"), all.columnNames()),
                        () -> assertArrayEquals(new Object[] { "A", "B" }, all.toList(Object[].class).get(0)));
            }
        }

        final List<Object> zip = new ArrayList<>(List.of(new BasicDBObject("zip", 9)));

        assertArrayEquals(new Object[] { null }, MongoDBBase.extractData(List.of("age"), zip, Integer.class).toList(Object[].class).get(0));
    }

    /**
     * Document rows read into a scalar row type with selectPropNames read the selected field (fails on earlier versions: a {zip: 9} row was
     * read as 9 under the selected "age" column, and a document with more fields than the one selected was rejected).
     */
    @Test
    public void extractData_documentRows_scalarTargets_readTheSelectedField() {
        final List<Object> rows = new ArrayList<>(List.of(new Document("a", 1).append("b", "x")));
        final List<Object> zip = new ArrayList<>(List.of(new Document("zip", 9)));

        assertAll(() -> assertEquals("x", MongoDBBase.extractData(List.of("b"), rows, String.class).toList(Object[].class).get(0)[0]),
                () -> assertEquals(1, MongoDBBase.extractData(List.of("a"), rows, Integer.class).toList(Object[].class).get(0)[0]),
                () -> assertEquals("x", MongoDBBase.extractData(List.of("b"), rows, Object.class).toList(Object[].class).get(0)[0]),
                () -> assertNull(MongoDBBase.extractData(List.of("age"), zip, Integer.class).toList(Object[].class).get(0)[0]),
                () -> assertEquals(9, MongoDBBase.extractData(List.of("zip"), zip, Integer.class).toList(Object[].class).get(0)[0]),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(rows, String.class)));
    }

    /**
     * Any Set row type with several selected columns is rejected (fails on earlier versions, where HashSet/TreeSet rows swapped or collapsed
     * the values; now a LinkedHashSet too, which collapses equal values, see
     * MongoDBBaseFix20261120R10Test#extractData_linkedHashSetRowType_rejectedForSeveralColumns); a single selected column still works.
     */
    @Test
    public void extractData_documentRows_unorderedSetTargets_rejectedForSeveralColumns() {
        final List<Object> rows = new ArrayList<>(List.of(new Document("a", "A").append("b", "B")));

        final IllegalArgumentException hashSet = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(List.of("b", "a"), rows, java.util.HashSet.class));

        assertAll(() -> assertTrue(hashSet.getMessage().contains("java.util.HashSet")), () -> assertTrue(hashSet.getMessage().contains("List or Object[]")),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("b", "a"), rows, TreeSet.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("b", "a"), rows, java.util.Set.class)),
                () -> assertArrayEquals(new Object[] { "B" },
                        MongoDBBase.extractData(List.of("b"), rows, java.util.HashSet.class).toList(Object[].class).get(0)));
    }

    /** Guard (earlier behaviour, broken by an intermediate fix): a duplicated selected name is reported by the Dataset. */
    @Test
    public void extractData_duplicatedSelectPropNames_reportedAsDuplicates() {
        final List<Object> rows = new ArrayList<>(List.of(new Document("a", 1).append("b", 2)));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("a", "a"), rows, Object[].class));

        assertTrue(e.getMessage().contains("Duplicated column names"), e.getMessage());
    }

    // ---------------------------------------------------------------- legacy BSONTimestamp text

    /** A literal GMT, UTC or GMT+hh:mm name is read at that offset, though outlier zones render other instants with the name. */
    @Test
    public void legacyBsonTimestampText_literalGmtUtcNames_areReadAtTheirOffset() {
        final int july = 1719792000; // 2024-07-01T00:00:00Z

        for (final String readerZone : new String[] { "America/Los_Angeles", "Asia/Shanghai" }) {
            final BSONTimestamp gmt = decodeTimestampTextIn(readerZone, "TS time:Mon Jul 01 00:00:00 GMT 2024 inc:7");
            final BSONTimestamp offset = decodeTimestampTextIn(readerZone, "TS time:Sun Jun 30 21:00:00 GMT-03:00 2024 inc:7");
            final BSONTimestamp utc = decodeTimestampTextIn(readerZone, "TS time:Mon Jul 01 00:00:00 UTC 2024 inc:7");
            final BSONTimestamp epoch = decodeTimestampTextIn(readerZone, "TS time:Thu Jan 01 05:45:05 GMT+05:45 1970 inc:6");

            assertAll(() -> assertEquals(july, gmt.getTime()), () -> assertEquals(7, gmt.getInc()), () -> assertEquals(july, offset.getTime()),
                    () -> assertEquals(july, utc.getTime()), () -> assertEquals(5, epoch.getTime()));
        }
    }

    /** Guard: an ambiguous name (IST: India and Israel) is still not read, and a zone name is still resolved through the indexed zones. */
    @Test
    public void legacyBsonTimestampText_ambiguousNameRejected_regionNameStillRead() {
        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decodeTimestampTextIn("America/Los_Angeles", "TS time:Mon Jul 01 05:30:00 IST 2024 inc:7")),
                () -> assertEquals(1704067200, decodeTimestampTextIn("America/Los_Angeles", "TS time:Mon Jan 01 09:00:00 JST 2024 inc:7").getTime()));
    }

    // ---------------------------------------------------------------- Binary/Code/Symbol subclasses

    /** A user subclass of Binary, Code, Symbol or CodeWithScope is written as its BSON type and read back as an instance of itself. */
    @Test
    public void bsonValueSubclass_isWrittenWithItsSuperclassCodec_andReadBackAsItself() {
        final BsonValue binary = encode(MyBinary.class, new MyBinary(new byte[] { 3 }));
        final BsonValue typed = encode(TypedBinary.class, new TypedBinary((byte) 4, new byte[] { 1 }));
        final BsonValue code = encode(MyCode.class, new MyCode("x"));
        final BsonValue symbol = encode(MySymbol.class, new MySymbol("s"));
        final BsonValue scoped = encode(MyCodeWithScope.class, new MyCodeWithScope("c", new Document("a", 1)));

        final MyBinary binaryBack = decode(MyBinary.class, binary);
        final TypedBinary typedBack = decode(TypedBinary.class, typed);
        final MyCodeWithScope scopedBack = decode(MyCodeWithScope.class, scoped);

        assertAll(() -> assertEquals(new BsonBinary(new byte[] { 3 }), binary), () -> assertEquals(new BsonBinary((byte) 4, new byte[] { 1 }), typed),
                () -> assertEquals(new BsonJavaScript("x"), code), () -> assertEquals(new BsonSymbol("s"), symbol),
                () -> assertInstanceOf(BsonJavaScriptWithScope.class, scoped), () -> assertArrayEquals(new byte[] { 3 }, binaryBack.getData()),
                () -> assertEquals(4, typedBack.getType()), () -> assertArrayEquals(new byte[] { 1 }, typedBack.getData()),
                () -> assertEquals(MyCode.class, decode(MyCode.class, code).getClass()), () -> assertEquals("x", decode(MyCode.class, code).getCode()),
                () -> assertEquals(MySymbol.class, decode(MySymbol.class, symbol).getClass()), () -> assertEquals("c", scopedBack.getCode()),
                () -> assertEquals(new Document("a", 1), scopedBack.getScope()));
    }

    /**
     * Guard (earlier versions rejected these as well, as unreadable text): a subclass without a constructor taking the stored
     * state (or one that cannot hold it) is rejected, never fabricated.
     */
    @Test
    public void bsonValueSubclass_withoutMatchingConstructor_isRejected() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> decode(MyBinary.class, new BsonBinary((byte) 4, new byte[16]))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decode(NoStateCtorBinary.class, encode(NoStateCtorBinary.class, new NoStateCtorBinary()))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(MyCode.class, new BsonJavaScriptWithScope("c", new BsonDocument()))));
    }

    /** The document form earlier versions wrote for a Binary subclass ({type, data}) is read back as the subclass. */
    @Test
    public void bsonValueSubclass_legacyDocumentForm_isReadBack() {
        final TypedBinary typed = decode(TypedBinary.class, BsonDocument.parse("{type: 4, data: {$binary: {base64: 'AQ==', subType: '00'}}}"));
        final MyBinary plain = decode(MyBinary.class, BsonDocument.parse("{type: 0, data: {$binary: {base64: 'AQ==', subType: '00'}}}"));

        assertAll(() -> assertEquals(4, typed.getType()), () -> assertArrayEquals(new byte[] { 1 }, typed.getData()),
                () -> assertArrayEquals(new byte[] { 1 }, plain.getData()),
                () -> assertEquals(MyCode.class, decode(MyCode.class, BsonDocument.parse("{code: 'x'}")).getClass()));
    }

    /** A Document field and bean properties holding such subclasses are stored as BSON binary/code and read back as the subclasses. */
    @Test
    public void bsonValueSubclass_inDocumentsAndBeans_roundTrips() {
        final SubclassHolder holder = new SubclassHolder();
        holder.setBinary(new MyBinary(new byte[] { 1 }));
        holder.setBinaries(List.of(new MyBinary(new byte[] { 2 })));
        holder.setCode(new MyCode("c"));

        final BsonDocument bson = new BsonDocument();
        MongoDBBase.codecRegistry.get(SubclassHolder.class).encode(new BsonDocumentWriter(bson), holder, EncoderContext.builder().build());
        final SubclassHolder back = MongoDBBase.codecRegistry.get(SubclassHolder.class).decode(new BsonDocumentReader(bson), DecoderContext.builder().build());
        final Document field = storeAndLoad(new Document("v", new MyBinary(new byte[] { 7 })));

        assertAll(() -> assertEquals(new BsonBinary(new byte[] { 1 }), bson.get("binary")), () -> assertEquals(new BsonJavaScript("c"), bson.get("code")),
                () -> assertArrayEquals(new byte[] { 1 }, back.getBinary().getData()), () -> assertInstanceOf(MyBinary.class, back.getBinaries().get(0)),
                () -> assertArrayEquals(new byte[] { 2 }, back.getBinaries().get(0).getData()), () -> assertEquals(MyCode.class, back.getCode().getClass()),
                () -> assertArrayEquals(new byte[] { 7 }, ((Binary) field.get("v")).getData()),
                () -> assertInstanceOf(MyBinary.class, MongoDBBase.convertBsonValue(new Binary(new byte[] { 1 }), MyBinary.class)));
    }

    /** Guard: the codec of Binary still writes a value of an anonymous subclass (no codec of its own) as binary and reads a Binary. */
    @Test
    public void bsonValueSubclass_valueOfAnonymousSubclassThroughBinaryCodec_unchanged() {
        final BsonValue stored = encode(Binary.class, new Binary(new byte[] { 5 }) {
        });

        assertAll(() -> assertEquals(new BsonBinary(new byte[] { 5 }), stored), () -> assertEquals(Binary.class, decode(Binary.class, stored).getClass()));
    }

    // ---------------------------------------------------------------- bad java.time text

    /** Malformed text of a java.time class is rejected with exactly IllegalArgumentException (the parse failure as its cause). */
    @Test
    public void decode_malformedJavaTimeText_isIllegalArgumentException() {
        for (final Class<?> cls : new Class<?>[] { ZonedDateTime.class, OffsetDateTime.class, LocalDate.class }) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> decode(cls, new BsonString("x")));

            assertAll(() -> assertEquals(IllegalArgumentException.class, e.getClass()), () -> assertInstanceOf(DateTimeException.class, e.getCause()));
        }

        // a NumberFormatException is an IllegalArgumentException already, and valid text still parses
        assertAll(() -> assertThrows(NumberFormatException.class, () -> decode(java.math.BigDecimal.class, new BsonString("x"))),
                () -> assertEquals(ZonedDateTime.parse("2020-01-01T00:00Z"), decode(ZonedDateTime.class, new BsonString("2020-01-01T00:00Z"))));
    }

    // ---------------------------------------------------------------- written text of OffsetTime, Year, ...

    /** The text GeneralCodec writes for OffsetTime, Period, Year, ..., BitSet properties and List<Year>/List<ZoneId> elements reads back. */
    @Test
    public void writtenTextClasses_roundTripThroughDocumentAndEntityCodec() {
        final TextBean bean = new TextBean();
        bean.setOffsetTime(OffsetTime.of(9, 0, 0, 0, ZoneOffset.ofHours(9)));
        bean.setPeriod(Period.ofDays(3));
        bean.setYear(Year.of(2020));
        bean.setYearMonth(YearMonth.of(2020, 1));
        bean.setMonthDay(MonthDay.of(12, 3));
        bean.setZoneId(ZoneId.of("Asia/Tokyo"));
        bean.setZoneOffset(ZoneOffset.ofHours(2));
        bean.setLocale(Locale.US);
        bean.setCharset(StandardCharsets.UTF_8);
        final BitSet bits = new BitSet();
        bits.set(2);
        bean.setBitSet(bits);
        bean.setYears(List.of(Year.of(1999)));
        bean.setZones(List.of(ZoneId.of("Europe/Paris"), ZoneOffset.UTC));

        final Document loaded = storeAndLoad(MongoDBBase.toDocument(bean));
        final TextBean back = MongoDBBase.toEntity(loaded, TextBean.class);
        final BsonDocument bson = new BsonDocument();
        MongoDBBase.codecRegistry.get(TextBean.class).encode(new BsonDocumentWriter(bson), bean, EncoderContext.builder().build());
        final TextBean decoded = MongoDBBase.codecRegistry.get(TextBean.class).decode(new BsonDocumentReader(bson), DecoderContext.builder().build());

        assertAll(() -> assertEquals("2020", loaded.get("year")), () -> assertEquals(bean.getOffsetTime(), back.getOffsetTime()),
                () -> assertEquals(bean.getPeriod(), back.getPeriod()), () -> assertEquals(bean.getYear(), back.getYear()),
                () -> assertEquals(bean.getYearMonth(), back.getYearMonth()), () -> assertEquals(bean.getMonthDay(), back.getMonthDay()),
                () -> assertEquals(bean.getZoneId(), back.getZoneId()), () -> assertEquals(bean.getZoneOffset(), back.getZoneOffset()),
                () -> assertEquals(bean.getLocale(), back.getLocale()), () -> assertEquals(bean.getCharset(), back.getCharset()),
                () -> assertEquals(bean.getBitSet(), back.getBitSet()), () -> assertEquals(bean.getYears(), back.getYears()),
                () -> assertInstanceOf(Year.class, ((List<?>) back.getYears()).get(0)), () -> assertEquals(bean.getZones(), back.getZones()),
                () -> assertInstanceOf(ZoneId.class, ((List<?>) back.getZones()).get(0)), () -> assertEquals(bean.getYear(), decoded.getYear()),
                () -> assertEquals(bean.getYears(), decoded.getYears()));
    }

    /** Single values and positional rows of these classes read their text; other text is rejected with IllegalArgumentException. */
    @Test
    public void writtenTextClasses_singleValuesAndInvalidText() {
        assertAll(() -> assertEquals(Year.of(2020), MongoDBBase.convertBsonValue("2020", Year.class)),
                () -> assertEquals(Locale.US, MongoDBBase.convertBsonValue("en_US", Locale.class)),
                () -> assertEquals(ZoneOffset.ofHours(2), MongoDBBase.convertBsonValue("+02:00", ZoneOffset.class)),
                () -> assertEquals(Year.of(2020), MongoDBBase.readRow(new Document("y", "2020"), Year.class)),
                () -> assertArrayEquals(new Year[] { Year.of(2020) }, MongoDBBase.readRow(new Document("y", "2020"), Year[].class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("x", Year.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("{a}", BitSet.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("nope!", Charset.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zoneId", "Nowhere/X"), TextBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("y", "bad zone"), ZoneId[].class)));
    }

    // ---------------------------------------------------------------- Optional-like properties

    /** An Optional-like property whose type argument needs a Mongo conversion receives that conversion, not the raw decoded value. */
    @Test
    public void optionalProperties_ofTypesNeedingMongoConversion_areConverted() {
        final OptionalBean bean = MongoDBBase.toEntity(new Document("bsonValue", 5).append("bsonInt64", 5L)
                .append("number", "123456789012345678901234")
                .append("bytes", new Binary(new byte[] { 1 }))
                .append("buffer", new Binary(new byte[] { 2 }))
                .append("year", "2020")
                .append("object", "x"), OptionalBean.class);

        assertAll(() -> assertEquals(new BsonInt32(5), bean.getBsonValue().get()), () -> assertEquals(new BsonInt64(5), bean.getBsonInt64().get()),
                () -> assertEquals(new BigInteger("123456789012345678901234"), bean.getNumber().get()),
                () -> assertArrayEquals(new byte[] { 1 }, bean.getBytes().get()), () -> assertEquals(ByteBuffer.wrap(new byte[] { 2 }), bean.getBuffer().get()),
                () -> assertEquals(Year.of(2020), bean.getYear().get()), () -> assertEquals("x", bean.getObject().get()),
                () -> assertTrue(MongoDBBase.toEntity(new Document("year", null), OptionalBean.class).getYear().isEmpty()));
    }

    // ---------------------------------------------------------------- containers binding their type arguments

    /** LongList, LongSet and an @Entity LongMap property get Long values; a generic raw container keeps the decoded values. */
    @Test
    public void containerClassesBindingTypeArguments_convertTheirValues() {
        final Document doc = new Document("longList", List.of(1, 2)).append("longSet", List.of(3))
                .append("longMap", new Document("a", 1).append("n", null))
                .append("generic", List.of(1))
                .append("nested", List.of(List.of(1)));
        final ContainerBean bean = MongoDBBase.toEntity(doc, ContainerBean.class);

        assertAll(() -> assertEquals(LongList.class, bean.getLongList().getClass()), () -> assertEquals(List.of(1L, 2L), new ArrayList<>(bean.getLongList())),
                () -> assertInstanceOf(Long.class, ((List<?>) bean.getLongList()).get(0)),
                () -> assertInstanceOf(Long.class, ((TreeSet<?>) bean.getLongSet()).first()), () -> assertEquals(LongMap.class, bean.getLongMap().getClass()),
                () -> assertInstanceOf(Long.class, ((Map<?, ?>) bean.getLongMap()).get("a")), () -> assertTrue(bean.getLongMap().containsKey("n")),
                () -> assertNull(bean.getLongMap().get("n")), () -> assertInstanceOf(Integer.class, bean.getGeneric().get(0)),
                () -> assertInstanceOf(Long.class, ((List<?>) bean.getNested().get(0)).get(0)));
    }

    /** Row and single-value reads into such a container class convert the values as well. */
    @Test
    public void containerClassesBindingTypeArguments_rowsAndSingleValues() {
        final LongMap map = MongoDBBase.readRow(new Document("a", 1), LongMap.class);
        final LongList list = MongoDBBase.readRow(new Document("a", 1), LongList.class);
        final LongList converted = MongoDBBase.convertBsonValue(List.of(1), LongList.class);

        assertAll(() -> assertInstanceOf(Long.class, ((Map<?, ?>) map).get("a")), () -> assertInstanceOf(Long.class, ((List<?>) list).get(0)),
                () -> assertEquals(LongList.class, converted.getClass()), () -> assertInstanceOf(Long.class, ((List<?>) converted).get(0)));
    }
}
