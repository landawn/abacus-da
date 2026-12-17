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

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.MonthDay;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.Year;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.BitSet;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TimeZone;

import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonBoolean;
import org.bson.BsonDateTime;
import org.bson.BsonDbPointer;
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
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.MaxKey;
import org.bson.types.MinKey;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.u;
import com.mongodb.client.MongoIterable;

/**
 * Review 2026-11-18 of {@link MongoDBBase}: the {@code null}-key single-value field of {@code readRow}/{@code toList}, dotted
 * keys through a typed bean collection, an Optional-like type argument of a generic bean ({@code Box<Optional<Long>>}), BSON
 * dates read as {@code ZonedDateTime}/{@code OffsetDateTime}/{@code OffsetTime} (UTC), and {@link MongoDBBase.GeneralCodec} of a
 * BSON value class.
 */
class MongoDBBaseReview20261118Test {

    // ---- single-value row from a Map holding a null key (NO_SINGLE_VALUE_PROP sentinel) ----

    private static Document nullKeyed(final Object nullKeyValue, final String otherKey, final Object otherValue) {
        final Document doc = new Document();
        doc.put(null, nullKeyValue);
        doc.put(otherKey, otherValue);
        return doc;
    }

    /** The null key is the row's one value field; using null as "no field found" read the _id instead (1). */
    @Test
    void readRow_nullKeyAndId_readsTheNullKeyedValue() {
        assertEquals(5, MongoDBBase.readRow(nullKeyed(5, "_id", 1), Integer.class));
    }

    /** A null key and another non-_id field are two value fields; the null key was skipped and the other one read (6). */
    @Test
    void readRow_nullKeyAndAnotherField_isRejectedAsMultipleFields() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(nullKeyed(5, "a", 6), Integer.class));

        assertTrue(e.getMessage().contains("multiple non-_id fields"), e.getMessage());
    }

    /** An _id-only row still reads its _id. */
    @Test
    void readRow_idOnly_readsTheId() {
        assertEquals(7, MongoDBBase.readRow(new Document("_id", 7), Integer.class));
    }

    /** toList's single-value path (SCALAR_FROM_MAP): the null key is the value field of every row. */
    @Test
    void toList_nullKeyAndId_readsTheNullKeyedValue() {
        final MongoIterable<?> iterable = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(iterable, List.of(nullKeyed(5, "_id", 1), nullKeyed(8, "_id", 2)));

        assertEquals(List.of(5, 8), MongoDBBase.toList(iterable, Integer.class));
    }

    /** toList's single-value path: a row with a null key and another field is rejected, as readRow rejects it. */
    @Test
    void toList_nullKeyAndAnotherField_isRejectedAsMultipleFields() {
        final MongoIterable<?> iterable = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(iterable, List.of(nullKeyed(5, "a", 6)));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable, Integer.class));

        assertTrue(e.getMessage().contains("multiple non-_id fields"), e.getMessage());
    }

    /** toList's single-value path: a null-keyed row next to an "a" row has inconsistent value fields. */
    @Test
    void toList_nullKeyedRowThenNamedFieldRow_isRejectedAsInconsistent() {
        final MongoIterable<?> iterable = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(iterable, List.of(nullKeyed(5, "_id", 1), new Document("_id", 2).append("a", 6)));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toList(iterable, Integer.class));

        assertTrue(e.getMessage().contains("inconsistent scalar fields"), e.getMessage());
    }

    // ---- binary value of a dotted key through a typed bean collection ----

    public static class Child {
        private byte[] data;

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }
    }

    public static class Parent {
        private List<Child> children;

        public List<Child> getChildren() {
            return children;
        }

        public void setChildren(final List<Child> children) {
            this.children = children;
        }
    }

    /**
     * "children.data" names the byte[] property of the List&lt;Child&gt; element the path setter creates; resolving only bean
     * intermediates left the BSON Binary unconverted, which failed with a NumberFormatException.
     */
    @Test
    void toEntity_dottedBinaryThroughBeanCollection_convertsTheBinary() {
        final Parent parent = MongoDBBase.toEntity(new Document("children.data", new Binary(new byte[] { 1, 2 })), Parent.class);

        assertNotNull(parent.getChildren());
        assertEquals(1, parent.getChildren().size());
        assertArrayEquals(new byte[] { 1, 2 }, parent.getChildren().get(0).getData());
    }

    // ---- dotted key into a bean whose superclass binds a type variable (LongBox extends Box<Long>) ----

    public static class Box<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class LongBox extends Box<Long> {
    }

    public static class OptionalLongBox extends Box<Optional<Long>> {
    }

    public static class BoxHolder {
        private LongBox longBox;
        private OptionalLongBox optionalBox;

        public LongBox getLongBox() {
            return longBox;
        }

        public void setLongBox(final LongBox longBox) {
            this.longBox = longBox;
        }

        public OptionalLongBox getOptionalBox() {
            return optionalBox;
        }

        public void setOptionalBox(final OptionalLongBox optionalBox) {
            this.optionalBox = optionalBox;
        }
    }

    /**
     * The bound type of a dotted key's narrowed type variable is applied by the property's own setter (PropInfo converts a value
     * for an erased member), so no MongoDB-side conversion is needed: the int32 becomes the Long the property declares, and an
     * Optional&lt;Long&gt; keeps its type argument (a dedicated conversion through the raw Optional class made it an Optional of
     * the text "5").
     */
    @Test
    void toEntity_dottedKeyIntoNarrowedTypeVariable_convertsToTheBoundType() {
        final BoxHolder holder = MongoDBBase.toEntity(new Document("longBox.value", 5).append("optionalBox.value", 5), BoxHolder.class);

        assertAll(() -> assertEquals(Long.valueOf(5), holder.getLongBox().getValue()), () -> assertEquals(Optional.of(5L), holder.getOptionalBox().getValue()));
    }

    // ---- embedded document into a generic bean whose type argument is Optional-like (Box<Optional<Long>>) ----

    public record OptionalRecord(Optional<Long> count, Box<Optional<Long>> box) {
    }

    public static class GenericHolder {
        private Box<Optional<Long>> optional;
        private Box<u.Nullable<Long>> nullable;
        private Box<u.Optional<Long>> abacusOptional;
        private Box<OptionalLong> optionalLong;
        private Box<List<Long>> list;
        private Box<Map<String, Long>> map;
        private Box<Optional<List<Long>>> optionalList;
        private Box<Optional<Child>> optionalChild;
        private Box<Optional<LocalDate>> optionalDay;
        private Box<Box<Optional<Long>>> boxOfBox;
        private List<Box<Optional<Long>>> boxes;
        private Optional<ZonedDateTime> optionalZoned;

        public Box<Optional<Long>> getOptional() {
            return optional;
        }

        public void setOptional(final Box<Optional<Long>> optional) {
            this.optional = optional;
        }

        public Box<u.Nullable<Long>> getNullable() {
            return nullable;
        }

        public void setNullable(final Box<u.Nullable<Long>> nullable) {
            this.nullable = nullable;
        }

        public Box<u.Optional<Long>> getAbacusOptional() {
            return abacusOptional;
        }

        public void setAbacusOptional(final Box<u.Optional<Long>> abacusOptional) {
            this.abacusOptional = abacusOptional;
        }

        public Box<OptionalLong> getOptionalLong() {
            return optionalLong;
        }

        public void setOptionalLong(final Box<OptionalLong> optionalLong) {
            this.optionalLong = optionalLong;
        }

        public Box<List<Long>> getList() {
            return list;
        }

        public void setList(final Box<List<Long>> list) {
            this.list = list;
        }

        public Box<Map<String, Long>> getMap() {
            return map;
        }

        public void setMap(final Box<Map<String, Long>> map) {
            this.map = map;
        }

        public Box<Optional<List<Long>>> getOptionalList() {
            return optionalList;
        }

        public void setOptionalList(final Box<Optional<List<Long>>> optionalList) {
            this.optionalList = optionalList;
        }

        public Box<Optional<Child>> getOptionalChild() {
            return optionalChild;
        }

        public void setOptionalChild(final Box<Optional<Child>> optionalChild) {
            this.optionalChild = optionalChild;
        }

        public Box<Optional<LocalDate>> getOptionalDay() {
            return optionalDay;
        }

        public void setOptionalDay(final Box<Optional<LocalDate>> optionalDay) {
            this.optionalDay = optionalDay;
        }

        public Box<Box<Optional<Long>>> getBoxOfBox() {
            return boxOfBox;
        }

        public void setBoxOfBox(final Box<Box<Optional<Long>>> boxOfBox) {
            this.boxOfBox = boxOfBox;
        }

        public List<Box<Optional<Long>>> getBoxes() {
            return boxes;
        }

        public void setBoxes(final List<Box<Optional<Long>>> boxes) {
            this.boxes = boxes;
        }

        public Optional<ZonedDateTime> getOptionalZoned() {
            return optionalZoned;
        }

        public void setOptionalZoned(final Optional<ZonedDateTime> optionalZoned) {
            this.optionalZoned = optionalZoned;
        }
    }

    /** Asserts that {@code actual} is an Optional holding a Long equal to {@code expected}, naming the held class when it is not. */
    private static void assertOptionalOfLong(final long expected, final Object actual) {
        assertInstanceOf(Optional.class, actual);
        final Object value = ((Optional<?>) actual).orElseThrow();
        assertInstanceOf(Long.class, value);
        assertEquals(expected, value);
    }

    private static GenericHolder readGeneric(final String key, final Object value) {
        return MongoDBBase.toEntity(new Document(key, value), GenericHolder.class);
    }

    /**
     * The failing case of the review: the T of an embedded Box&lt;Optional&lt;Long&gt;&gt; was converted through the raw
     * Optional class, which made the int32 an Optional of the text "5".
     */
    @Test
    void toEntity_embeddedBoxOfOptionalLong_readsAnOptionalOfLong() {
        assertOptionalOfLong(5, readGeneric("optional", new Document("value", 5)).getOptional().getValue());
    }

    /** The same through a class that binds the type variable (OptionalLongBox extends Box&lt;Optional&lt;Long&gt;&gt;). */
    @Test
    void toEntity_embeddedSubclassBoundToOptionalLong_readsAnOptionalOfLong() {
        final BoxHolder holder = MongoDBBase.toEntity(new Document("optionalBox", new Document("value", 5)), BoxHolder.class);

        assertOptionalOfLong(5, holder.getOptionalBox().getValue());
    }

    /** abacus' Nullable and Optional were turned into holders of text, too. */
    @Test
    void toEntity_embeddedBoxOfNullableAndAbacusOptional_readTheirTypeArgument() {
        final Object nullable = readGeneric("nullable", new Document("value", 5)).getNullable().getValue();
        final Object abacusOptional = readGeneric("abacusOptional", new Document("value", 5)).getAbacusOptional().getValue();

        assertAll(() -> assertEquals(u.Nullable.of(5L), nullable), () -> assertInstanceOf(Long.class, ((u.Nullable<?>) nullable).get()),
                () -> assertEquals(u.Optional.of(5L), abacusOptional), () -> assertInstanceOf(Long.class, ((u.Optional<?>) abacusOptional).get()));
    }

    /** The Optional's own type argument is converted by the adapter's rules: a List&lt;Long&gt;'s elements, a bean's binary. */
    @Test
    void toEntity_embeddedBoxOfOptionalContainerOrBean_convertsTheOptionalValue() {
        final Object list = readGeneric("optionalList", new Document("value", List.of(1, 2))).getOptionalList().getValue();
        final Object child = readGeneric("optionalChild", new Document("value", new Document("data", new Binary(new byte[] { 1, 2 })))).getOptionalChild()
                .getValue();

        assertAll(() -> assertEquals(Optional.of(List.of(1L, 2L)), list),
                () -> assertInstanceOf(Long.class, ((List<?>) ((Optional<?>) list).orElseThrow()).get(0)),
                () -> assertArrayEquals(new byte[] { 1, 2 }, ((Child) ((Optional<?>) child).orElseThrow()).getData()));
    }

    /** An Optional-typed T nested twice, and as the elements of a typed list. */
    @Test
    void toEntity_nestedAndListedBoxesOfOptionalLong_readOptionalsOfLong() {
        assertOptionalOfLong(5, readGeneric("boxOfBox", new Document("value", new Document("value", 5))).getBoxOfBox().getValue().getValue());

        final List<Box<Optional<Long>>> boxes = readGeneric("boxes", List.of(new Document("value", 5), new Document("value", 6))).getBoxes();

        assertAll(() -> assertOptionalOfLong(5, boxes.get(0).getValue()), () -> assertOptionalOfLong(6, boxes.get(1).getValue()));
    }

    /**
     * A record's Box&lt;Optional&lt;Long&gt;&gt; component and its Optional&lt;Long&gt; one: record components are converted one by
     * one through the raw Optional class too, so both read as an Optional of the text ("4", "5").
     */
    @Test
    void toEntity_recordWithBoxOfOptionalLong_readsAnOptionalOfLong() {
        final OptionalRecord record = MongoDBBase.toEntity(new Document("count", 4).append("box", new Document("value", 5)), OptionalRecord.class);

        assertAll(() -> assertOptionalOfLong(4, record.count()), () -> assertOptionalOfLong(5, record.box().getValue()));
    }

    /** Neighbours that already worked keep working: OptionalLong, List&lt;Long&gt;, Map&lt;String, Long&gt;, a dotted key. */
    @Test
    void toEntity_otherTypeArguments_keepConverting() {
        final Object list = readGeneric("list", new Document("value", List.of(1, 2))).getList().getValue();
        final Object map = readGeneric("map", new Document("value", new Document("a", 1))).getMap().getValue();

        assertAll(() -> assertEquals(OptionalLong.of(5), readGeneric("optionalLong", new Document("value", 5)).getOptionalLong().getValue()),
                () -> assertEquals(List.of(1L, 2L), list), () -> assertInstanceOf(Long.class, ((List<?>) list).get(0)),
                () -> assertEquals(Map.of("a", 1L), map), () -> assertInstanceOf(Long.class, ((Map<?, ?>) map).get("a")),
                () -> assertOptionalOfLong(5, readGeneric("optional.value", 5).getOptional().getValue()));
    }

    /** null: a stored null value stays null, and a missing or null embedded document leaves the property null. */
    @Test
    void toEntity_nullOptionalValues_stayNull() {
        final Document nullValue = new Document();
        nullValue.put("value", null);

        assertAll(() -> assertNull(readGeneric("optional", nullValue).getOptional().getValue()), () -> assertNull(readGeneric("optional", null).getOptional()),
                () -> assertNull(MongoDBBase.toEntity(new Document(), GenericHolder.class).getOptional()));
    }

    public static class OptionalContainers {
        private Optional<LocalDate> day;
        private List<Optional<Long>> counts;
        private Map<String, Optional<Long>> countByName;
        private Box<u.Nullable<Optional<Long>>> nullableOptional;
        private Box<Optional<byte[]>> optionalBytes;
        private Box<Long> longBox;

        public Optional<LocalDate> getDay() {
            return day;
        }

        public void setDay(final Optional<LocalDate> day) {
            this.day = day;
        }

        public List<Optional<Long>> getCounts() {
            return counts;
        }

        public void setCounts(final List<Optional<Long>> counts) {
            this.counts = counts;
        }

        public Map<String, Optional<Long>> getCountByName() {
            return countByName;
        }

        public void setCountByName(final Map<String, Optional<Long>> countByName) {
            this.countByName = countByName;
        }

        public Box<u.Nullable<Optional<Long>>> getNullableOptional() {
            return nullableOptional;
        }

        public void setNullableOptional(final Box<u.Nullable<Optional<Long>>> nullableOptional) {
            this.nullableOptional = nullableOptional;
        }

        public Box<Optional<byte[]>> getOptionalBytes() {
            return optionalBytes;
        }

        public void setOptionalBytes(final Box<Optional<byte[]>> optionalBytes) {
            this.optionalBytes = optionalBytes;
        }

        public Box<Long> getLongBox() {
            return longBox;
        }

        public void setLongBox(final Box<Long> longBox) {
            this.longBox = longBox;
        }
    }

    private static OptionalContainers readOptionals(final String key, final Object value) {
        return MongoDBBase.toEntity(new Document(key, value), OptionalContainers.class);
    }

    /** A top-level Optional&lt;LocalDate&gt; holding a BSON date failed with DateTimeParseException (toEntity and a bean Dataset). */
    @Test
    void toEntityAndExtractData_dateIntoOptionalLocalDateProperty_readsTheUtcDay() {
        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final Dataset dataset = MongoDBBase.extractData(List.of(new Document("day", date)), OptionalContainers.class);

            assertAll(() -> assertEquals(Optional.of(LocalDate.of(2023, 11, 14)), readOptionals("day", date).getDay()),
                    () -> assertEquals(Optional.of(LocalDate.of(2023, 11, 14)), dataset.getColumn("day").get(0)));
        });
    }

    /** List&lt;Optional&lt;Long&gt;&gt; and Map&lt;String, Optional&lt;Long&gt;&gt; elements held Optionals of text; null elements stay null. */
    @Test
    void toEntity_optionalLongElementsOfListAndMap_readOptionalsOfLong() {
        final List<Object> counts = new java.util.ArrayList<>(java.util.Arrays.asList(1, null));
        final Document byName = new Document("a", 2);
        byName.put("b", null);
        final List<Optional<Long>> list = readOptionals("counts", counts).getCounts();
        final Map<String, Optional<Long>> map = readOptionals("countByName", byName).getCountByName();

        assertAll(() -> assertEquals(2, list.size()), () -> assertOptionalOfLong(1, list.get(0)), () -> assertNull(list.get(1)),
                () -> assertEquals(2, map.size()), () -> assertOptionalOfLong(2, map.get("a")), () -> assertTrue(map.containsKey("b")),
                () -> assertNull(map.get("b")));
    }

    /** Box&lt;Nullable&lt;Optional&lt;Long&gt;&gt;&gt;: each wrapper converts its own type argument. */
    @Test
    void toEntity_embeddedBoxOfNullableOfOptionalLong_readsNestedWrappers() {
        final Object value = readOptionals("nullableOptional", new Document("value", 5)).getNullableOptional().getValue();

        assertInstanceOf(u.Nullable.class, value);
        assertOptionalOfLong(5, ((u.Nullable<?>) value).get());
    }

    /** Box&lt;Optional&lt;byte[]&gt;&gt; from BSON binary: the Optional holds the bytes. */
    @Test
    void toEntity_embeddedBoxOfOptionalBytes_readsTheBinaryPayload() {
        final Object value = readOptionals("optionalBytes", new Document("value", new Binary(new byte[] { 1, 2 }))).getOptionalBytes().getValue();

        assertInstanceOf(Optional.class, value);
        assertArrayEquals(new byte[] { 1, 2 }, (byte[]) ((Optional<?>) value).orElseThrow());
    }

    /**
     * Deliberate change: text that is no Long now fails for a Box&lt;Optional&lt;Long&gt;&gt; as it does for a Box&lt;Long&gt;,
     * instead of becoming an Optional of that text.
     */
    @Test
    void toEntity_unparsableTextIntoBoxOfOptionalLong_failsLikeBoxOfLong() {
        assertAll(() -> assertThrows(NumberFormatException.class, () -> readGeneric("optional", new Document("value", "abc"))),
                () -> assertThrows(NumberFormatException.class, () -> readOptionals("longBox", new Document("value", "abc"))));
    }

    // ---- BSON date into ZonedDateTime / OffsetDateTime / OffsetTime: UTC, not the JVM's default zone ----

    private static final long MILLIS = 1_700_000_000_000L; // 2023-11-14T22:13:20Z (14:13:20 in Los Angeles)
    private static final OffsetDateTime UTC = Instant.ofEpochMilli(MILLIS).atOffset(ZoneOffset.UTC);

    public static class Temporals {
        private ZonedDateTime zoned;
        private OffsetDateTime offset;
        private OffsetTime offsetTime;
        private Instant instant;
        private LocalDateTime local;
        private Date date;
        private List<ZonedDateTime> zonedList;
        private Map<String, OffsetDateTime> offsetByName;
        private Box<ZonedDateTime> zonedBox;

        public ZonedDateTime getZoned() {
            return zoned;
        }

        public void setZoned(final ZonedDateTime zoned) {
            this.zoned = zoned;
        }

        public OffsetDateTime getOffset() {
            return offset;
        }

        public void setOffset(final OffsetDateTime offset) {
            this.offset = offset;
        }

        public OffsetTime getOffsetTime() {
            return offsetTime;
        }

        public void setOffsetTime(final OffsetTime offsetTime) {
            this.offsetTime = offsetTime;
        }

        public Instant getInstant() {
            return instant;
        }

        public void setInstant(final Instant instant) {
            this.instant = instant;
        }

        public LocalDateTime getLocal() {
            return local;
        }

        public void setLocal(final LocalDateTime local) {
            this.local = local;
        }

        public Date getDate() {
            return date;
        }

        public void setDate(final Date date) {
            this.date = date;
        }

        public List<ZonedDateTime> getZonedList() {
            return zonedList;
        }

        public void setZonedList(final List<ZonedDateTime> zonedList) {
            this.zonedList = zonedList;
        }

        public Map<String, OffsetDateTime> getOffsetByName() {
            return offsetByName;
        }

        public void setOffsetByName(final Map<String, OffsetDateTime> offsetByName) {
            this.offsetByName = offsetByName;
        }

        public Box<ZonedDateTime> getZonedBox() {
            return zonedBox;
        }

        public void setZonedBox(final Box<ZonedDateTime> zonedBox) {
            this.zonedBox = zonedBox;
        }
    }

    public record TemporalRecord(ZonedDateTime zoned, OffsetDateTime offset) {
    }

    /** Runs {@code body} with a default time zone west of UTC, so a default-zone conversion is visible. */
    private static void inLosAngeles(final Runnable body) {
        final TimeZone saved = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));

        try {
            body.run();
        } finally {
            TimeZone.setDefault(saved);
        }
    }

    /** Top-level properties: were 2023-11-14T14:13:20-08:00[America/Los_Angeles] (and OffsetTime failed the row). */
    @Test
    void toEntity_dateIntoZonedAndOffsetProperties_readsInUtc() {
        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final Temporals entity = MongoDBBase.toEntity(new Document("zoned", date).append("offset", date)
                    .append("offsetTime", date)
                    .append("instant", date)
                    .append("local", date)
                    .append("date", date), Temporals.class);

            assertAll(() -> assertEquals(UTC.toZonedDateTime(), entity.getZoned()), () -> assertEquals(ZoneOffset.UTC, entity.getZoned().getZone()),
                    () -> assertEquals(UTC, entity.getOffset()), () -> assertEquals(UTC.toOffsetTime(), entity.getOffsetTime()),
                    // neighbours: unchanged
                    () -> assertEquals(Instant.ofEpochMilli(MILLIS), entity.getInstant()), () -> assertEquals(UTC.toLocalDateTime(), entity.getLocal()),
                    () -> assertEquals(date, entity.getDate()));
        });
    }

    /** Nested levels: a list element, a map value, a generic bean's T (embedded and through a dotted key), an Optional. */
    @Test
    void toEntity_dateIntoNestedZonedAndOffsetValues_readsInUtc() {
        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final Temporals entity = MongoDBBase.toEntity(
                    new Document("zonedList", List.of(date)).append("offsetByName", new Document("a", date)).append("zonedBox", new Document("value", date)),
                    Temporals.class);
            final Temporals dotted = MongoDBBase.toEntity(new Document("zonedBox.value", date), Temporals.class);
            final GenericHolder optional = readGeneric("optionalZoned", date);
            final GenericHolder optionalDay = readGeneric("optionalDay", new Document("value", date));

            assertAll(() -> assertEquals(List.of(UTC.toZonedDateTime()), entity.getZonedList()), () -> assertEquals(Map.of("a", UTC), entity.getOffsetByName()),
                    () -> assertEquals(UTC.toZonedDateTime(), entity.getZonedBox().getValue()),
                    () -> assertEquals(UTC.toZonedDateTime(), dotted.getZonedBox().getValue()),
                    () -> assertEquals(Optional.of(UTC.toZonedDateTime()), optional.getOptionalZoned()),
                    // was a DateTimeParseException of the Date's text
                    () -> assertEquals(Optional.of(LocalDate.of(2023, 11, 14)), optionalDay.getOptionalDay().getValue()));
        });
    }

    /** A record's components, which are converted one by one. */
    @Test
    void toEntity_dateIntoRecordComponents_readsInUtc() {
        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final TemporalRecord record = MongoDBBase.toEntity(new Document("zoned", date).append("offset", date), TemporalRecord.class);

            assertAll(() -> assertEquals(UTC.toZonedDateTime(), record.zoned()), () -> assertEquals(UTC, record.offset()));
        });
    }

    /** Single-value reads (readRow, toList, convertBsonValue) and a bean Dataset share the conversion. */
    @Test
    void singleValueAndDatasetReads_dateIntoZonedAndOffset_readInUtc() {
        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final MongoIterable<?> iterable = mock(MongoIterable.class);
            MongoIterableStubs.stubRows(iterable, List.of(new Document("_id", 1).append("t", date)));
            final Dataset dataset = MongoDBBase.extractData(List.of(new Document("zoned", date).append("offset", date)), Temporals.class);

            assertAll(() -> assertEquals(UTC.toZonedDateTime(), MongoDBBase.readRow(new Document("t", date), ZonedDateTime.class)),
                    () -> assertEquals(UTC, MongoDBBase.readRow(new Document("t", date), OffsetDateTime.class)),
                    () -> assertEquals(UTC.toOffsetTime(), MongoDBBase.convertBsonValue(date, OffsetTime.class)),
                    () -> assertEquals(List.of(UTC.toZonedDateTime()), MongoDBBase.toList(iterable, ZonedDateTime.class)),
                    () -> assertEquals(UTC.toZonedDateTime(), dataset.getColumn("zoned").get(0)), () -> assertEquals(UTC, dataset.getColumn("offset").get(0)),
                    () -> assertNull(MongoDBBase.convertBsonValue(null, ZonedDateTime.class)));
        });
    }

    // ---- object-array row types (readRow / stream / findFirst): each positional value converted to the component type ----

    /** Was ArrayStoreException (the Date stored as-is into a ZonedDateTime[] or LocalDate[]); now converted in UTC. */
    @Test
    void readRow_dateIntoZonedOrLocalDateArrayRow_convertsEachFieldInUtc() {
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

    /** Other component types: an int32 into a Long, an embedded document into a bean (binary included), null kept. */
    @Test
    void readRow_valuesIntoTypedArrayRows_convertToTheComponentType() {
        final Document longs = new Document("a", 1).append("b", 2L);
        longs.put("c", null);
        final Child[] children = MongoDBBase.readRow(new Document("c", new Document("data", new Binary(new byte[] { 1, 2 }))), Child[].class);
        final Long[] read = MongoDBBase.readRow(longs, Long[].class);

        assertAll(() -> assertArrayEquals(new Long[] { 1L, 2L, null }, read), () -> assertInstanceOf(Long.class, read[0]),
                () -> assertArrayEquals(new byte[] { 1, 2 }, children[0].getData()));
    }

    /**
     * The row stays positional (one element per field, as documented for readRow, findFirst and stream): a field holding a BSON
     * array is one element, rejected naming the field for a ZonedDateTime[] row (was a bare ArrayStoreException), and kept as-is
     * for Object[] and List[] rows. toList reads that single array field as the row instead.
     */
    @Test
    void readRow_singleArrayFieldIntoArrayRow_staysPositional() {
        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final Document row = new Document("t", List.of(date));
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(row, ZonedDateTime[].class));
            final MongoIterable<?> iterable = mock(MongoIterable.class);
            MongoIterableStubs.stubRows(iterable, List.of(row));

            assertAll(() -> assertTrue(e.getMessage().contains("Field (t, ") && e.getMessage().contains("positional"), e.getMessage()),
                    () -> assertArrayEquals(new Object[] { List.of(date) }, MongoDBBase.readRow(row, Object[].class)),
                    () -> assertArrayEquals(new List<?>[] { List.of(date) }, MongoDBBase.readRow(row, List[].class)),
                    () -> assertArrayEquals(new ZonedDateTime[] { UTC.toZonedDateTime() },
                            (ZonedDateTime[]) MongoDBBase.toList(iterable, ZonedDateTime[].class).get(0)));
        });
    }

    /**
     * A positional value that fails to parse (abacus ParsingException) is rejected naming its field, like any other unconvertible
     * one: the ObjectId _id of an unprojected document read as a bean-array row (the _id is one of the row's positional fields,
     * as documented, so it is not skipped), and an Integer read as a Map-array element.
     */
    @Test
    void readRow_unparsablePositionalValue_isRejectedNamingTheField() {
        final org.bson.types.ObjectId id = new org.bson.types.ObjectId("65530f000000000000000001");
        final Document beanRow = new Document("_id", id).append("c", new Document("data", new Binary(new byte[] { 1 })));
        final IllegalArgumentException bean = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(beanRow, Child[].class));
        final IllegalArgumentException map = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("c", 5), Map[].class));
        final Child[] projected = MongoDBBase.readRow(new Document("c", new Document("data", new Binary(new byte[] { 1 }))), Child[].class);

        assertAll(() -> assertTrue(bean.getMessage().contains("Field (_id, 65530f000000000000000001)"), bean.getMessage()),
                () -> assertTrue(map.getMessage().contains("Field (c, 5)"), map.getMessage()),
                () -> assertArrayEquals(new byte[] { 1 }, projected[0].getData()));
    }

    /** stream(cursor, rowType) maps each row with readRow, so its array rows are converted as well. */
    @Test
    void stream_dateIntoZonedArrayRow_convertsInUtc() {
        inLosAngeles(() -> {
            final List<ZonedDateTime[]> rows = MongoDBBase
                    .stream(new MongoIterableStubs.ListCursor<Document>(List.of(new Document("t", new Date(MILLIS)))), ZonedDateTime[].class)
                    .toList();

            assertEquals(1, rows.size());
            assertArrayEquals(new ZonedDateTime[] { UTC.toZonedDateTime() }, rows.get(0));
        });
    }

    // ---- BSON date into Calendar / GregorianCalendar: UTC, not the JVM's default zone ----

    public static class Calendars {
        private java.util.Calendar calendar;
        private java.util.GregorianCalendar gregorian;
        private List<java.util.Calendar> calendars;
        private java.sql.Timestamp timestamp;
        private Map<String, java.util.Calendar> calendarByName;
        private Box<java.util.Calendar> calendarBox;

        public Map<String, java.util.Calendar> getCalendarByName() {
            return calendarByName;
        }

        public void setCalendarByName(final Map<String, java.util.Calendar> calendarByName) {
            this.calendarByName = calendarByName;
        }

        public Box<java.util.Calendar> getCalendarBox() {
            return calendarBox;
        }

        public void setCalendarBox(final Box<java.util.Calendar> calendarBox) {
            this.calendarBox = calendarBox;
        }

        public java.util.Calendar getCalendar() {
            return calendar;
        }

        public void setCalendar(final java.util.Calendar calendar) {
            this.calendar = calendar;
        }

        public java.util.GregorianCalendar getGregorian() {
            return gregorian;
        }

        public void setGregorian(final java.util.GregorianCalendar gregorian) {
            this.gregorian = gregorian;
        }

        public List<java.util.Calendar> getCalendars() {
            return calendars;
        }

        public void setCalendars(final List<java.util.Calendar> calendars) {
            this.calendars = calendars;
        }

        public java.sql.Timestamp getTimestamp() {
            return timestamp;
        }

        public void setTimestamp(final java.sql.Timestamp timestamp) {
            this.timestamp = timestamp;
        }
    }

    private static void assertUtcCalendar(final Object actual) {
        assertInstanceOf(java.util.GregorianCalendar.class, actual);
        final java.util.Calendar calendar = (java.util.Calendar) actual;

        assertAll(() -> assertEquals(MILLIS, calendar.getTimeInMillis()), () -> assertEquals(0, calendar.getTimeZone().getRawOffset()),
                () -> assertEquals(22, calendar.get(java.util.Calendar.HOUR_OF_DAY)), () -> assertEquals(14, calendar.get(java.util.Calendar.DAY_OF_MONTH)));
    }

    /** Calendar and GregorianCalendar properties and elements were in America/Los_Angeles (14:13); a Timestamp keeps the instant. */
    @Test
    void toEntity_dateIntoCalendarProperties_readsInUtc() {
        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final Calendars entity = MongoDBBase.toEntity(
                    new Document("calendar", date).append("gregorian", date).append("calendars", List.of(date)).append("timestamp", date), Calendars.class);

            assertAll(() -> assertUtcCalendar(entity.getCalendar()), () -> assertUtcCalendar(entity.getGregorian()),
                    () -> assertUtcCalendar(entity.getCalendars().get(0)), () -> assertEquals(MILLIS, entity.getTimestamp().getTime()));
        });
    }

    /** A Calendar as a map value and as the T of a generic bean (embedded and through a dotted key). */
    @Test
    void toEntity_dateIntoNestedCalendarValues_readsInUtc() {
        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final Calendars entity = MongoDBBase
                    .toEntity(new Document("calendarByName", new Document("a", date)).append("calendarBox", new Document("value", date)), Calendars.class);
            final Calendars dotted = MongoDBBase.toEntity(new Document("calendarBox.value", date), Calendars.class);

            assertAll(() -> assertUtcCalendar(entity.getCalendarByName().get("a")), () -> assertUtcCalendar(entity.getCalendarBox().getValue()),
                    () -> assertUtcCalendar(dotted.getCalendarBox().getValue()));
        });
    }

    /** Single-value reads of a Calendar. */
    @Test
    void readRowAndConvertBsonValue_dateIntoCalendar_readInUtc() {
        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);

            assertAll(() -> assertUtcCalendar(MongoDBBase.readRow(new Document("t", date), java.util.Calendar.class)),
                    () -> assertUtcCalendar(MongoDBBase.convertBsonValue(date, java.util.GregorianCalendar.class)));
        });
    }

    // ---- GeneralCodec of a BSON value class ----

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static BsonValue encode(final Class<?> cls, final Object value) {
        final BsonDocument holder = new BsonDocument();
        final BsonDocumentWriter writer = new BsonDocumentWriter(holder);
        writer.writeStartDocument();
        writer.writeName("v");
        ((Codec) new MongoDBBase.GeneralCodec<>(cls)).encode(writer, value, EncoderContext.builder().build());
        writer.writeEndDocument();
        return holder.get("v");
    }

    private static <T> T decode(final Class<T> cls, final BsonValue value) {
        final BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument("v", value));
        reader.readStartDocument();
        reader.readName();
        return new MongoDBBase.GeneralCodec<>(cls).decode(reader, DecoderContext.builder().build());
    }

    /** Before: written as the BSON string of its bean properties' JSON text ("{\"value\": 5}"), or as the document {value: 5}. */
    @Test
    void generalCodec_bsonInt64_roundTripsAsBsonInt64() {
        final BsonValue written = encode(BsonInt64.class, new BsonInt64(5));

        assertEquals(new BsonInt64(5), written);
        assertEquals(new BsonInt64(5), decode(BsonInt64.class, written));
    }

    /** An int32 stored for a BsonInt64 (MongoDB mixes int32 and int64 values of one field) still converts. */
    @Test
    void generalCodec_bsonInt64_readsAnInt32() {
        assertEquals(new BsonInt64(3), decode(BsonInt64.class, new BsonInt32(3)));
    }

    /** A BsonString is read with its codec, not parsed from its text as a bean. */
    @Test
    void generalCodec_bsonString_roundTripsAsBsonString() {
        final BsonValue written = encode(BsonString.class, new BsonString("s"));

        assertEquals(new BsonString("s"), written);
        assertEquals(new BsonString("s"), decode(BsonString.class, written));
    }

    @Test
    void generalCodec_binary_roundTripsAsBsonBinary() {
        final BsonValue written = encode(Binary.class, new Binary(new byte[] { 1, 2 }));

        assertInstanceOf(BsonBinary.class, written);
        assertArrayEquals(new byte[] { 1, 2 }, ((BsonBinary) written).getData());

        final Binary read = decode(Binary.class, written);

        assertAll(() -> assertArrayEquals(new byte[] { 1, 2 }, read.getData()), () -> assertEquals((byte) 0, read.getType()));
    }

    /**
     * Earlier versions encoded a BsonValue class as the document of its bean properties ({value: 5} for a BsonInt64 5) and read
     * it back from that sole field; with the driver codecs such a stored document failed ("it is stored as a BSON DOCUMENT").
     */
    @Test
    void generalCodec_bsonValueClass_readsTheValueDocumentEarlierVersionsWrote() {
        assertAll(() -> assertEquals(new BsonInt64(5), decode(BsonInt64.class, new BsonDocument("value", new BsonInt64(5)))),
                () -> assertEquals(new BsonInt64(5), decode(BsonInt64.class, new BsonDocument("value", new BsonInt32(5)))),
                () -> assertEquals(new BsonInt32(5), decode(BsonInt32.class, new BsonDocument("value", new BsonInt32(5)))),
                () -> assertEquals(new BsonString("x"), decode(BsonString.class, new BsonDocument("value", new BsonString("x")))),
                () -> assertEquals(new BsonDouble(1.5), decode(BsonDouble.class, new BsonDocument("value", new BsonDouble(1.5)))),
                () -> assertEquals(BsonBoolean.TRUE, decode(BsonBoolean.class, new BsonDocument("value", BsonBoolean.TRUE))),
                () -> assertEquals(new BsonDecimal128(new Decimal128(5)),
                        decode(BsonDecimal128.class, new BsonDocument("value", new BsonDecimal128(new Decimal128(5))))));
    }

    /**
     * The other documents of bean properties earlier versions wrote for a BSON value class, which failed to read
     * ({value: <long>} of a BsonDateTime: "it is stored as a BSON INT64"; the multi-field ones: "multiple non-_id fields").
     */
    @Test
    void generalCodec_bsonValueClass_readsTheOtherBeanDocumentsEarlierVersionsWrote() {
        final ObjectId id = new ObjectId("0123456789abcdef01234567");
        final BsonBinary data = new BsonBinary(new byte[] { 1, 2 });

        assertAll(() -> assertEquals(new BsonDateTime(1000), decode(BsonDateTime.class, new BsonDocument("value", new BsonInt64(1000)))),
                () -> assertEquals(new BsonJavaScript("x"), decode(BsonJavaScript.class, new BsonDocument("code", new BsonString("x")))),
                () -> assertEquals(new BsonSymbol("s"), decode(BsonSymbol.class, new BsonDocument("symbol", new BsonString("s")))),
                () -> assertEquals(new BsonRegularExpression("a+", "i"),
                        decode(BsonRegularExpression.class, new BsonDocument("pattern", new BsonString("a+")).append("options", new BsonString("i")))),
                () -> assertEquals(new Binary((byte) 4, new byte[] { 1, 2 }),
                        decode(Binary.class, new BsonDocument("type", new BsonInt32(4)).append("data", data))),
                () -> assertEquals(new BsonBinary((byte) 0, new byte[] { 1, 2 }),
                        decode(BsonBinary.class, new BsonDocument("type", new BsonInt32(0)).append("data", data))),
                () -> assertEquals(new BsonJavaScriptWithScope("c", new BsonDocument("a", new BsonInt32(1))),
                        decode(BsonJavaScriptWithScope.class,
                                new BsonDocument("code", new BsonString("c")).append("scope", new BsonDocument("a", new BsonInt32(1))))),
                () -> assertEquals(new BsonDbPointer("ns", id),
                        decode(BsonDbPointer.class, new BsonDocument("namespace", new BsonString("ns")).append("id", new BsonObjectId(id)))));
    }

    /**
     * A value of a class N.valueOf has no parser for is written as its N.stringOf text and was read back as that String (heap
     * pollution: distinct(field, Year.class) emitted Strings); it is parsed with the class's own parser.
     */
    @Test
    void generalCodec_textOfClassesWithoutAValueOfParser_roundTrips() {
        final List<Object> values = List.of(OffsetTime.of(3, 4, 5, 0, ZoneOffset.UTC), Period.ofDays(3), Year.of(2020), Year.of(10000), Year.of(-5),
                YearMonth.of(2020, 3), YearMonth.of(10000, 1), YearMonth.of(-5, 1), YearMonth.of(999, 1), MonthDay.of(3, 4), ZoneId.of("America/Los_Angeles"),
                ZoneOffset.ofHours(3), StandardCharsets.UTF_8, BitSet.valueOf(new long[] { 5 }), new BitSet(), new MinKey(), new MaxKey());
        final List<Class<?>> declared = List.of(OffsetTime.class, Period.class, Year.class, Year.class, Year.class, YearMonth.class, YearMonth.class,
                YearMonth.class, YearMonth.class, MonthDay.class, ZoneId.class, ZoneOffset.class, Charset.class, BitSet.class, BitSet.class, MinKey.class,
                MaxKey.class);

        for (int i = 0; i < values.size(); i++) {
            final Object value = values.get(i);
            final Class<?> cls = declared.get(i);
            final BsonValue written = encode(cls, value);

            assertInstanceOf(BsonString.class, written, String.valueOf(value));

            final Object read = decode(cls, written);

            if (value instanceof MinKey || value instanceof MaxKey) {
                assertEquals(value.getClass(), read.getClass(), String.valueOf(value));
            } else {
                assertEquals(value, read, String.valueOf(value));
            }
        }
    }

    /**
     * Every Locale form encode writes (its toString) reads back, including the legacy th_TH_TH / ja_JP_JP locales, whose
     * extensions Locale.of adds itself, and a script or extensions after '#'.
     */
    @Test
    void generalCodec_localeText_roundTrips() {
        for (final Locale locale : List.of(Locale.US, Locale.FRENCH, Locale.of("de", "", "POSIX"), Locale.of("", "GB"), Locale.forLanguageTag("zh-Hans-CN"),
                Locale.forLanguageTag("zh-Hant-TW-x-java"), Locale.of("th", "TH", "TH"), Locale.of("ja", "JP", "JP"),
                Locale.forLanguageTag("sr-Latn-RS-u-nu-latn-x-private"), Locale.forLanguageTag("en-u-nu-thai-x-java"))) {
            final BsonValue written = encode(Locale.class, locale);

            assertEquals(new BsonString(locale.toString()), written);
            assertEquals(locale, decode(Locale.class, written), locale.toString());
        }
    }

    /** Set by the static initialiser of {@link InitTrap}, which decoding its name must never run. */
    static volatile boolean initTrapInitialised;

    /** A class whose static initialiser records that it ran. */
    static class InitTrap {
        static {
            initTrapInitialised = true;
        }
    }

    /**
     * A Class is not parsed from its text: that would load and initialise any class named by stored data (static
     * initialisers run). The text is rejected like any other text N.valueOf cannot turn into a Class (it returned the String).
     */
    @Test
    void generalCodec_classText_isRejectedWithoutLoadingTheClass() {
        final String name = "com.landawn.abacus.da.mongodb.MongoDBBaseReview20261118Test$InitTrap";

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> decode(Class.class, new BsonString("class " + name))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(Class.class, new BsonString(name))));
        assertTrue(!initTrapInitialised, "InitTrap was initialised");
    }

    /**
     * A Binary {type, data} document reads a subtype byte, signed or unsigned (-128 and 128 are both 0x80); a type outside
     * -128..255 is rejected, not truncated (300 as 44).
     */
    @Test
    void generalCodec_binaryBeanDocumentWithOutOfRangeType_isRejected() {
        final BsonBinary data = new BsonBinary(new byte[] { 1 });

        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decode(Binary.class, new BsonDocument("type", new BsonInt32(300)).append("data", data))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decode(BsonBinary.class, new BsonDocument("type", new BsonInt32(-129)).append("data", data))),
                () -> assertEquals(new Binary((byte) 0x80, new byte[] { 1 }),
                        decode(Binary.class, new BsonDocument("type", new BsonInt32(128)).append("data", data))),
                () -> assertEquals(new Binary((byte) 0x80, new byte[] { 1 }),
                        decode(Binary.class, new BsonDocument("type", new BsonInt32(-128)).append("data", data))));
    }

    /** Text that is not what encode writes for such a class is rejected; it was returned as the String itself. */
    @Test
    void generalCodec_unparsableTextOfClassesWithoutAValueOfParser_isRejected() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> decode(Year.class, new BsonString("abc"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(Locale.class, new BsonString("en-US"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(Class.class, new BsonString("class no.such.Clazz"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(BitSet.class, new BsonString("{a}"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(BitSet.class, new BsonString("{-1}"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(Locale.class, new BsonString("en_#u-nu-thai__x-java"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(Locale.class, new BsonString("en_US_#"))),
                () -> assertThrows(IllegalArgumentException.class, () -> decode(MinKey.class, new BsonString("MaxKey"))));
    }

    /** Guard: a document that is not such a single-value form is still rejected, as before. */
    @Test
    void generalCodec_bsonValueClass_multiFieldDocumentIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> decode(BsonInt64.class, new BsonDocument("value", new BsonInt64(5)).append("other", new BsonInt32(1))));
    }

    /**
     * A BSON string read for a BSON value class that is not the text earlier versions wrote for it came back as the
     * java.lang.String itself, failing later with a ClassCastException where the caller used it as that class. Only the exact
     * toString shapes are accepted: anything else (a bare hex id, upper-case hex, an inconsistent or overflowing timestamp, a
     * near-miss singleton name) is rejected.
     */
    @Test
    void generalCodec_textOfAnUnparsableBsonValueClass_isRejected() {
        final List<Object[]> malformed = List.of(new Object[] { BsonObjectId.class, "0123456789abcdef01234567" },
                new Object[] { BsonObjectId.class, "BsonObjectId{value=0123456789ABCDEF01234567}" },
                new Object[] { BsonObjectId.class, "BsonObjectId{value=0123456789abcdef0123456}" },
                new Object[] { BsonObjectId.class, "BsonObjectId{value=0123456789abcdef01234567} " },
                new Object[] { BsonTimestamp.class, "Timestamp{value=4294967298, seconds=2, inc=2}" },
                new Object[] { BsonTimestamp.class, "Timestamp{value=99999999999999999999, seconds=1, inc=2}" },
                new Object[] { BsonTimestamp.class, "Timestamp{value=4294967298, seconds=1}" }, new Object[] { BsonTimestamp.class, "4294967298" },
                new Object[] { BsonTimestamp.class, "Timestamp{value=04294967298, seconds=01, inc=02}" },
                new Object[] { BsonTimestamp.class, "Timestamp{value=-0, seconds=0, inc=0}" },
                new Object[] { BsonTimestamp.class, "Timestamp{value=0, seconds=0, inc=-0}" }, new Object[] { BsonNull.class, "bsonnull" },
                new Object[] { BsonNull.class, "org.bson.BsonNull" }, new Object[] { BsonMinKey.class, "BsonMaxKey" },
                new Object[] { BsonMaxKey.class, "MaxKey" }, new Object[] { BsonUndefined.class, "org.bson.BsonUndefined@1" },
                new Object[] { BsonUndefined.class, "BsonUndefined" });

        for (final Object[] c : malformed) {
            assertThrows(IllegalArgumentException.class, () -> decode((Class<?>) c[0], new BsonString((String) c[1])), (String) c[1]);
        }
    }

    /**
     * Earlier versions wrote BsonTimestamp, BsonObjectId, BsonNull, BsonMinKey, BsonMaxKey and BsonUndefined as their toString
     * text and read that back as the String itself (heap pollution); the exact text reads back as the value.
     */
    @Test
    void generalCodec_textEarlierVersionsWroteForPropertylessBsonValueClasses_reads() {
        final ObjectId id = new ObjectId("0123456789abcdef01234567");

        assertAll(() -> assertEquals(new BsonTimestamp(1, 2), decode(BsonTimestamp.class, new BsonString("Timestamp{value=4294967298, seconds=1, inc=2}"))),
                () -> assertEquals(new BsonTimestamp(-1, -1), decode(BsonTimestamp.class, new BsonString("Timestamp{value=-1, seconds=-1, inc=-1}"))),
                () -> assertEquals(new BsonTimestamp(Long.MIN_VALUE),
                        decode(BsonTimestamp.class, new BsonString("Timestamp{value=-9223372036854775808, seconds=-2147483648, inc=0}"))),
                () -> assertEquals(new BsonObjectId(id), decode(BsonObjectId.class, new BsonString("BsonObjectId{value=0123456789abcdef01234567}"))),
                () -> assertSame(BsonNull.VALUE, decode(BsonNull.class, new BsonString("BsonNull"))),
                () -> assertEquals(new BsonMinKey(), decode(BsonMinKey.class, new BsonString("BsonMinKey"))),
                () -> assertEquals(new BsonMaxKey(), decode(BsonMaxKey.class, new BsonString("BsonMaxKey"))),
                () -> assertEquals(new BsonUndefined(), decode(BsonUndefined.class, new BsonString("org.bson.BsonUndefined@0"))));
    }

    // ---- GeneralCodec of a BSON container class ----

    /**
     * A direct GeneralCodec of BsonDocument, RawBsonDocument, BsonArray or RawBsonArray wrote the N.stringOf JSON of the bean form
     * of each value ({"a": {"value": 1}}) and failed to read it back (ClassCastException "HashMap cannot be cast to BsonValue",
     * "No default constructor found in class: org.bson.RawBsonDocument"); it now writes the container itself.
     */
    @Test
    void generalCodec_bsonContainers_roundTrip() {
        final BsonDocument document = new BsonDocument("i", new BsonInt32(1)).append("l", new BsonInt64(2))
                .append("n", BsonNull.VALUE)
                .append("oid", new BsonObjectId(new ObjectId("0123456789abcdef01234567")))
                .append("ts", new BsonTimestamp(1, 2))
                .append("nested", new BsonDocument("value", new BsonString("x")))
                .append("arr", new BsonArray(List.of(new BsonInt32(1), new BsonArray())));
        final RawBsonDocument raw = new RawBsonDocument(document, new org.bson.codecs.BsonDocumentCodec());
        final BsonArray array = new BsonArray(List.of(new BsonInt32(1), new BsonString("x"), document));
        final RawBsonArray rawArray = (RawBsonArray) raw.get("arr");

        assertAll(() -> assertEquals(document, encode(BsonDocument.class, document)),
                () -> assertEquals(document, decode(BsonDocument.class, encode(BsonDocument.class, document))),
                () -> assertInstanceOf(RawBsonDocument.class, decode(RawBsonDocument.class, encode(RawBsonDocument.class, raw))),
                () -> assertEquals(document, decode(RawBsonDocument.class, encode(RawBsonDocument.class, raw))),
                () -> assertEquals(array, encode(BsonArray.class, array)), () -> assertEquals(array, decode(BsonArray.class, encode(BsonArray.class, array))),
                () -> assertInstanceOf(RawBsonArray.class, decode(RawBsonArray.class, encode(RawBsonArray.class, rawArray))),
                () -> assertEquals(rawArray, decode(RawBsonArray.class, encode(RawBsonArray.class, rawArray))));
    }

    /** The JSON text earlier versions wrote for a BSON container (each value in its bean form, as N.stringOf renders it) reads back. */
    @Test
    void generalCodec_bsonContainers_readTheTextEarlierVersionsWrote() {
        final BsonDocument binary = new BsonDocument("bin", new BsonBinary((byte) 0, new byte[] { 1, 2 }));

        assertAll(
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)).append("b", new BsonString("x")),
                        decode(BsonDocument.class, new BsonString("{\"a\": {\"value\": 1}, \"b\": {\"value\": \"x\"}}"))),
                // a BsonDateTime and an int64 that fit an int32 were written as plain numbers and come back as int32 values
                () -> assertEquals(new BsonDocument("d", new BsonInt32(5)).append("l", new BsonInt32(7)),
                        decode(BsonDocument.class, new BsonString("{\"d\": {\"value\": 5}, \"l\": {\"value\": 7}}"))),
                () -> assertEquals(new BsonDocument("l", new BsonInt64(9999999999L)),
                        decode(BsonDocument.class, new BsonString("{\"l\": {\"value\": 9999999999}}"))),
                () -> assertEquals(new BsonDocument("d", new BsonDouble(1.0)), decode(BsonDocument.class, new BsonString("{\"d\": {\"value\": 1.0}}"))),
                () -> assertEquals(new BsonDocument("b", BsonBoolean.TRUE), decode(BsonDocument.class, new BsonString("{\"b\": {\"value\": true}}"))),
                () -> assertEquals(binary, decode(BsonDocument.class, new BsonString("{\"bin\": {\"type\": 0, \"data\": [1, 2]}}"))),
                () -> assertEquals(new BsonDocument("doc", new BsonDocument("value", new BsonInt32(3))),
                        decode(BsonDocument.class, new BsonString("{\"doc\": {\"value\": {\"value\": 3}}}"))),
                () -> assertEquals(
                        new BsonDocument("arr", new BsonArray(List.of(new BsonInt32(1), new BsonDocument("k", new BsonString("v")), new BsonArray()))),
                        decode(BsonDocument.class, new BsonString("{\"arr\": [{\"value\": 1}, {\"k\": {\"value\": \"v\"}}, []]}"))),
                () -> assertEquals(new BsonDocument("empty", new BsonDocument()), decode(BsonDocument.class, new BsonString("{\"empty\": {}}"))),
                () -> assertEquals(new BsonDocument("re", new BsonRegularExpression("a", "i")),
                        decode(BsonDocument.class, new BsonString("{\"re\": {\"pattern\": \"a\", \"options\": \"i\"}}"))),
                () -> assertEquals(new BsonDocument("js", new BsonJavaScript("c")), decode(BsonDocument.class, new BsonString("{\"js\": {\"code\": \"c\"}}"))),
                () -> assertEquals(new BsonDocument("sym", new BsonSymbol("s")), decode(BsonDocument.class, new BsonString("{\"sym\": {\"symbol\": \"s\"}}"))),
                () -> assertEquals(new BsonDocument("jsws", new BsonJavaScriptWithScope("c", new BsonDocument("a", new BsonInt32(1)))),
                        decode(BsonDocument.class, new BsonString("{\"jsws\": {\"code\": \"c\", \"scope\": {\"a\": {\"value\": 1}}}}"))),
                () -> assertEquals(new BsonDocument("dbp", new BsonDbPointer("ns", new ObjectId("0123456789abcdef01234567"))),
                        decode(BsonDocument.class, new BsonString("{\"dbp\": {\"namespace\": \"ns\", \"id\": \"0123456789abcdef01234567\"}}"))),
                // a non-integral Decimal128 was written as a plain number and comes back as a double
                () -> assertEquals(new BsonDocument("dec", new BsonDouble(1.25)), decode(BsonDocument.class, new BsonString("{\"dec\": {\"value\": 1.25}}"))),
                () -> assertEquals(new BsonDocument("value", new BsonString("top")),
                        decode(BsonDocument.class, new BsonString("{\"value\": {\"value\": \"top\"}}"))),
                () -> assertInstanceOf(RawBsonDocument.class, decode(RawBsonDocument.class, new BsonString("{\"a\": {\"value\": 1}}"))),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), decode(RawBsonDocument.class, new BsonString("{\"a\": {\"value\": 1}}"))),
                () -> assertEquals(new BsonArray(List.of(new BsonInt32(1), new BsonString("x"))),
                        decode(BsonArray.class, new BsonString("[{\"value\": 1}, {\"value\": \"x\"}]"))),
                () -> assertEquals(new BsonArray(), decode(BsonArray.class, new BsonString("[]"))),
                () -> assertInstanceOf(RawBsonArray.class, decode(RawBsonArray.class, new BsonString("[{\"value\": 1}]"))),
                () -> assertEquals(new BsonArray(List.of(new BsonInt32(1))), decode(RawBsonArray.class, new BsonString("[{\"value\": 1}]"))));
    }

    /**
     * Legacy container text nested 5000 levels deep failed with a StackOverflowError (parsing, unwrapping and rendering recurse
     * per level); beyond 200 levels it is rejected, while 100 levels (MongoDB's own limit) still read.
     */
    @Test
    void generalCodec_bsonContainers_deeplyNestedTextIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> decode(BsonDocument.class, new BsonString(nested(5000))));
        assertThrows(IllegalArgumentException.class, () -> decode(BsonArray.class, new BsonString("[".repeat(5000) + "]".repeat(5000))));

        BsonDocument expected = new BsonDocument();

        for (int i = 0; i < 99; i++) {
            expected = new BsonDocument("a", expected);
        }

        assertEquals(expected, decode(BsonDocument.class, new BsonString(nested(99))));
    }

    /** {"a": ... {} ...} with {@code depth} nested "a" documents around an empty one ({@code depth + 1} levels in all). */
    private static String nested(final int depth) {
        return "{\"a\": ".repeat(depth) + "{}" + "}".repeat(depth);
    }

    /** Text that is not exactly what N.stringOf renders for a BSON container is rejected with IllegalArgumentException, never another exception. */
    @Test
    void generalCodec_bsonContainers_malformedTextIsRejected() {
        final List<Object[]> malformed = List.of(new Object[] { BsonDocument.class, "{\"a\": 1}" },
                new Object[] { BsonDocument.class, "{\"a\": {\"value\": 1}} x" }, new Object[] { BsonDocument.class, "{\"a\": {\"value\": 1}" },
                new Object[] { BsonDocument.class, "{\"a\":{\"value\":1}}" }, new Object[] { BsonDocument.class, "not json" },
                new Object[] { BsonDocument.class, "[]" }, new Object[] { BsonDocument.class, "{\"bin\": {\"type\": 0, \"data\": [1, 300]}}" },
                new Object[] { BsonDocument.class, "{\"a\": {\"value\": null}}" }, new Object[] { RawBsonDocument.class, "{\"a\": [1]}" },
                new Object[] { BsonArray.class, "[1]" }, new Object[] { BsonArray.class, "{\"a\": {\"value\": 1}}" },
                new Object[] { BsonArray.class, "[{\"value\": 1}] ]" }, new Object[] { RawBsonArray.class, "[" },
                new Object[] { BsonDocument.class, "{\"dbp\": {\"namespace\": \"ns\", \"id\": \"0123456789ABCDEF01234567\"}}" },
                new Object[] { BsonDocument.class, "{\"jsws\": {\"code\": \"c\", \"scope\": {\"a\": 1}}}" });

        for (final Object[] c : malformed) {
            assertThrows(IllegalArgumentException.class, () -> decode((Class<?>) c[0], new BsonString((String) c[1])), c[0] + " " + c[1]);
        }
    }

    /** Every BSON value class GeneralCodec can be asked for reads back what its encode writes (BsonNull: BSON null, read as BsonNull.VALUE). */
    @Test
    void generalCodec_everyBsonValueClass_roundTrips() {
        final ObjectId id = new ObjectId("0123456789abcdef01234567");
        final List<Object> values = List.of(new BsonInt32(1), new BsonInt64(2), new BsonDouble(1.5), new BsonDecimal128(new Decimal128(3)), new BsonString("s"),
                BsonBoolean.TRUE, new BsonDateTime(1000), new BsonBinary((byte) 4, new byte[] { 1 }), new BsonObjectId(id), new BsonTimestamp(1, 2),
                BsonNull.VALUE, new BsonMinKey(), new BsonMaxKey(), new BsonUndefined(), new BsonSymbol("y"), new BsonJavaScript("x"),
                new BsonJavaScriptWithScope("c", new BsonDocument("a", new BsonInt32(1))), new BsonRegularExpression("a+", "i"), new BsonDbPointer("ns", id),
                new Binary((byte) 0, new byte[] { 2 }), new Code("x"), new CodeWithScope("c", new Document("a", 1)), new Symbol("z"), new MinKey(),
                new MaxKey());

        for (final Object value : values) {
            final Object read = decode(value.getClass(), encode(value.getClass(), value));

            if (value instanceof MinKey || value instanceof MaxKey) {
                assertEquals(value.getClass(), read.getClass(), String.valueOf(value));
            } else {
                assertEquals(value, read, String.valueOf(value));
            }
        }
    }

    /** Guard: a value of the class's own BSON type, and convertible text, still read. */
    @Test
    void generalCodec_bsonObjectId_ownTypeStillReads() {
        final ObjectId id = new ObjectId("0123456789abcdef01234567");

        assertEquals(new BsonObjectId(id), decode(BsonObjectId.class, new BsonObjectId(id)));
        assertEquals(Integer.valueOf(7), decode(Integer.class, new BsonString("7")));
    }

    /** As documented, a null UUID representation is rejected; the driver's DocumentCodec accepted it. */
    @Test
    void generalCodec_withUuidRepresentation_null_isRejected() {
        assertThrows(IllegalArgumentException.class, () -> new MongoDBBase.GeneralCodec<>(Object.class).withUuidRepresentation(null));
    }

    /** A value of a subclass passed to the codec of BsonValue itself is written as that value. */
    @Test
    void generalCodec_bsonValue_roundTripsTheValue() {
        final BsonValue written = encode(BsonValue.class, new BsonInt64(9));

        assertEquals(new BsonInt64(9), written);
        assertEquals(new BsonInt64(9), decode(BsonValue.class, written));
        assertEquals(new BsonString("x"), decode(BsonValue.class, new BsonString("x")));
    }

    // ---- dotted path deeper than 64 segments ----

    /**
     * A self-nested bean whose getter returns a copy of {@code next} only on the node at depth {@link #COPY_DEPTH}, and which
     * counts the {@code setNext} calls each node receives. ({@code @AccessFieldByMethod}: PropInfo otherwise reads and writes
     * the fields directly, bypassing both accessors.)
     */
    @AccessFieldByMethod
    public static class Chain {
        static final int COPY_DEPTH = 65;
        static final int LENGTH = 70;

        private int depth;
        private int nextSets;
        private Chain next;
        private String value;

        public Chain() {
            // Start with attached children. A missing branch is now built bottom up,
            // so it does not exercise a getter returning a defensive copy.
            Chain node = this;
            for (int i = 1; i <= LENGTH; i++) {
                node.setNext(new Chain(i));
                node = node.next;
            }
        }

        private Chain(final int depth) {
            this.depth = depth;
        }

        public Chain getNext() {
            if (depth == COPY_DEPTH && next != null) {
                final Chain copy = new Chain(next.depth);
                copy.next = next.next;
                copy.value = next.value;
                return copy;
            }

            return next;
        }

        public void setNext(final Chain next) {
            nextSets++;

            if (next != null) {
                next.depth = depth + 1;
            }

            this.next = next;
        }

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    /**
     * Guard for the per-segment "set again" marks of a dotted path: a 64-bit mask wrapped past 64 segments (1L << 65 is bit 1),
     * so the copying getter at depth 65 also set the node at depth 1 on its owner again. The value still lands at depth 70, and
     * only the copied intermediate is set again.
     */
    @Test
    void toEntity_dottedPathDeeperThan64Segments_setsOnlyTheCopiedIntermediateAgain() {
        final int depth = Chain.LENGTH;
        final String key = String.join(".", Collections.nCopies(depth, "next")) + ".value";

        final Chain root = MongoDBBase.toEntity(new Document(key, "v"), Chain.class);

        final Chain[] nodes = new Chain[depth + 1];
        nodes[0] = root;

        for (int i = 1; i <= depth; i++) {
            nodes[i] = nodes[i - 1].next;
            assertNotNull(nodes[i], "depth " + i);
        }

        assertAll(() -> assertEquals("v", nodes[depth].value), () -> assertEquals(1, nodes[1].nextSets, "depth 1 set once"),
                () -> assertEquals(2, nodes[Chain.COPY_DEPTH].nextSets, "copied intermediate set again"));
    }

    // ---- rebuildEmbeddedIdProjection ----

    /** A null projection key is skipped (it failed with a NullPointerException), and the _id.* paths are still nested. */
    @Test
    void rebuildEmbeddedIdProjection_nullKey_isSkipped() {
        final Document project = new Document("_id.a", "$x");
        project.put(null, 1);

        final Document rebuilt = MongoDBBase.rebuildEmbeddedIdProjection(project);

        assertAll(() -> assertEquals(new Document("$mergeObjects", List.of(new Document("a", "$x"))), rebuilt.get("_id")),
                () -> assertEquals(1, rebuilt.get(null)), () -> assertTrue(!rebuilt.containsKey("_id.a")));
    }

    /** An _id.* path segment starting with '$' is rejected, leaving the projection unchanged. */
    @Test
    void rebuildEmbeddedIdProjection_dollarSegment_isRejected() {
        for (final String key : List.of("_id.$a", "_id.a.$b", "_id.$")) {
            final Document project = new Document("_id", 0).append(key, "$x");
            final Document original = new Document(project);

            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.rebuildEmbeddedIdProjection(project), key);
            assertEquals(original, project, key);
        }
    }
}
