package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;
import java.util.function.Function;

import org.bson.BsonBinary;
import org.bson.BsonBinarySubType;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.UuidRepresentation;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.configuration.CodecRegistries;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableBoolean;
import com.mongodb.BasicDBObject;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoIterable;
import com.mongodb.client.model.Filters;

/**
 * Regression tests for {@link MongoDBBase}: the one rule for single-value Dataset row types (no row cut down to the first
 * row's field, the result independent of the order of the documents, a missing cell {@code null}), the conversion failures of
 * {@code Number}, {@code TimeZone} and the other classes written as text and of the {@code java.time} classes reported as
 * {@code IllegalArgumentException}, the typed reads of a single document as a bean array, of user {@code Binary} subclasses,
 * {@code ZoneId}/{@code TimeZone} elements, partly wildcarded generic containers, {@code OffsetTime} JSON text, binary map
 * key order, {@code Iterable<T>} properties and collection classes binding a date-time element, a {@code CodeWithScope}
 * scope through the codec's own registry, the stored identity of an {@code @Entity} Map subclass with an id accessor, the
 * legacy acronym-id rule compared with the key earlier versions wrote, value classes kept by {@code toBSONObject} and
 * {@code toDBObject}, and dotted keys through immutable intermediates.
 */
@SuppressWarnings({ "rawtypes", "unchecked" })
public class MongoDBBaseFix20261214Test {

    private static final ObjectId OID = new ObjectId("65530f000000000000000001");

    // ---------------------------------------------------------------- fixtures

    public static class NameBean {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class InnerD {
        private LocalDate d;

        public LocalDate getD() {
            return d;
        }

        public void setD(final LocalDate d) {
            this.d = d;
        }
    }

    public static class InnerHolder {
        private InnerD[] arr;
        private List<InnerD> list;
        private Set<InnerD> set;

        public InnerD[] getArr() {
            return arr;
        }

        public void setArr(final InnerD[] arr) {
            this.arr = arr;
        }

        public List<InnerD> getList() {
            return list;
        }

        public void setList(final List<InnerD> list) {
            this.list = list;
        }

        public Set<InnerD> getSet() {
            return set;
        }

        public void setSet(final Set<InnerD> set) {
            this.set = set;
        }
    }

    public static class LocalDates extends ArrayList<LocalDate> {
        private static final long serialVersionUID = 1L;
    }

    public static class DaysBean {
        private LocalDates days;

        public LocalDates getDays() {
            return days;
        }

        public void setDays(final LocalDates days) {
            this.days = days;
        }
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

    public static class ZoneBean {
        private List<ZoneId> zones;
        private Optional<ZoneId> zone;
        private Holder<TimeZone> tz;
        private Map<String, ZoneId> zoneMap;
        private List<Number> numbers;
        private Number number;
        private TimeZone timeZone;

        public Number getNumber() {
            return number;
        }

        public void setNumber(final Number number) {
            this.number = number;
        }

        public TimeZone getTimeZone() {
            return timeZone;
        }

        public void setTimeZone(final TimeZone timeZone) {
            this.timeZone = timeZone;
        }

        public List<ZoneId> getZones() {
            return zones;
        }

        public void setZones(final List<ZoneId> zones) {
            this.zones = zones;
        }

        public Optional<ZoneId> getZone() {
            return zone;
        }

        public void setZone(final Optional<ZoneId> zone) {
            this.zone = zone;
        }

        public Holder<TimeZone> getTz() {
            return tz;
        }

        public void setTz(final Holder<TimeZone> tz) {
            this.tz = tz;
        }

        public Map<String, ZoneId> getZoneMap() {
            return zoneMap;
        }

        public void setZoneMap(final Map<String, ZoneId> zoneMap) {
            this.zoneMap = zoneMap;
        }

        public List<Number> getNumbers() {
            return numbers;
        }

        public void setNumbers(final List<Number> numbers) {
            this.numbers = numbers;
        }
    }

    public static class Pair<A, B extends Number> extends HashMap<String, List<B>> {
        private static final long serialVersionUID = 1L;
    }

    public static class PairBean {
        private Pair<String, ?> partial;

        public Pair<String, ?> getPartial() {
            return partial;
        }

        public void setPartial(final Pair<String, ?> partial) {
            this.partial = partial;
        }
    }

    public static class OffsetTimeBean {
        private List<OffsetTime> times;
        private OffsetTime[] timeArray;

        public List<OffsetTime> getTimes() {
            return times;
        }

        public void setTimes(final List<OffsetTime> times) {
            this.times = times;
        }

        public OffsetTime[] getTimeArray() {
            return timeArray;
        }

        public void setTimeArray(final OffsetTime[] timeArray) {
            this.timeArray = timeArray;
        }
    }

    public static class BufferMapBean {
        private Map<String, ByteBuffer> buffers;

        public Map<String, ByteBuffer> getBuffers() {
            return buffers;
        }

        public void setBuffers(final Map<String, ByteBuffer> buffers) {
            this.buffers = buffers;
        }
    }

    public static class IterableBean {
        private Iterable<Long> longs;
        private Iterable<String> strs;
        private Iterable<InnerD> inners;
        private Iterable<Object> objects;
        private List<Iterable<Long>> nested;
        private Optional<Iterable<Long>> maybe;

        public Iterable<Long> getLongs() {
            return longs;
        }

        public void setLongs(final Iterable<Long> longs) {
            this.longs = longs;
        }

        public Iterable<String> getStrs() {
            return strs;
        }

        public void setStrs(final Iterable<String> strs) {
            this.strs = strs;
        }

        public Iterable<InnerD> getInners() {
            return inners;
        }

        public void setInners(final Iterable<InnerD> inners) {
            this.inners = inners;
        }

        public Iterable<Object> getObjects() {
            return objects;
        }

        public void setObjects(final Iterable<Object> objects) {
            this.objects = objects;
        }

        public List<Iterable<Long>> getNested() {
            return nested;
        }

        public void setNested(final List<Iterable<Long>> nested) {
            this.nested = nested;
        }

        public Optional<Iterable<Long>> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<Iterable<Long>> maybe) {
            this.maybe = maybe;
        }
    }

    /** {@link IterableBean} with each Iterable replaced by List. */
    public static class ListBean {
        private List<Long> longs;
        private List<String> strs;
        private List<InnerD> inners;
        private List<Object> objects;
        private List<List<Long>> nested;
        private Optional<List<Long>> maybe;

        public List<Long> getLongs() {
            return longs;
        }

        public void setLongs(final List<Long> longs) {
            this.longs = longs;
        }

        public List<String> getStrs() {
            return strs;
        }

        public void setStrs(final List<String> strs) {
            this.strs = strs;
        }

        public List<InnerD> getInners() {
            return inners;
        }

        public void setInners(final List<InnerD> inners) {
            this.inners = inners;
        }

        public List<Object> getObjects() {
            return objects;
        }

        public void setObjects(final List<Object> objects) {
            this.objects = objects;
        }

        public List<List<Long>> getNested() {
            return nested;
        }

        public void setNested(final List<List<Long>> nested) {
            this.nested = nested;
        }

        public Optional<List<Long>> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Optional<List<Long>> maybe) {
            this.maybe = maybe;
        }
    }

    public static class BufferListBean {
        private List<ByteBuffer> buffers;
        private ByteBuffer[] bufferArray;

        public List<ByteBuffer> getBuffers() {
            return buffers;
        }

        public void setBuffers(final List<ByteBuffer> buffers) {
            this.buffers = buffers;
        }

        public ByteBuffer[] getBufferArray() {
            return bufferArray;
        }

        public void setBufferArray(final ByteBuffer[] bufferArray) {
            this.bufferArray = bufferArray;
        }
    }

    public static class WrappedDateBean {
        private Optional<Date> maybeDate;
        private Optional<java.time.Instant> maybeInstant;
        private Holder<Date> heldDate;
        private com.landawn.abacus.util.u.Nullable<java.time.Instant> nullableInstant;

        public Optional<Date> getMaybeDate() {
            return maybeDate;
        }

        public void setMaybeDate(final Optional<Date> maybeDate) {
            this.maybeDate = maybeDate;
        }

        public Optional<java.time.Instant> getMaybeInstant() {
            return maybeInstant;
        }

        public void setMaybeInstant(final Optional<java.time.Instant> maybeInstant) {
            this.maybeInstant = maybeInstant;
        }

        public Holder<Date> getHeldDate() {
            return heldDate;
        }

        public void setHeldDate(final Holder<Date> heldDate) {
            this.heldDate = heldDate;
        }

        public com.landawn.abacus.util.u.Nullable<java.time.Instant> getNullableInstant() {
            return nullableInstant;
        }

        public void setNullableInstant(final com.landawn.abacus.util.u.Nullable<java.time.Instant> nullableInstant) {
            this.nullableInstant = nullableInstant;
        }
    }

    public static class Outer<T> {
        public class Rows extends ArrayList<T> {
            private static final long serialVersionUID = 1L;
        }
    }

    public static class OwnerIterableBean {
        private Iterable<Outer<Long>.Rows> iterableRows;
        private List<Outer<Long>.Rows> listRows;

        public Iterable<Outer<Long>.Rows> getIterableRows() {
            return iterableRows;
        }

        public void setIterableRows(final Iterable<Outer<Long>.Rows> iterableRows) {
            this.iterableRows = iterableRows;
        }

        public List<Outer<Long>.Rows> getListRows() {
            return listRows;
        }

        public void setListRows(final List<Outer<Long>.Rows> listRows) {
            this.listRows = listRows;
        }
    }

    public static class DateBean {
        private LocalDate day;
        private java.time.Instant instant;
        private Optional<LocalDate> maybeDay;
        private Date date;
        private ByteBuffer buffer;

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public java.time.Instant getInstant() {
            return instant;
        }

        public void setInstant(final java.time.Instant instant) {
            this.instant = instant;
        }

        public Optional<LocalDate> getMaybeDay() {
            return maybeDay;
        }

        public void setMaybeDay(final Optional<LocalDate> maybeDay) {
            this.maybeDay = maybeDay;
        }

        public Date getDate() {
            return date;
        }

        public void setDate(final Date date) {
            this.date = date;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer buffer) {
            this.buffer = buffer;
        }
    }

    public static class MyCws extends CodeWithScope {
        private static final long serialVersionUID = 1L;

        public MyCws(final String code, final Document scope) {
            super(code, scope);
        }
    }

    @Entity
    public static class EntityMapWithId extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public String getId() {
            return (String) get("id");
        }

        public void setId(final String id) {
            put("id", id);
        }
    }

    /** An acronym id over a field of another type: abacus-common 8.3.4 named it "id" (as it looked it up), 8.3.5 "ID". */
    public static class ObjectFieldId {
        private Object ID;

        public String getID() {
            return (String) ID;
        }

        public void setID(final String id) {
            this.ID = id;
        }
    }

    /** An acronym id over its own String field: earlier versions stored it as an ordinary "ID" field next to a generated _id. */
    public static class StringFieldId {
        private String ID;

        public String getID() {
            return ID;
        }

        public void setID(final String id) {
            this.ID = id;
        }
    }

    public record Point(Long x, Long y) {
    }

    public static class Pojo {
        private Long a;
        private TimeZone tz;

        public Long getA() {
            return a;
        }

        public void setA(final Long a) {
            this.a = a;
        }

        public TimeZone getTz() {
            return tz;
        }

        public void setTz(final TimeZone tz) {
            this.tz = tz;
        }
    }

    public static class ValueBean {
        private Binary bin;
        private BsonString bs;
        private Code code;
        private TimeZone tz;
        private Pojo pojo;
        private Point point;

        public Binary getBin() {
            return bin;
        }

        public void setBin(final Binary bin) {
            this.bin = bin;
        }

        public BsonString getBs() {
            return bs;
        }

        public void setBs(final BsonString bs) {
            this.bs = bs;
        }

        public Code getCode() {
            return code;
        }

        public void setCode(final Code code) {
            this.code = code;
        }

        public TimeZone getTz() {
            return tz;
        }

        public void setTz(final TimeZone tz) {
            this.tz = tz;
        }

        public Pojo getPojo() {
            return pojo;
        }

        public void setPojo(final Pojo pojo) {
            this.pojo = pojo;
        }

        public Point getPoint() {
            return point;
        }

        public void setPoint(final Point point) {
            this.point = point;
        }
    }

    public record Rec(Long t) {
    }

    public static class RecListHolder {
        private List<Rec> recs;

        public List<Rec> getRecs() {
            return recs;
        }

        public void setRecs(final List<Rec> recs) {
            this.recs = recs;
        }
    }

    public static class RecHolder {
        private Rec rec;

        public Rec getRec() {
            return rec;
        }

        public void setRec(final Rec rec) {
            this.rec = rec;
        }
    }

    private static List<Object> rows(final Object... rows) {
        return new ArrayList<>(Arrays.asList(rows));
    }

    private static Object cell(final Dataset dataset, final int row) {
        return dataset.toList(Object[].class).get(row)[0];
    }

    private static MongoIterable<?> iterable(final List<?> rows) {
        final MongoIterable<Object> result = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(result, rows);
        return result;
    }

    private static void inLosAngeles(final Runnable body) {
        final TimeZone saved = TimeZone.getDefault();

        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            body.run();
        } finally {
            TimeZone.setDefault(saved);
        }
    }

    private static IllegalArgumentException assertIae(final String expectedPart, final org.junit.jupiter.api.function.Executable executable) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, executable);
        assertTrue(e.getMessage().contains(expectedPart), e.getMessage());
        return e;
    }

    // ---------------------------------------------------------------- single-value Dataset rows

    /**
     * A later row holding a second field, or another field than the column's, is rejected for every overload and for Document
     * and other Map rows alike (it was silently cut down to the first row's field: {@code {a: 2, b: 3}} read as 2,
     * {@code {b: 4}} as a null cell, {@code {_id: 2, a: 5}} after {@code {_id: 1}} as 2).
     */
    @Test
    public void extractData_singleValueRowType_neverCutsALaterRowDown() {
        for (final boolean documents : new boolean[] { true, false }) {
            final Function<Object[], Object> row = kv -> {
                final Map<String, Object> map = documents ? new Document() : new BasicDBObject();

                for (int i = 0; i < kv.length; i += 2) {
                    map.put((String) kv[i], kv[i + 1]);
                }

                return map;
            };

            for (final Class<?> rowType : List.of(BsonInt32.class, Holder.class, MutableBoolean.class)) {
                final Object v1 = rowType == MutableBoolean.class ? Boolean.TRUE : 1;
                final Object v2 = rowType == MutableBoolean.class ? Boolean.FALSE : 2;
                final String name = documents + " " + rowType.getSimpleName();

                assertAll(name, () -> assertIae("multiple non-_id fields",
                        () -> MongoDBBase.extractData(rows(row.apply(new Object[] { "a", v1 }), row.apply(new Object[] { "a", v2, "b", v2 })), rowType)),
                        () -> assertIae("Cannot read the field b into the column a",
                                () -> MongoDBBase.extractData(rows(row.apply(new Object[] { "a", v1 }), row.apply(new Object[] { "b", v2 })), rowType)),
                        () -> assertIae("against the columns [_id, a]: a scalar row needs exactly one column",
                                () -> MongoDBBase.extractData(rows(row.apply(new Object[] { "_id", v1 }), row.apply(new Object[] { "_id", v2, "a", v2 })),
                                        rowType)),
                        () -> assertIae("multiple non-_id fields",
                                () -> MongoDBBase.extractData(iterable(rows(row.apply(new Object[] { "a", v1 }), row.apply(new Object[] { "a", v2, "b", v2 }))),
                                        rowType)),
                        // one selected column reads that field of every row, whatever other fields it holds
                        () -> assertEquals(List.of("a"),
                                MongoDBBase
                                        .extractData(List.of("a"),
                                                rows(row.apply(new Object[] { "a", v1 }), row.apply(new Object[] { "_id", 7, "a", v2, "b", v2 })), rowType)
                                        .columnNames()));
            }
        }

        final Dataset idsOnly = MongoDBBase.extractData(rows(new Document("_id", "k"), new Document("_id", "m")), Holder.class);

        assertAll(() -> assertEquals(List.of("_id"), idsOnly.columnNames()), () -> assertEquals("m", ((Holder<?>) cell(idsOnly, 1)).value()));
    }

    /**
     * The result no longer depends on the order of the documents: an empty or null row before the first row holding a field
     * names no column (it failed the whole result) and is a null cell, as an empty row after it is; a missing field or a null
     * value is a null cell for every single-value row type, a Holder too (it was a Holder of null).
     */
    @Test
    public void extractData_singleValueRowType_emptyOrNullFirstRowAndNullCells() {
        final Dataset holders = MongoDBBase.extractData(rows(new Document(), new Document("a", 1), new Document("a", null), null), Holder.class);
        final Dataset flags = MongoDBBase.extractData(rows(null, new BasicDBObject("a", true)), MutableBoolean.class);
        final Dataset binaries = MongoDBBase.extractData(iterable(rows(new Document(), new Document("a", new Binary(new byte[] { 1 })))), Binary.class);
        final Dataset objects = MongoDBBase.extractData(rows(new Document(), new Document("a", 1)), Object.class);
        final Dataset selected = MongoDBBase.extractData(List.of("a"), rows(new Document("b", 1), new Document("a", 2)), Holder.class);

        assertAll(() -> assertEquals(List.of("a"), holders.columnNames()), () -> assertEquals(4, holders.size()), () -> assertNull(cell(holders, 0)),
                () -> assertEquals(1, ((Holder<?>) cell(holders, 1)).value()), () -> assertNull(cell(holders, 2)), () -> assertNull(cell(holders, 3)),
                () -> assertEquals(List.of("a"), flags.columnNames()), () -> assertNull(cell(flags, 0)),
                () -> assertEquals(MutableBoolean.of(true), cell(flags, 1)), () -> assertEquals(List.of("a"), binaries.columnNames()),
                () -> assertNull(cell(binaries, 0)), () -> assertInstanceOf(Binary.class, cell(binaries, 1)),
                () -> assertEquals(List.of("a"), objects.columnNames()), () -> assertNull(cell(objects, 0)), () -> assertEquals(1, cell(objects, 1)),
                () -> assertNull(cell(selected, 0)), () -> assertEquals(2, ((Holder<?>) cell(selected, 1)).value()),
                // no row names the column: rejected, whatever the order
                () -> assertIae("no row is a document or map holding a field", () -> MongoDBBase.extractData(rows(new Document(), null), Holder.class)));
    }

    /**
     * A first row that is an instance of the row type (or of TimeZone) no longer leaves the later documents unconverted (they
     * were read raw by key, so the column mixed Holders and Integers), and a TimeZone instance row is the cell itself (the
     * Dataset read it as a bean of its accessors and lost it).
     */
    @Test
    public void extractData_singleValueRowType_instanceRowsAndLaterDocuments() {
        final Dataset holders = MongoDBBase.extractData(List.of("a"), rows(Holder.of(2), new Document("a", 1)), Holder.class);
        final Dataset holdersNoSelection = MongoDBBase.extractData(rows(Holder.of(2), new Document("a", 1)), Holder.class);
        final TimeZone tokyo = TimeZone.getTimeZone("Asia/Tokyo");
        final Dataset zones = MongoDBBase.extractData(rows(new Document("a", "Europe/Paris"), tokyo), TimeZone.class);

        assertAll(() -> assertEquals(1, ((Holder<?>) cell(holders, 1)).value()), () -> assertEquals(2, ((Holder<?>) cell(holders, 0)).value()),
                () -> assertEquals(List.of("a"), holdersNoSelection.columnNames()), () -> assertInstanceOf(Holder.class, cell(holdersNoSelection, 0)),
                () -> assertInstanceOf(Holder.class, cell(holdersNoSelection, 1)), () -> assertEquals(TimeZone.getTimeZone("Europe/Paris"), cell(zones, 0)),
                () -> assertSame(tokyo, cell(zones, 1)));
    }

    /** A value a single-value row type cannot hold is rejected with IllegalArgumentException (TimeZone: ParsingException before). */
    @Test
    public void extractData_singleValueRowType_unconvertibleValueIsIllegalArgument() {
        assertAll(() -> assertIae("only text is read as TimeZone", () -> MongoDBBase.extractData(rows(new Document("a", true)), TimeZone.class)),
                () -> assertIae("only text is read as TimeZone",
                        () -> MongoDBBase.extractData(List.of("a"), rows(new BasicDBObject("a", List.of(1))), TimeZone.class)),
                () -> assertIae("java.lang.Number", () -> MongoDBBase.extractData(List.of("a"), rows(new Document("a", true)), Number.class)));
    }

    /** Without selectPropNames a null first row no longer fails a bean or scalar Dataset; it is a row of nulls, as later ones are. */
    @Test
    public void extractData_nullFirstRow_isARowOfNulls() {
        final Dataset beans = MongoDBBase.extractData(rows(null, new Document("name", "x")), NameBean.class);
        final Dataset maps = MongoDBBase.extractData(rows(null, new BasicDBObject("a", 1)), Integer.class);

        assertAll(() -> assertEquals(2, beans.size()), () -> assertEquals(List.of("name"), beans.columnNames()),
                () -> assertNull(beans.toList(NameBean.class).get(0).getName()), () -> assertEquals("x", beans.toList(NameBean.class).get(1).getName()),
                () -> assertEquals(List.of("a"), maps.columnNames()), () -> assertNull(cell(maps, 0)), () -> assertEquals(1, cell(maps, 1)));
    }

    // ---------------------------------------------------------------- conversion failures

    /** A Number or Number[] target rejects a value that is no number with IllegalArgumentException (UnsupportedOperationException / ParsingException before). */
    @Test
    public void convertBsonValue_number_rejectsNonNumbersWithIllegalArgument() {
        assertAll(() -> assertIae("java.lang.Number", () -> MongoDBBase.convertBsonValue(true, Number.class)),
                () -> assertIae("java.lang.Number", () -> MongoDBBase.convertBsonValue(new Document("x", 1), Number.class)),
                () -> assertIae("java.lang.Number", () -> MongoDBBase.convertBsonValue(new Date(0), Number[].class)),
                () -> assertIae("component type java.lang.Number", () -> MongoDBBase.readRow(new Document("a", true), Number[].class)),
                () -> assertIae("java.lang.Number", () -> MongoDBBase.toEntity(new Document("numbers", List.of(true)), ZoneBean.class)),
                // a Number property as well (Beans.mapToBean failed with UnsupportedOperationException)
                () -> assertIae("java.lang.Number", () -> MongoDBBase.toEntity(new Document("number", true), ZoneBean.class)),
                () -> assertIae("java.lang.Number", () -> MongoDBBase.toEntity(new Document("number", List.of(1)), ZoneBean.class)),
                () -> assertEquals(5L, MongoDBBase.toEntity(new Document("number", 5L), ZoneBean.class).getNumber()),
                () -> assertEquals(7, MongoDBBase.toEntity(new Document("number", "7"), ZoneBean.class).getNumber()),
                () -> assertEquals(5, MongoDBBase.convertBsonValue(5, Number.class)),
                () -> assertEquals(new BigInteger("12345678901234567890"), MongoDBBase.convertBsonValue("12345678901234567890", Number.class)));
    }

    /** A TimeZone target rejects every value that is no text with IllegalArgumentException (ParsingException / UnsupportedOperationException before). */
    @Test
    public void convertBsonValue_timeZone_rejectsNonTextWithIllegalArgument() {
        for (final Object value : List.of(true, new Date(0), List.of(1), OID, new Binary(new byte[] { 1 }))) {
            assertIae("only text is read as TimeZone", () -> MongoDBBase.convertBsonValue(value, TimeZone.class));
            // a TimeZone property as well (Beans.mapToBean failed with ParsingException or UnsupportedOperationException)
            assertIae("only text is read as TimeZone", () -> MongoDBBase.toEntity(new Document("timeZone", value), ZoneBean.class));
        }

        assertAll(() -> assertEquals(TimeZone.getTimeZone("Europe/Paris"), MongoDBBase.convertBsonValue("Europe/Paris", TimeZone.class)),
                () -> assertEquals(TimeZone.getTimeZone("Europe/Paris"),
                        MongoDBBase.toEntity(new Document("timeZone", "Europe/Paris"), ZoneBean.class).getTimeZone()),
                // the document form earlier versions wrote is still read
                () -> assertEquals(TimeZone.getTimeZone("Europe/Paris"),
                        MongoDBBase.toEntity(new Document("timeZone", new Document("rawOffset", 3600000).append("ID", "Europe/Paris")), ZoneBean.class)
                                .getTimeZone()));
    }

    /** A value that cannot be read as a java.time class is an IllegalArgumentException caused by the DateTimeException (a bare DateTimeParseException before). */
    @Test
    public void convertBsonValue_dateTimeParseFailure_isIllegalArgument() {
        final IllegalArgumentException row = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("a", "abc"), LocalDate.class));
        final IllegalArgumentException zoned = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(true, ZonedDateTime.class));
        final IllegalArgumentException array = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("abc", LocalDate[].class));
        final IllegalArgumentException dataset = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(List.of("a"), rows(new Document("a", "abc")), LocalDate.class));

        assertAll(() -> assertInstanceOf(DateTimeException.class, row.getCause()), () -> assertInstanceOf(DateTimeException.class, zoned.getCause()),
                () -> assertInstanceOf(DateTimeException.class, array.getCause()), () -> assertInstanceOf(DateTimeException.class, dataset.getCause()));
    }

    // ---------------------------------------------------------------- typed reads

    /** A single embedded document read as a bean array, or stored for a bean list, set or array property, keeps the UTC date rule. */
    @Test
    public void singleDocumentAsBeanArray_readsTheDateInUtc() {
        inLosAngeles(() -> {
            final Document inner = new Document("d", new Date(0));
            final InnerD[] array = MongoDBBase.convertBsonValue(inner, InnerD[].class);
            final InnerHolder holder = MongoDBBase.toEntity(new Document("arr", inner).append("list", inner).append("set", inner), InnerHolder.class);
            final LocalDate epochDay = LocalDate.of(1970, 1, 1);

            assertAll(() -> assertEquals(1, array.length), () -> assertEquals(epochDay, array[0].getD()), () -> assertEquals(1, holder.getArr().length),
                    () -> assertEquals(epochDay, holder.getArr()[0].getD()), () -> assertEquals(epochDay, holder.getList().get(0).getD()),
                    () -> assertEquals(epochDay, holder.getSet().iterator().next().getD()));
        });
    }

    /** Text stored for a collection class binding a date-time element is read as for a LocalDate[] (it failed to parse, or held a null). */
    @Test
    public void boundDateTimeCollection_readsJsonArrayAndBlankText() {
        final LocalDates days = MongoDBBase.convertBsonValue("[\"2020-01-01\", \"2020-01-02\"]", LocalDates.class);
        final LocalDates single = MongoDBBase.convertBsonValue("2020-01-03", LocalDates.class);
        final DaysBean bean = MongoDBBase.toEntity(new Document("days", "[\"2020-01-01\"]"), DaysBean.class);

        assertAll(() -> assertEquals(List.of(LocalDate.of(2020, 1, 1), LocalDate.of(2020, 1, 2)), days),
                () -> assertEquals(List.of(LocalDate.of(2020, 1, 3)), single), () -> assertNull(MongoDBBase.convertBsonValue(" ", LocalDates.class)),
                () -> assertNull(MongoDBBase.convertBsonValue("", LocalDates.class)), () -> assertEquals(List.of(LocalDate.of(2020, 1, 1)), bean.getDays()),
                () -> assertInstanceOf(LocalDates.class, bean.getDays()));
    }

    /** A user Binary subclass reads the legacy {type, data} document as convertBsonValue does (byte overflow / NullPointerException before). */
    @Test
    public void userBinarySubclass_inEveryPosition_readsTheLegacyDocument() {
        final Document legacy = new Document("type", 200).append("data", new Binary(new byte[] { 1, 2 }));
        final MyBinaryBean bean = MongoDBBase.toEntity(new Document("bin", legacy).append("bins", List.of(legacy)).append("maybe", legacy), MyBinaryBean.class);

        assertAll(() -> assertEquals((byte) -56, bean.getBin().getType()), () -> assertEquals((byte) -56, bean.getBins().get(0).getType()),
                () -> assertInstanceOf(MyBinary.class, bean.getBins().get(0)), () -> assertEquals((byte) -56, bean.getMaybe().get().getType()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("bins", List.of(new Document())), MyBinaryBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("bin", new Document("type", 0)), MyBinaryBean.class)));
    }

    /** A ZoneId or TimeZone element of another class is rejected, never kept inside the typed container. */
    @Test
    public void zoneIdAndTimeZoneElements_rejectValuesOfAnotherClass() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zones", List.of(true)), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("zones", List.of(new Document("x", 1))), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", true), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("tz", List.of(1)), ZoneBean.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("zoneMap", new Document("k", true)), ZoneBean.class)),
                () -> assertEquals(List.of(ZoneId.of("Asia/Tokyo")),
                        MongoDBBase.toEntity(new Document("zones", List.of("Asia/Tokyo")), ZoneBean.class).getZones()));
    }

    /** An open position of a partly wildcarded generic container is its parameter's bound (Pair<String, ?> read its List<B> values as text). */
    @Test
    public void partlyWildcardedContainer_bindsTheOpenParameterToItsBound() {
        final PairBean bean = MongoDBBase.toEntity(new Document("partial", new Document("a", List.of("7"))), PairBean.class);
        final List<?> values = bean.getPartial().get("a");

        assertAll(() -> assertEquals(1, values.size()), () -> assertInstanceOf(Number.class, values.get(0)),
                () -> assertEquals(7, ((Number) values.get(0)).intValue()));
    }

    /** JSON-array text of OffsetTime values is that array (an IllegalArgumentException before). */
    @Test
    public void offsetTimeJsonArrayText_isThatArray() {
        final OffsetTimeBean bean = MongoDBBase
                .toEntity(new Document("times", "[\"10:15:30+01:00\"]").append("timeArray", "[\"10:15:30+01:00\", \"11:00+02:00\"]"), OffsetTimeBean.class);

        assertAll(() -> assertEquals(List.of(OffsetTime.parse("10:15:30+01:00")), bean.getTimes()), () -> assertEquals(2, bean.getTimeArray().length),
                () -> assertEquals(OffsetTime.parse("11:00+02:00"), bean.getTimeArray()[1]),
                () -> assertEquals(OffsetTime.parse("10:15:30+01:00"), MongoDBBase.convertBsonValue("[\"10:15:30+01:00\"]", OffsetTime[].class)[0]));
    }

    /** A rebuilt Map<String, ByteBuffer> property keeps the document's key order, as every other map property does. */
    @Test
    public void binaryMapProperty_keepsTheDocumentsKeyOrder() {
        final Document buffers = new Document("zz", new Binary(new byte[] { 1 })).append("b", new byte[] { 2 })
                .append("mm", new Binary(new byte[] { 3 }))
                .append("a", new Binary(new byte[] { 4 }));
        final BufferMapBean bean = MongoDBBase.toEntity(new Document("buffers", buffers), BufferMapBean.class);

        assertAll(() -> assertEquals(List.of("zz", "b", "mm", "a"), new ArrayList<>(bean.getBuffers().keySet())),
                () -> assertEquals(ByteBuffer.wrap(new byte[] { 3 }), bean.getBuffers().get("mm")));
    }

    /** An Iterable<Long> property is read as a List<Long> (its elements stayed Integers, a single value failed). */
    @Test
    public void iterableProperty_readsItsElementType() {
        final IterableBean list = MongoDBBase.toEntity(new Document("longs", List.of(1, 2)), IterableBean.class);
        final IterableBean text = MongoDBBase.toEntity(new Document("longs", List.of("3")), IterableBean.class);
        final IterableBean single = MongoDBBase.toEntity(new Document("longs", 5), IterableBean.class);

        assertAll(() -> assertEquals(List.of(1L, 2L), list.getLongs()), () -> assertEquals(List.of(3L), text.getLongs()),
                () -> assertEquals(List.of(5L), single.getLongs()));
    }

    /**
     * Side by side: an Iterable<T> property (also inside a List or an Optional) reads every stored value exactly as the same
     * property declared List<T> (an array failed, "" was [null] instead of null, "[1, 2]" failed instead of being parsed, a
     * date became [epoch millis], an Optional<Iterable<Long>> held the text "5").
     */
    @Test
    public void iterableProperty_readsExactlyAsAList() {
        final List<Object> values = Arrays.asList(5, 2.5, true, "5", "x", "", " ", "[1, 2]", "+01:00", new Date(86400000L), List.of(1, 2), List.of("1", "a"),
                List.of(new Document("d", new Date(0))), new Document("d", new Date(0)), new Document(), List.of(), new Object[] { 1, "2" },
                new String[] { "a" }, new ObjectId("65530f000000000000000001"), List.of(List.of(1), List.of(2, 3)));

        for (final String property : List.of("longs", "strs", "inners", "objects", "nested", "maybe")) {
            for (final Object value : values) {
                final String asList = read(() -> get(MongoDBBase.toEntity(new Document(property, value), ListBean.class), property));
                final String asIterable = read(() -> get(MongoDBBase.toEntity(new Document(property, value), IterableBean.class), property));

                assertEquals(asList, asIterable, property + " <- " + (value instanceof final Object[] a ? Arrays.toString(a) : value));
            }
        }
    }

    private static Object get(final Object bean, final String property) throws Exception {
        return bean.getClass().getMethod("get" + Character.toUpperCase(property.charAt(0)) + property.substring(1)).invoke(bean);
    }

    /**
     * The value {@code call} returns, with the class of each element (an {@code Optional}'s or an iterable's, recursively), or
     * the class of the exception it throws (the messages name the bean classes).
     */
    private static String read(final java.util.concurrent.Callable<Object> call) {
        try {
            return describe(call.call());
        } catch (final Exception e) {
            return "THROWS " + (e instanceof java.lang.reflect.InvocationTargetException ? e.getCause() : e).getClass().getName();
        }
    }

    private static String describe(final Object value) {
        if (value == null) {
            return "null";
        } else if (value instanceof final Optional<?> optional) {
            return "Optional(" + (optional.isPresent() ? describe(optional.get()) : "") + ")";
        } else if (value instanceof final Iterable<?> iterable) {
            final StringBuilder sb = new StringBuilder("[");

            for (final Object element : iterable) {
                sb.append(describe(element)).append(',');
            }

            return sb.append(']').toString();
        }

        return value.getClass().getSimpleName() + ':' + (value instanceof final InnerD inner ? inner.getD() : value);
    }

    // ---------------------------------------------------------------- follow-up: date-time text, binary and epoch numbers

    /** A plain java.time property holding text it cannot read is rejected with IllegalArgumentException, as a record component or element is (a bare DateTimeParseException before). */
    @Test
    public void dateTimeProperty_unreadableText_isIllegalArgumentEverywhere() {
        for (final String property : List.of("day", "instant", "maybeDay")) {
            final Document row = new Document(property, "abc");
            final IllegalArgumentException entity = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(row, DateBean.class), property);
            final IllegalArgumentException readRow = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(row, DateBean.class), property);
            final IllegalArgumentException dataset = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(rows(row), DateBean.class),
                    property);

            assertAll(property, () -> assertInstanceOf(DateTimeException.class, entity.getCause()),
                    () -> assertInstanceOf(DateTimeException.class, readRow.getCause()), () -> assertInstanceOf(DateTimeException.class, dataset.getCause()));
        }
    }

    /** A ByteBuffer rejects a value that is no binary data or text (true became a 3-byte buffer, an ObjectId one of 18 bytes); binary data and text still read. */
    @Test
    public void byteBuffer_rejectsValuesThatAreNoBinaryDataOrText() {
        for (final Object value : List.of(true, OID, 5, new Date(0), List.of(1, 2))) {
            assertIae("java.nio.ByteBuffer", () -> MongoDBBase.convertBsonValue(value, ByteBuffer.class));
            assertIae("java.nio.ByteBuffer", () -> MongoDBBase.toEntity(new Document("buffer", value), DateBean.class));
        }

        assertAll(() -> assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), MongoDBBase.convertBsonValue(new Binary(new byte[] { 1, 2 }), ByteBuffer.class)),
                () -> assertEquals(ByteBuffer.wrap(new byte[] { 3 }),
                        MongoDBBase.toEntity(new Document("buffer", new byte[] { 3 }), DateBean.class).getBuffer()),
                // the base64 text earlier versions wrote for a buffer is still read
                () -> assertEquals(ByteBuffer.wrap(new byte[] { 7 }), MongoDBBase.convertBsonValue("Bw==", ByteBuffer.class)));
    }

    /**
     * The base64 text earlier versions wrote for a buffer is read as a buffer ready for reading in every position (it came back
     * positioned after its bytes, with nothing remaining).
     */
    @Test
    public void byteBufferFromBase64Text_isReadyForReading() {
        final ByteBuffer expected = ByteBuffer.wrap(new byte[] { 1, 2 });
        final BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument("v", new BsonString("AQI=")));
        reader.readStartDocument();
        reader.readName();

        final ByteBuffer single = MongoDBBase.convertBsonValue("AQI=", ByteBuffer.class);

        assertAll(() -> assertEquals(0, single.position()), () -> assertEquals(2, single.remaining()), () -> assertEquals(expected, single),
                () -> assertEquals(expected, MongoDBBase.toEntity(new Document("buffer", "AQI="), DateBean.class).getBuffer()),
                () -> assertEquals(expected, MongoDBBase.readRow(new Document("a", "AQI="), ByteBuffer.class)),
                () -> assertEquals(expected, MongoDBBase.toEntity(new Document("buffers", List.of("AQI=")), BufferListBean.class).getBuffers().get(0)),
                // the JSON array text earlier versions wrote for a ByteBuffer[]
                () -> assertEquals(expected, MongoDBBase.toEntity(new Document("bufferArray", "[\"AQI=\"]"), BufferListBean.class).getBufferArray()[0]),
                () -> assertEquals(expected, new MongoDBBase.GeneralCodec<>(ByteBuffer.class).decode(reader, DecoderContext.builder().build())));
    }

    /**
     * An Optional, Holder or Nullable of a Date or Instant property rejects a number that is no epoch milliseconds, as the
     * plain property, an element and a record component do (it read NaN and 2^70 as the epoch, 1e300 as year 292278994).
     */
    @Test
    public void epochNumber_inAWrapperProperty_isRejected() {
        for (final Object number : List.of(Double.NaN, 1e300, BigInteger.ONE.shiftLeft(70))) {
            for (final String property : List.of("maybeDate", "maybeInstant", "heldDate", "nullableInstant")) {
                assertIae("epoch milliseconds", () -> MongoDBBase.toEntity(new Document(property, number), WrappedDateBean.class));
            }
        }

        final WrappedDateBean ok = MongoDBBase.toEntity(new Document("maybeDate", 5L).append("heldDate", 5L), WrappedDateBean.class);

        assertAll(() -> assertEquals(Optional.of(new Date(5)), ok.getMaybeDate()), () -> assertEquals(new Date(5), ok.getHeldDate().value()),
                // an integral number of another class is read by its longValue() (a MutableLong of Long.MAX_VALUE is 2^63 as a double)
                () -> assertEquals(Long.MAX_VALUE, MongoDBBase.convertBsonValue(com.landawn.abacus.util.MutableLong.of(Long.MAX_VALUE), Date.class).getTime()));
    }

    /** An Iterable of an inner class of a parameterized enclosing type is read as the List of it (its elements kept decoded Integers). */
    @Test
    public void iterableOfAnOwnerBoundInnerClass_readsAsTheList() {
        final OwnerIterableBean bean = MongoDBBase.toEntity(new Document("iterableRows", List.of(List.of(1, 2))).append("listRows", List.of(List.of(1, 2))),
                OwnerIterableBean.class);
        final List<?> iterableRows = (List<?>) bean.getIterableRows();

        final Class<?> listFailure = assertThrows(RuntimeException.class,
                () -> MongoDBBase.toEntity(new Document("listRows", List.of(List.of("x"))), OwnerIterableBean.class)).getClass();

        assertAll(() -> assertEquals(bean.getListRows().get(0).getClass(), iterableRows.get(0).getClass()),
                () -> assertEquals(List.of(1L, 2L), bean.getListRows().get(0)), () -> assertEquals(List.of(1L, 2L), iterableRows.get(0)),
                () -> assertEquals(listFailure, assertThrows(RuntimeException.class,
                        () -> MongoDBBase.toEntity(new Document("iterableRows", List.of(List.of("x"))), OwnerIterableBean.class)).getClass()));
    }

    /** A number no long holds (1e300, NaN, an infinity) is rejected for a date-time target; the epoch-milliseconds range still reads. */
    @Test
    public void epochNumber_outOfTheLongRange_isRejected() {
        for (final Object number : List.of(1e300, -1e300, Double.NaN, Double.POSITIVE_INFINITY, new BigInteger("99999999999999999999"))) {
            for (final Class<?> target : List.of(java.util.GregorianCalendar.class, LocalDate.class, ZonedDateTime.class, Date.class,
                    java.time.Instant.class)) {
                assertIae("epoch milliseconds", () -> MongoDBBase.convertBsonValue(number, target));
            }

            for (final String property : List.of("day", "instant", "date")) {
                assertIae("epoch milliseconds", () -> MongoDBBase.toEntity(new Document(property, number), DateBean.class));
            }
        }

        assertAll(() -> assertEquals(Long.MAX_VALUE, MongoDBBase.convertBsonValue(Long.MAX_VALUE, Date.class).getTime()),
                () -> assertEquals(1L, MongoDBBase.convertBsonValue(1.5, java.time.Instant.class).toEpochMilli()),
                () -> assertEquals(new Date(86400000L), MongoDBBase.toEntity(new Document("date", 86400000L), DateBean.class).getDate()));
    }

    // ---------------------------------------------------------------- follow-up: single-value rows, dotted keys

    /** For an Object row type the single-value rule applies when any row is a Document, whatever the order of the rows. */
    @Test
    public void extractData_objectRowType_isOrderIndependentForMixedRows() {
        final List<Object> mapFirst = rows(new BasicDBObject("a", 1).append("b", 2), new Document("a", 2));
        final List<Object> documentFirst = rows(new Document("a", 2), new BasicDBObject("a", 1).append("b", 2));
        final Dataset scalarFirst = MongoDBBase.extractData(rows(99, new Document("a", 1)), Object.class);
        final Dataset documentThenScalar = MongoDBBase.extractData(rows(new Document("a", 1), 99), Object.class);

        assertAll(() -> assertIae("multiple non-_id fields", () -> MongoDBBase.extractData(mapFirst, Object.class)),
                () -> assertIae("multiple non-_id fields", () -> MongoDBBase.extractData(documentFirst, Object.class)),
                () -> assertEquals(List.of("a"), scalarFirst.columnNames()), () -> assertEquals(99, cell(scalarFirst, 0)),
                () -> assertEquals(1, cell(scalarFirst, 1)), () -> assertEquals(List.of("a"), documentThenScalar.columnNames()),
                () -> assertEquals(99, cell(documentThenScalar, 1)),
                // without a Document such a row type still reads map rows by key, as named columns
                () -> assertEquals(List.of("a", "b"), MongoDBBase.extractData(rows(new BasicDBObject("a", 1).append("b", 2)), Object.class).columnNames()));
    }

    /** A dotted key through a collection of records is rejected with IllegalArgumentException (a raw ClassCastException / "No default constructor" before). */
    @Test
    public void dottedKeyThroughACollectionOfRecords_isIllegalArgument() {
        assertAll(() -> assertIae("immutable class", () -> MongoDBBase.toEntity(new Document("recs.t", 5), RecListHolder.class)),
                () -> assertIae("immutable class",
                        () -> MongoDBBase.toEntity(new Document("recs", List.of(new Document("t", 1))).append("recs.t", 5), RecListHolder.class)),
                () -> assertEquals(List.of(new Rec(1L)),
                        MongoDBBase.toEntity(new Document("recs", List.of(new Document("t", 1))), RecListHolder.class).getRecs()));
    }

    // ---------------------------------------------------------------- codec

    /** A CodeWithScope subclass resolves its scope through the codec's own registry (a BigInteger, a UUID representation). */
    @Test
    public void codeWithScopeSubclass_scopeUsesTheCodecsRegistry() {
        final Codec<Document> documentCodec = MongoDBBase.codecRegistry.get(Document.class);
        final BsonDocument written = new BsonDocument();
        documentCodec.encode(new BsonDocumentWriter(written), new Document("f", new MyCws("f()", new Document("n", new BigInteger("12345678901234567890")))),
                EncoderContext.builder().build());

        final CodecRegistry standard = CodecRegistries.withUuidRepresentation(MongoDBBase.codecRegistry, UuidRepresentation.STANDARD);
        final UUID uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        final Codec<MyCws> cwsCodec = standard.get(MyCws.class);
        final BsonDocument withUuid = new BsonDocument();
        final BsonDocumentWriter writer = new BsonDocumentWriter(withUuid);
        writer.writeStartDocument();
        writer.writeName("f");
        cwsCodec.encode(writer, new MyCws("g()", new Document("u", uuid)), EncoderContext.builder().build());
        writer.writeEndDocument();

        final BsonDocumentReader reader = new BsonDocumentReader(withUuid);
        reader.readStartDocument();
        reader.readName();
        final MyCws read = cwsCodec.decode(reader, DecoderContext.builder().build());

        assertAll(() -> assertEquals(new BsonString("12345678901234567890"), written.get("f").asJavaScriptWithScope().getScope().get("n")),
                () -> assertEquals(BsonBinarySubType.UUID_STANDARD.getValue(),
                        ((BsonBinary) withUuid.get("f").asJavaScriptWithScope().getScope().get("u")).getType()),
                () -> assertInstanceOf(MyCws.class, read), () -> assertEquals(uuid, read.getScope().get("u")));
    }

    // ---------------------------------------------------------------- identifiers

    /** An @Entity Map subclass with an id accessor pair writes its "id" entry as _id, as earlier versions did, and reads it back as _id. */
    @Test
    public void entityMapWithIdAccessor_writesItsIdEntryAsId() {
        final EntityMapWithId entity = new EntityMapWithId();
        entity.setId(OID.toHexString());
        entity.put("name", "n");

        final Document document = MongoDBBase.toDocument(entity);
        final Map<String, Object> bson = MongoDBBase.toBSONObject(entity);
        final Map<String, Object> dbObject = MongoDBBase.toDBObject(entity);
        final EntityMapWithId read = MongoDBBase.readRow(new Document("_id", OID).append("name", "n"), EntityMapWithId.class);

        assertAll(() -> assertEquals(OID, document.get("_id")), () -> assertFalse(document.containsKey("id")), () -> assertEquals("n", document.get("name")),
                () -> assertEquals(OID, bson.get("_id")), () -> assertFalse(bson.containsKey("id")), () -> assertEquals(OID, dbObject.get("_id")),
                () -> assertEquals(Map.of("_id", OID, "name", "n"), new HashMap<>(read)),
                // the entity itself is not changed
                () -> assertEquals(OID.toHexString(), entity.get("id")));
    }

    /** The same through a live collection: the stored document's _id is the entity's id, and a lookup by it finds the document. */
    @Test
    public void entityMapWithIdAccessor_liveInsertKeepsTheIdentity() {
        try (MongoClient client = MongoLiveTestSupport.documentsClient()) {
            final MongoCollection<Document> coll = client.getDatabase("test")
                    .getCollection("MongoDBBaseFix20261214Test_" + new ObjectId().toHexString())
                    .withCodecRegistry(MongoDBBase.codecRegistry);

            try {
                final EntityMapWithId entity = new EntityMapWithId();
                entity.setId(OID.toHexString());
                entity.put("name", "n");
                coll.insertOne(MongoDBBase.toDocument(entity));

                final Document stored = coll.find(Filters.eq("_id", OID)).first();

                assertAll(() -> assertEquals(Map.of("_id", OID, "name", "n"), new HashMap<>(stored)),
                        () -> assertEquals(Map.of("_id", OID, "name", "n"), new HashMap<>(MongoDBBase.readRow(stored, EntityMapWithId.class))));
            } finally {
                coll.drop();
            }
        }
    }

    /**
     * An acronym id over a field of another type was written under the name earlier versions looked it up by, so it was stored
     * as _id: an unrelated "ID" field next to the _id is not read as the id (it was). An acronym id over its own String field
     * still recovers the id earlier versions stored as an ordinary "ID" field.
     */
    @Test
    public void legacyAcronymId_comparesTheKeyEarlierVersionsWrote() {
        final ObjectFieldId objectField = MongoDBBase.toEntity(new Document("_id", OID).append("ID", "other"), ObjectFieldId.class);
        final StringFieldId stringField = MongoDBBase.toEntity(new Document("_id", OID).append("ID", "legacy-id"), StringFieldId.class);

        assertAll(() -> assertEquals(OID.toHexString(), objectField.getID()), () -> assertEquals("legacy-id", stringField.getID()));
    }

    // ---------------------------------------------------------------- toBSONObject / toDBObject

    /** Value classes are kept as toDocument keeps them (a Binary was {type, data}, a TimeZone {ID, rawOffset}); beans are still maps. */
    @Test
    public void toBsonAndDbObject_keepValueClassesAndFlattenBeans() {
        final ValueBean bean = new ValueBean();
        bean.setBin(new Binary(new byte[] { 1, 2 }));
        bean.setBs(new BsonString("x"));
        bean.setCode(new Code("f()"));
        bean.setTz(TimeZone.getTimeZone("Europe/Paris"));
        final Pojo pojo = new Pojo();
        pojo.setA(1L);
        pojo.setTz(TimeZone.getTimeZone("Asia/Tokyo"));
        bean.setPojo(pojo);
        bean.setPoint(new Point(1L, 2L));

        for (final Map<String, Object> map : List.<Map<String, Object>> of(MongoDBBase.toBSONObject(bean), MongoDBBase.toDBObject(bean))) {
            final Map<String, Object> nested = (Map<String, Object>) map.get("pojo");

            assertAll(map.getClass().getSimpleName(), () -> assertSame(bean.getBin(), map.get("bin")), () -> assertSame(bean.getBs(), map.get("bs")),
                    () -> assertSame(bean.getCode(), map.get("code")), () -> assertSame(bean.getTz(), map.get("tz")), () -> assertEquals(1L, nested.get("a")),
                    () -> assertSame(pojo.getTz(), nested.get("tz")),
                    () -> assertEquals(Map.of("x", 1L, "y", 2L), new HashMap<>((Map<String, Object>) map.get("point"))));
        }
    }

    // ---------------------------------------------------------------- dotted keys

    /** A dotted key through a record intermediate is rejected with IllegalArgumentException (no default constructor / ClassCastException before). */
    @Test
    public void dottedKeyThroughImmutableIntermediate_isIllegalArgument() {
        assertAll(() -> assertIae("immutable class", () -> MongoDBBase.toEntity(new Document("rec.t", 5), RecHolder.class)),
                () -> assertIae("immutable class", () -> MongoDBBase.toEntity(new Document("rec", new Document("t", 1)).append("rec.t", 5), RecHolder.class)),
                () -> assertEquals(1L, MongoDBBase.toEntity(new Document("rec", new Document("t", 1)), RecHolder.class).getRec().t()));
    }
}
