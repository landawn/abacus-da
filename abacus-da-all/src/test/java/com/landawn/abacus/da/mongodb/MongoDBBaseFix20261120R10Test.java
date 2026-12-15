package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.Serializable;
import java.math.BigInteger;
import java.time.Year;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;

import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.RawBsonArray;
import org.bson.RawBsonDocument;
import org.bson.codecs.DecoderContext;
import org.bson.types.BSONTimestamp;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.mongodb.client.MongoIterable;

/**
 * Regression tests for the 2026-11-20 follow-up fixes of {@link MongoDBBase}: BSON document/array classes as element, value,
 * type-argument and record-component types, map row classes binding their value type in toList, numbers stored for Year and
 * ZoneOffset, extractData with Set row types, single-cell row types, dotted and duplicated selected names, legacy
 * BSONTimestamp text of a zone whose offset changed, and the legacy {code, scope} document of a Code.
 */
@SuppressWarnings({ "serial", "rawtypes", "unchecked" })
public class MongoDBBaseFix20261120R10Test {

    // ---------------------------------------------------------------- fixtures

    public static class Box<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class RawBox extends Box<RawBsonDocument> {
    }

    public record BsonRecord(BsonDocument doc, RawBsonDocument raw, BsonArray arr) {
    }

    public static class BsonContainersBean {
        private List<RawBsonDocument> raws;
        private List<RawBsonArray> rawArrs;
        private List<BsonDocument> docs;
        private List<BsonArray> arrs;
        private Map<String, BsonDocument> docMap;
        private Box<BsonDocument> box;

        public List<RawBsonDocument> getRaws() {
            return raws;
        }

        public void setRaws(final List<RawBsonDocument> v) {
            raws = v;
        }

        public List<RawBsonArray> getRawArrs() {
            return rawArrs;
        }

        public void setRawArrs(final List<RawBsonArray> v) {
            rawArrs = v;
        }

        public List<BsonDocument> getDocs() {
            return docs;
        }

        public void setDocs(final List<BsonDocument> v) {
            docs = v;
        }

        public List<BsonArray> getArrs() {
            return arrs;
        }

        public void setArrs(final List<BsonArray> v) {
            arrs = v;
        }

        public Map<String, BsonDocument> getDocMap() {
            return docMap;
        }

        public void setDocMap(final Map<String, BsonDocument> v) {
            docMap = v;
        }

        public Box<BsonDocument> getBox() {
            return box;
        }

        public void setBox(final Box<BsonDocument> v) {
            box = v;
        }
    }

    public static class LongMap extends LinkedHashMap<String, Long> {
    }

    @Entity
    public static class EntityLongMap extends LinkedHashMap<String, Long> {
    }

    public static class LongList extends ArrayList<Long> {
    }

    public static class DecimalBean {
        private Decimal128 amount;
        private Integer count;
        private Long total;
        private List<Long> ids;
        private String name;

        public Decimal128 getAmount() {
            return amount;
        }

        public void setAmount(final Decimal128 v) {
            amount = v;
        }

        public Integer getCount() {
            return count;
        }

        public void setCount(final Integer v) {
            count = v;
        }

        public Long getTotal() {
            return total;
        }

        public void setTotal(final Long v) {
            total = v;
        }

        public List<Long> getIds() {
            return ids;
        }

        public void setIds(final List<Long> v) {
            ids = v;
        }

        public String getName() {
            return name;
        }

        public void setName(final String v) {
            name = v;
        }
    }

    public static class TimeBean {
        private Year year;
        private ZoneOffset offset;
        private ZoneId zone;
        private YearMonth month;
        private List<Year> years;
        private Optional<Year> maybeYear;

        public Year getYear() {
            return year;
        }

        public void setYear(final Year v) {
            year = v;
        }

        public ZoneOffset getOffset() {
            return offset;
        }

        public void setOffset(final ZoneOffset v) {
            offset = v;
        }

        public ZoneId getZone() {
            return zone;
        }

        public void setZone(final ZoneId v) {
            zone = v;
        }

        public YearMonth getMonth() {
            return month;
        }

        public void setMonth(final YearMonth v) {
            month = v;
        }

        public List<Year> getYears() {
            return years;
        }

        public void setYears(final List<Year> v) {
            years = v;
        }

        public Optional<Year> getMaybeYear() {
            return maybeYear;
        }

        public void setMaybeYear(final Optional<Year> v) {
            maybeYear = v;
        }
    }

    public record TimeRecord(Year year, ZoneOffset offset) {
    }

    public static class CodeBean {
        private Code code;
        private List<Code> codes;
        private CodeWithScope withScope;
        private Optional<Code> maybeCode;
        private Object other;

        public Code getCode() {
            return code;
        }

        public void setCode(final Code v) {
            code = v;
        }

        public List<Code> getCodes() {
            return codes;
        }

        public void setCodes(final List<Code> v) {
            codes = v;
        }

        public CodeWithScope getWithScope() {
            return withScope;
        }

        public void setWithScope(final CodeWithScope v) {
            withScope = v;
        }

        public Optional<Code> getMaybeCode() {
            return maybeCode;
        }

        public void setMaybeCode(final Optional<Code> v) {
            maybeCode = v;
        }

        public Object getOther() {
            return other;
        }

        public void setOther(final Object v) {
            other = v;
        }
    }

    private static Document withNullField() {
        final Document doc = new Document("a", null);
        doc.append("b", 1);
        return doc;
    }

    private static MongoIterable<?> iterable(final List<?> rows) {
        final MongoIterable<Object> result = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(result, rows);
        return result;
    }

    private static <T> T decode(final Class<T> cls, final BsonValue value) {
        final BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument("v", value));
        reader.readStartDocument();
        reader.readName();

        return new MongoDBBase.GeneralCodec<>(cls).decode(reader, DecoderContext.builder().build());
    }

    private static Object[] firstRow(final Dataset dataset) {
        return dataset.toList(Object[].class).get(0);
    }

    // ---------------------------------------------------------------- BSON document/array classes

    /**
     * BsonDocument, RawBsonDocument, BsonArray and RawBsonArray as element, map value, type argument, record component and array
     * component types are read back encoded into that class (failed before this change: their bound BsonValue type argument
     * made the values be converted to BsonValue and copied into the class: "Not able to create instance", "The value for key a
     * can not be null", a Java null inside a BsonArray).
     */
    @Test
    public void bsonDocumentAndArrayClasses_asContainedTypes_readBackEncoded() {
        final List<Object> nullElement = new ArrayList<>();
        nullElement.add(null);
        nullElement.add(1);

        final BsonContainersBean raws = MongoDBBase.toEntity(new Document("raws", List.of(new Document("a", 1))), BsonContainersBean.class);
        final BsonContainersBean rawArrs = MongoDBBase.toEntity(new Document("rawArrs", List.of(List.of(1, 2))), BsonContainersBean.class);
        final BsonContainersBean docs = MongoDBBase.toEntity(new Document("docs", List.of(withNullField())), BsonContainersBean.class);
        final BsonContainersBean arrs = MongoDBBase.toEntity(new Document("arrs", List.of(nullElement)), BsonContainersBean.class);
        final BsonContainersBean docMap = MongoDBBase.toEntity(new Document("docMap", new Document("k", withNullField())), BsonContainersBean.class);
        final BsonContainersBean box = MongoDBBase.toEntity(new Document("box", new Document("value", withNullField())), BsonContainersBean.class);
        final RawBox rawBox = MongoDBBase.toEntity(new Document("value", new Document("a", 1)), RawBox.class);
        final BsonRecord record = MongoDBBase.toEntity(
                new Document("doc", withNullField()).append("raw", new Document("b", 2)).append("arr", new ArrayList<>(nullElement)), BsonRecord.class);
        final RawBsonDocument[] rawArray = MongoDBBase.convertBsonValue(List.of(new Document("a", 1)), RawBsonDocument[].class);
        final BsonDocument[] docArray = MongoDBBase.convertBsonValue(List.of(withNullField()), BsonDocument[].class);

        final BsonDocument expectedWithNull = new BsonDocument("a", BsonNull.VALUE).append("b", new BsonInt32(1));

        assertAll(() -> assertInstanceOf(RawBsonDocument.class, raws.getRaws().get(0)),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), raws.getRaws().get(0)),
                () -> assertInstanceOf(RawBsonArray.class, rawArrs.getRawArrs().get(0)),
                () -> assertEquals(List.of(new BsonInt32(1), new BsonInt32(2)), rawArrs.getRawArrs().get(0).getValues()),
                () -> assertEquals(expectedWithNull, docs.getDocs().get(0)),
                () -> assertEquals(List.of(BsonNull.VALUE, new BsonInt32(1)), arrs.getArrs().get(0).getValues()),
                () -> assertEquals(expectedWithNull, docMap.getDocMap().get("k")), () -> assertEquals(expectedWithNull, box.getBox().getValue()),
                () -> assertInstanceOf(RawBsonDocument.class, rawBox.getValue()),
                () -> assertEquals(new BsonDocument("a", new BsonInt32(1)), rawBox.getValue()), () -> assertEquals(expectedWithNull, record.doc()),
                () -> assertInstanceOf(RawBsonDocument.class, record.raw()),
                () -> assertEquals(List.of(BsonNull.VALUE, new BsonInt32(1)), record.arr().getValues()),
                () -> assertInstanceOf(RawBsonDocument.class, rawArray[0]), () -> assertEquals(expectedWithNull, docArray[0]));
    }

    // ---------------------------------------------------------------- map row classes binding their value type

    /**
     * toList reads a LongMap (also an @Entity one) row with Long values, as readRow does (failed before this change, where toList kept the
     * decoded Integers), from a Document and from another Map row; plain map row types keep the decoded values.
     */
    @Test
    public void toList_mapRowTypeBindingItsValueType_convertsValuesLikeReadRow() {
        final Object fromDocument = MongoDBBase.toList(iterable(List.of(new Document("a", 1))), LongMap.class).get(0).get("a");
        final Object fromHashMap = MongoDBBase.toList(iterable(List.of(new java.util.HashMap<>(Map.of("a", 1)))), LongMap.class).get(0).get("a");
        final Object entityMap = MongoDBBase.toList(iterable(List.of(new Document("a", 1))), EntityLongMap.class).get(0).get("a");
        final Object readRow = MongoDBBase.readRow(new Document("a", 1), LongMap.class).get("a");
        final Object plain = MongoDBBase.toList(iterable(List.of(new Document("a", 1))), LinkedHashMap.class).get(0).get("a");

        assertAll(() -> assertEquals(1L, fromDocument), () -> assertEquals(1L, fromHashMap), () -> assertEquals(1L, entityMap), () -> assertEquals(1L, readRow),
                () -> assertEquals(1, plain));
    }

    /**
     * A single int32 field of a document read by toList as a LongList (and an int32 converted to one) is a Long element (failed
     * before this change, where N.convert wrapped the Integer as it was).
     */
    @Test
    public void toList_scalarFieldAsListClassBindingItsElementType_isConvertedToThatType() {
        final List<?> row = MongoDBBase.toList(iterable(List.of(new Document("a", 1))), LongList.class).get(0);
        final LongList converted = MongoDBBase.convertBsonValue(1, LongList.class);

        assertAll(() -> assertEquals(1L, row.get(0)), () -> assertInstanceOf(LongList.class, converted), () -> assertEquals(1L, converted.get(0)),
                () -> assertEquals(List.of(1, 2), MongoDBBase.toList(iterable(List.of(new Document("a", List.of(1, 2)))), List.class).get(0)));
    }

    // ---------------------------------------------------------------- per-property conversion tracking

    /**
     * Guard (a performance change, same behaviour as before this change): in a bean with a Decimal128 property, only that property's values go
     * through the BsonValue conversion; the other values are still converted by the regular bean mapping, and a Decimal128 value
     * that is no number is still rejected.
     */
    @Test
    public void beanWithDecimal128Property_otherPropertiesStillConvertedByBeanMapping() {
        final DecimalBean bean = MongoDBBase.toEntity(
                new Document("amount", 5).append("count", "7").append("total", 8).append("ids", List.of(1, 2)).append("name", 9).append("unknown", 1),
                DecimalBean.class);

        assertAll(() -> assertEquals(new Decimal128(5), bean.getAmount()), () -> assertEquals(7, bean.getCount()), () -> assertEquals(8L, bean.getTotal()),
                () -> assertEquals(List.of(1L, 2L), bean.getIds()), () -> assertEquals(Long.class, bean.getIds().get(0).getClass()),
                () -> assertEquals("9", bean.getName()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("amount", "abc"), DecimalBean.class)));
    }

    // ---------------------------------------------------------------- numbers stored for Year / ZoneOffset

    /**
     * An integral number stored for a Year is that year, and for a ZoneOffset its total seconds, as a property, list element,
     * Optional, record component, single value, toList row and codec value (failed before this change: "Conversion returned java.lang.String").
     */
    @Test
    public void integralNumbersForYearAndZoneOffset_areRead() {
        final TimeBean bean = MongoDBBase.toEntity(
                new Document("year", 2020).append("offset", 3600).append("years", List.of(2021, 2022L)).append("maybeYear", BigInteger.valueOf(2023)),
                TimeBean.class);
        final TimeRecord record = MongoDBBase.toEntity(new Document("year", (short) 1999).append("offset", -7200L), TimeRecord.class);

        assertAll(() -> assertEquals(Year.of(2020), bean.getYear()), () -> assertEquals(ZoneOffset.ofHours(1), bean.getOffset()),
                () -> assertEquals(List.of(Year.of(2021), Year.of(2022)), bean.getYears()), () -> assertEquals(Optional.of(Year.of(2023)), bean.getMaybeYear()),
                () -> assertEquals(Year.of(1999), record.year()), () -> assertEquals(ZoneOffset.ofHours(-2), record.offset()),
                () -> assertEquals(Year.of(2020), MongoDBBase.readRow(new Document("y", 2020), Year.class)),
                () -> assertEquals(List.of(Year.of(2020)), MongoDBBase.toList(iterable(List.of(new Document("y", 2020))), Year.class)),
                () -> assertEquals(Year.of(2020), decode(Year.class, new BsonInt32(2020))),
                () -> assertEquals(ZoneOffset.ofHours(2), decode(ZoneOffset.class, new BsonInt32(7200))),
                // the text form still reads
                () -> assertEquals(Year.of(2024), MongoDBBase.toEntity(new Document("year", "2024"), TimeBean.class).getYear()));
    }

    /**
     * A number out of range, a non-integral number, and a number for another written-text class are rejected with an
     * IllegalArgumentException naming the class (failed before this change with the unhelpful "Conversion returned java.lang.String").
     */
    @Test
    public void unreadableNumbersForWrittenTextClasses_areRejectedNamingTheClass() {
        final IllegalArgumentException outOfYearRange = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("year", 1_000_000_000), TimeBean.class));
        final IllegalArgumentException beyondInt = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(1L << 40, Year.class));
        final IllegalArgumentException outOfOffsetRange = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("offset", 100_000), TimeBean.class));
        final IllegalArgumentException fraction = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(2020.0, Year.class));
        final IllegalArgumentException zone = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("zone", 5), TimeBean.class));
        final IllegalArgumentException month = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("month", 5), TimeBean.class));

        assertAll(() -> assertTrue(outOfYearRange.getMessage().contains("java.time.Year"), outOfYearRange.getMessage()),
                () -> assertTrue(beyondInt.getMessage().contains("out of the range"), beyondInt.getMessage()),
                () -> assertTrue(outOfOffsetRange.getMessage().contains("java.time.ZoneOffset"), outOfOffsetRange.getMessage()),
                () -> assertTrue(fraction.getMessage().contains("integral"), fraction.getMessage()),
                () -> assertTrue(zone.getMessage().contains("java.time.ZoneId"), zone.getMessage()),
                () -> assertTrue(month.getMessage().contains("java.time.YearMonth"), month.getMessage()));
    }

    // ---------------------------------------------------------------- extractData

    /**
     * A LinkedHashSet row type with several selected columns is rejected like any Set (failed before this change, where equal values
     * collapsed and the row failed with a size mismatch, or a two-null row silently lost a column); one selected column still works.
     */
    @Test
    public void extractData_linkedHashSetRowType_rejectedForSeveralColumns() {
        final List<Object> rows = List.of(new Document("a", 1).append("b", 1));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(List.of("a", "b"), rows, LinkedHashSet.class));

        assertAll(() -> assertTrue(e.getMessage().contains("java.util.LinkedHashSet") && e.getMessage().contains("collapses equal values"), e.getMessage()),
                () -> assertArrayEquals(new Object[] { 1 }, firstRow(MongoDBBase.extractData(List.of("a"), rows, LinkedHashSet.class))),
                () -> assertArrayEquals(new Object[] { 1, 1 }, firstRow(MongoDBBase.extractData(List.of("a", "b"), rows, List.class))));
    }

    /**
     * An Object or Serializable row type holds the selected field's whole value in its cell, also an embedded document, a list
     * or an array (failed before this change: a null cell for an embedded document, "t1" for [t1], an IllegalArgumentException for
     * [t1, t2] or an array); scalars keep working.
     */
    @Test
    public void extractData_singleCellRowTypes_holdEmbeddedDocumentsAndArraysWhole() {
        final Document address = new Document("city", "x");
        final List<Object> rows = List.of(new Document("_id", 1).append("addr", address)
                .append("tags", List.of("t1", "t2"))
                .append("one", List.of("t1"))
                .append("arr", new Object[] { 1, 2 })
                .append("n", 5));

        for (final Class<?> rowType : new Class<?>[] { Object.class, Serializable.class }) {
            assertAll(rowType.getName(), () -> assertEquals(address, firstRow(MongoDBBase.extractData(List.of("addr"), rows, rowType))[0]),
                    () -> assertEquals(List.of("t1", "t2"), firstRow(MongoDBBase.extractData(List.of("tags"), rows, rowType))[0]),
                    () -> assertEquals(List.of("t1"), firstRow(MongoDBBase.extractData(List.of("one"), rows, rowType))[0]),
                    () -> assertArrayEquals(new Object[] { 1, 2 }, (Object[]) firstRow(MongoDBBase.extractData(List.of("arr"), rows, rowType))[0]),
                    () -> assertEquals(5, firstRow(MongoDBBase.extractData(List.of("n"), rows, rowType))[0]));
        }

        // without selectPropNames, the sole field of the row names the single column
        final Dataset inferred = MongoDBBase.extractData(List.of(new Document("addr", address)), Object.class);

        assertAll(() -> assertEquals(List.of("addr"), inferred.columnNames()), () -> assertEquals(address, firstRow(inferred)[0]));
    }

    /**
     * Without selectPropNames, an Object, Serializable or Iterable row type reads single-field documents into one column
     * whatever the order of scalar and container values (failed before this change when a scalar came first: "Unsupported
     * row type: java.lang.Integer"); a real scalar row type (String, Integer, Comparable) keeps the documented rule that it
     * needs a selected column, and a first row with an _id is still rejected.
     */
    @Test
    public void extractData_singleCellRowTypesWithoutSelectPropNames_independentOfValueOrder() {
        final Document nested = new Document("a", new Document("x", 1));
        final Document scalar = new Document("a", 1);

        for (final Class<?> rowType : new Class<?>[] { Object.class, Serializable.class }) {
            final Dataset scalarFirst = MongoDBBase.extractData(List.of(scalar, nested), rowType);
            final Dataset nestedFirst = MongoDBBase.extractData(List.of(nested, scalar), rowType);

            assertAll(rowType.getName(), () -> assertEquals(List.of("a"), scalarFirst.columnNames()),
                    () -> assertEquals(List.of(1, new Document("x", 1)), scalarFirst.toList(Object[].class).stream().map(r -> r[0]).toList()),
                    () -> assertEquals(List.of(new Document("x", 1), 1), nestedFirst.toList(Object[].class).stream().map(r -> r[0]).toList()));
        }

        assertAll(() -> assertEquals(List.of("a"), MongoDBBase.extractData(List.of(new Document("a", List.of(1))), Iterable.class).columnNames()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(scalar), String.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(scalar), Integer.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(scalar), Comparable.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of(new Document("_id", 1).append("a", 1)), Object.class)));
    }

    /**
     * Without selectPropNames, the first row's field is the column every Map row is read by: a later row without any field
     * gives null, and another field (also an _id) is never put into that column (failed before this change for BSON value row
     * types, where [{a: bin}, {b: bin}] gave column a holding both values): such a row is rejected, never read as a missing
     * field. An Iterable target accepts a list only; an array, a document or a scalar is rejected.
     */
    @Test
    public void extractData_withoutSelectPropNames_laterRowsAreReadByTheFirstRowsField() {
        final Binary bin1 = new Binary(new byte[] { 1 });
        final Binary bin2 = new Binary(new byte[] { 2 });

        final Dataset emptyRow = MongoDBBase.extractData(List.of(new Document("a", 1), new Document()), Object.class);
        final Dataset binaries = MongoDBBase.extractData(List.of(new Document("a", bin1), new Document(), new Document("a", bin2)), Binary.class);

        assertAll(() -> assertEquals(List.of("a"), emptyRow.columnNames()),
                () -> assertEquals(Arrays.asList(1, null), emptyRow.toList(Object[].class).stream().map(r -> r[0]).toList()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of(new Document("a", 1), new Document("b", 2)), Object.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of(new Document("a", 1), new Document("_id", 5)), Object.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of(new Document("a", bin1), new Document("b", bin2)), Binary.class)),
                () -> assertEquals(List.of("a"), binaries.columnNames()),
                () -> assertEquals(Arrays.asList(bin1, null, bin2), binaries.toList(Object[].class).stream().map(r -> r[0]).toList()),
                () -> assertEquals(List.of(1, 2), firstRow(MongoDBBase.extractData(List.of(new Document("a", List.of(1, 2))), Iterable.class))[0]),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of(new Document("a", new Object[] { 1, 2 })), Iterable.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of(new Document("a", new Document("x", 1))), Iterable.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(new Document("a", 1)), Iterable.class)));
    }

    /**
     * A dotted selected name is resolved through the embedded documents of a Document row (failed before this change, where it read the
     * row's own field of that name: always null for a projection); a field of that literal name takes precedence, and a path
     * through a missing field, a scalar or an array is null.
     */
    @Test
    public void extractData_dottedSelectPropNames_resolveThroughEmbeddedDocuments() {
        final Document row = new Document("address", new Document("city", "x").append("geo", new Document("lat", 1))).append("n", 5)
                .append("items", List.of(new Document("q", 1)))
                .append("a.b", "literal")
                .append("a", new Document("b", "nested"));
        final List<String> names = List.of("address.city", "address.geo.lat", "address.zip", "n.x", "items.q", "a.b", "missing.x");

        assertAll(
                () -> assertArrayEquals(new Object[] { "x", 1, null, null, null, "literal", null },
                        firstRow(MongoDBBase.extractData(names, List.of(row), Object[].class))),
                () -> assertEquals(List.of(Arrays.asList("x", 1, null, null, null, "literal", null)),
                        MongoDBBase.extractData(names, List.of(row), List.class).toList(List.class)),
                () -> assertEquals("x", firstRow(MongoDBBase.extractData(List.of("address.city"), List.of(row), String.class))[0]),
                () -> assertEquals(new Document("lat", 1), firstRow(MongoDBBase.extractData(List.of("address.geo"), List.of(row), Object.class))[0]),
                // a Map row type keeps each row's map, read by the Dataset by key
                () -> assertNull(firstRow(MongoDBBase.extractData(List.of("address.city"), List.of(row), Map.class))[0]));
    }

    /**
     * A duplicated selected name is rejected with the Dataset's own message for every row type, before any row is converted
     * (failed before this change for single-value row types and a non-empty result: "Cannot convert ... to Binary",
     * "Unsupported row type: Holder").
     */
    @Test
    public void extractData_duplicatedSelectPropNames_rejectedUpFrontForEveryRowType() {
        final List<Object> rows = List.of(new Document("_id", new ObjectId("65530f000000000000000001")).append("a", 1));

        for (final Class<?> rowType : new Class<?>[] { Binary.class, Holder.class, Object.class, String.class, Object[].class, Map.class, DecimalBean.class }) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("a", "a"), rows, rowType));
            final IllegalArgumentException empty = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(List.of("a", "a"), List.of(), rowType));
            // the MongoIterable overload validates the row type itself first (only a bean-like or Map class: not Object, String
            // or Object[])
            final IllegalArgumentException iterable = !(com.landawn.abacus.util.Beans.isBeanClass(rowType) || Map.class.isAssignableFrom(rowType)) ? e
                    : assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("a", "a"), iterable(rows), rowType));

            assertAll(rowType.getName(), () -> assertEquals("Duplicated column names found in: [a, a]", e.getMessage()),
                    () -> assertTrue(empty.getMessage().contains("Duplicated column names found in: [a, a]"), empty.getMessage()),
                    () -> assertEquals("Duplicated column names found in: [a, a]", iterable.getMessage()));
        }
    }

    /**
     * The MongoIterable overload rejects a duplicated selected name before it opens the cursor, so the query does not run
     * (failed before this change, where every row was fetched first: one cursor opened and read).
     */
    @Test
    public void extractData_mongoIterable_duplicatedSelectPropNames_rejectedBeforeTheCursorIsOpened() {
        final MongoIterable<Object> findIterable = mock(MongoIterable.class);
        final List<MongoIterableStubs.ListCursor<?>> opened = MongoIterableStubs.stubRows(findIterable, List.of(new Document("a", 1)));

        for (final Class<?> rowType : new Class<?>[] { Map.class, Binary.class, DecimalBean.class }) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(List.of("a", "a"), findIterable, rowType));

            assertEquals("Duplicated column names found in: [a, a]", e.getMessage(), rowType.getName());
        }

        assertEquals(0, opened.size(), "cursors opened");
        // a valid selection still reads the result
        assertEquals(List.of("a"), MongoDBBase.extractData(List.of("a"), findIterable, Map.class).columnNames());
    }

    // ---------------------------------------------------------------- legacy BSONTimestamp text of a zone whose offset changed

    private static String timestampTextWrittenIn(final String zone, final int time) {
        final TimeZone original = TimeZone.getDefault();

        try {
            TimeZone.setDefault(TimeZone.getTimeZone(zone));
            return new BSONTimestamp(time, 3).toString();
        } finally {
            TimeZone.setDefault(original);
        }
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

    /**
     * Pins the documented limitation: Europe/Istanbul's text of January 2011 as a JDK without a short name for the zone (JDK 25)
     * writes it (local time at +02:00, named "GMT+03:00" after the zone's move to +03:00) is exact when read in Istanbul, but
     * read in another zone at the literal +03:00 offset, an hour early. The text a JDK with a short name (JDK 21, "TRT") writes
     * for the same instant is exact in every zone. Both texts are spelled out here, so the test does not depend on which of
     * them the running JDK writes; the running JDK's own text is read back exactly in Istanbul.
     */
    @Test
    public void legacyBsonTimestampText_zoneWhoseOffsetChanged_exactInWritingZone_literalOffsetElsewhere() {
        final int january2011 = 1295092800; // 2011-01-15T12:00:00Z, 14:00 in Istanbul (+02:00 then)
        final String offsetNamed = "TS time:Sat Jan 15 14:00:00 GMT+03:00 2011 inc:3";
        final String shortNamed = "TS time:Sat Jan 15 14:00:00 TRT 2011 inc:3";
        final String ownText = timestampTextWrittenIn("Europe/Istanbul", january2011);

        assertAll(() -> assertTrue(ownText.startsWith("TS time:Sat Jan 15 14:00:00 ") && ownText.endsWith(" 2011 inc:3"), ownText),
                () -> assertEquals(january2011, decodeTimestampTextIn("Europe/Istanbul", ownText).getTime()),
                () -> assertEquals(january2011, decodeTimestampTextIn("Europe/Istanbul", offsetNamed).getTime()),
                () -> assertEquals(january2011, decodeTimestampTextIn("Europe/Istanbul", shortNamed).getTime()),
                () -> assertEquals(3, decodeTimestampTextIn("Europe/Istanbul", offsetNamed).getInc()),
                () -> assertEquals(3, decodeTimestampTextIn("Europe/Istanbul", shortNamed).getInc()),
                () -> assertEquals(january2011 - 3600, decodeTimestampTextIn("UTC", offsetNamed).getTime()),
                () -> assertEquals(january2011 - 3600, decodeTimestampTextIn("America/Los_Angeles", offsetNamed).getTime()),
                () -> assertEquals(january2011, decodeTimestampTextIn("UTC", shortNamed).getTime()),
                () -> assertEquals(january2011, decodeTimestampTextIn("America/Los_Angeles", shortNamed).getTime()));
    }

    /**
     * Guard: text written in a zone by the running JDK (whichever names it gives the zone) is read back exactly in that zone,
     * also for a custom GMT+hh:mm zone.
     */
    @Test
    public void legacyBsonTimestampText_readInTheWritingZone_isExact() {
        for (final String zone : new String[] { "Europe/Istanbul", "America/Los_Angeles", "Asia/Kolkata", "GMT+05:45", "UTC" }) {
            for (final int time : new int[] { 7, 1295092800, 1719792000, Integer.MAX_VALUE }) {
                final BSONTimestamp read = decodeTimestampTextIn(zone, timestampTextWrittenIn(zone, time));

                assertEquals(time, read.getTime(), zone + " " + time);
            }
        }
    }

    // ---------------------------------------------------------------- legacy {code, scope} document of a Code

    /**
     * The {code, scope} document earlier versions wrote for a CodeWithScope held by a Code value reads back as that CodeWithScope,
     * for Code and CodeWithScope (failed before this change for Code: "Cannot convert an embedded document to org.bson.types.Code"); a
     * {code} document is still a Code, and a scope that is no document is still rejected.
     */
    @Test
    public void legacyCodeWithScopeDocument_readAsCodeWithScope() {
        final BsonDocument legacy = new BsonDocument("code", new BsonString("f()")).append("scope", new BsonDocument("x", new BsonInt32(1)));
        final CodeWithScope expected = new CodeWithScope("f()", new Document("x", 1));

        assertAll(() -> assertEquals(expected, decode(Code.class, legacy)), () -> assertEquals(expected, decode(CodeWithScope.class, legacy)),
                () -> assertEquals(new Code("f()"), decode(Code.class, new BsonDocument("code", new BsonString("f()")))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> decode(Code.class, new BsonDocument("code", new BsonString("f()")).append("scope", new BsonInt32(1)))));
    }

    /**
     * The legacy {code, scope} embedded document of a Document reads as the CodeWithScope it was written from wherever the
     * target is Code or CodeWithScope: a single value, a readRow row, a bean property, a list element and an Optional (failed
     * before this change: rejected as a single value, and the scope silently dropped for a property or element). An Object
     * property keeps the document, and a {code} document is still a plain Code.
     */
    @Test
    public void legacyCodeWithScopeEmbeddedDocument_readAsCodeWithScopeForCodeTargets() {
        final Document legacy = new Document("code", "f()").append("scope", new Document("x", 1));
        final CodeWithScope expected = new CodeWithScope("f()", new Document("x", 1));
        final CodeBean bean = MongoDBBase.toEntity(new Document("code", legacy).append("codes", List.of(legacy, new Document("code", "g()")))
                .append("withScope", legacy)
                .append("maybeCode", legacy)
                .append("other", legacy), CodeBean.class);

        assertAll(() -> assertEquals(expected, MongoDBBase.convertBsonValue(legacy, Code.class)),
                () -> assertEquals(expected, MongoDBBase.convertBsonValue(legacy, CodeWithScope.class)),
                () -> assertEquals(expected, MongoDBBase.readRow(new Document("c", legacy), Code.class)), () -> assertEquals(expected, bean.getCode()),
                () -> assertEquals(expected, bean.getCodes().get(0)), () -> assertEquals(new Code("g()"), bean.getCodes().get(1)),
                () -> assertEquals(Code.class, bean.getCodes().get(1).getClass()), () -> assertEquals(expected, bean.getWithScope()),
                () -> assertEquals(Optional.of(expected), bean.getMaybeCode()), () -> assertEquals(legacy, bean.getOther()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(legacy, Binary.class)));
    }
}
