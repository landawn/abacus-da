package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldElementType;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Range;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;

import lombok.Data;

/**
 * A {@code RANGE} cell is the one cell the client does not return as text. A value wrapper with an {@code Object} element is an
 * {@code Object} target like any other, so it must hold the client's {@link Range} itself and not the {@code Range}'s debug text
 * ({@code Range{startInner=..., endInner=..., type=...}}), which is not a {@code RANGE} literal and cannot be parsed back.
 * <p>
 * A value wrapper with a declared content type ({@code Optional<T>}, {@code Nullable<T>}, {@code Holder<T>},
 * {@code java.util.Optional<T>}, also nested) is read by that content type wherever it is a bean property or the element type of
 * a collection or array bean property: the cell is decoded exactly as for a {@code T} in the same place and then wrapped. The
 * tests compare every wrapper property with the plain property of its content type read from the same cells.
 */
public class BigQueryExecutorFix20261208Test extends BigQueryExecutorTestSupport {

    private static final String LITERAL = "[2020-01-01, 2020-12-31)";
    // The form a RANGE value has inside a REPEATED value, with BigQuery's NULL for an open bound.
    private static final String OPEN_LITERAL = "[2021-01-01, NULL)";
    // What that literal parses to for a Range target: the Range has the column's range element type (see fieldOf).
    private static final Range OPEN_RANGE = Range.of(OPEN_LITERAL, FieldElementType.newBuilder().setType("DATE").build());
    private static final String TIMESTAMP_TEXT = "1.718928000123456E9";
    private static final Instant INSTANT = Instant.parse("2024-06-21T00:00:00.123456Z");

    public static class RangeWrappers {
        private Optional<Object> optionalRange;
        private Nullable<Object> nullableRange;
        private Holder<Object> holderRange;
        private java.util.Optional<Object> javaOptionalRange;
        private Optional<String> optionalText;

        public Optional<Object> getOptionalRange() {
            return optionalRange;
        }

        public void setOptionalRange(final Optional<Object> optionalRange) {
            this.optionalRange = optionalRange;
        }

        public Nullable<Object> getNullableRange() {
            return nullableRange;
        }

        public void setNullableRange(final Nullable<Object> nullableRange) {
            this.nullableRange = nullableRange;
        }

        public Holder<Object> getHolderRange() {
            return holderRange;
        }

        public void setHolderRange(final Holder<Object> holderRange) {
            this.holderRange = holderRange;
        }

        public java.util.Optional<Object> getJavaOptionalRange() {
            return javaOptionalRange;
        }

        public void setJavaOptionalRange(final java.util.Optional<Object> javaOptionalRange) {
            this.javaOptionalRange = javaOptionalRange;
        }

        public Optional<String> getOptionalText() {
            return optionalText;
        }

        public void setOptionalText(final Optional<String> optionalText) {
            this.optionalText = optionalText;
        }
    }

    // ---- The scalar matrix: one property per cell kind and content type; the property name's prefix selects the column type. ----

    @Data
    public static class PlainCells {
        private String rangeString;
        private StringBuilder rangeStringBuilder;
        private Range rangeRange;
        private Object rangeObject;
        private byte[] bytesBytes;
        private ByteBuffer bytesByteBuffer;
        private Object bytesObject;
        private Instant tsInstant;
        private java.sql.Timestamp tsSqlTimestamp;
        private java.util.Date tsUtilDate;
        private java.time.LocalDateTime tsLocalDateTime;
        private java.time.OffsetDateTime tsOffsetDateTime;
        private com.google.cloud.Timestamp tsGoogleTimestamp;
        private java.util.Calendar tsCalendar;
        private Object tsObject;
        private java.sql.Time timeSqlTime;
        private java.time.LocalTime timeLocalTime;
        private com.google.cloud.Date dateGoogleDate;
        private java.time.LocalDate dateLocalDate;
        private Long intLong;
        private String strString;
    }

    @Data
    public static class OptionalCells {
        private Optional<String> rangeString;
        private Optional<StringBuilder> rangeStringBuilder;
        private Optional<Range> rangeRange;
        private Optional<Object> rangeObject;
        private Optional<byte[]> bytesBytes;
        private Optional<ByteBuffer> bytesByteBuffer;
        private Optional<Object> bytesObject;
        private Optional<Instant> tsInstant;
        private Optional<java.sql.Timestamp> tsSqlTimestamp;
        private Optional<java.util.Date> tsUtilDate;
        private Optional<java.time.LocalDateTime> tsLocalDateTime;
        private Optional<java.time.OffsetDateTime> tsOffsetDateTime;
        private Optional<com.google.cloud.Timestamp> tsGoogleTimestamp;
        private Optional<java.util.Calendar> tsCalendar;
        private Optional<Object> tsObject;
        private Optional<java.sql.Time> timeSqlTime;
        private Optional<java.time.LocalTime> timeLocalTime;
        private Optional<com.google.cloud.Date> dateGoogleDate;
        private Optional<java.time.LocalDate> dateLocalDate;
        private Optional<Long> intLong;
        private Optional<String> strString;
    }

    @Data
    public static class NullableCells {
        private Nullable<String> rangeString;
        private Nullable<StringBuilder> rangeStringBuilder;
        private Nullable<Range> rangeRange;
        private Nullable<Object> rangeObject;
        private Nullable<byte[]> bytesBytes;
        private Nullable<ByteBuffer> bytesByteBuffer;
        private Nullable<Object> bytesObject;
        private Nullable<Instant> tsInstant;
        private Nullable<java.sql.Timestamp> tsSqlTimestamp;
        private Nullable<java.util.Date> tsUtilDate;
        private Nullable<java.time.LocalDateTime> tsLocalDateTime;
        private Nullable<java.time.OffsetDateTime> tsOffsetDateTime;
        private Nullable<com.google.cloud.Timestamp> tsGoogleTimestamp;
        private Nullable<java.util.Calendar> tsCalendar;
        private Nullable<Object> tsObject;
        private Nullable<java.sql.Time> timeSqlTime;
        private Nullable<java.time.LocalTime> timeLocalTime;
        private Nullable<com.google.cloud.Date> dateGoogleDate;
        private Nullable<java.time.LocalDate> dateLocalDate;
        private Nullable<Long> intLong;
        private Nullable<String> strString;
    }

    @Data
    public static class HolderCells {
        private Holder<String> rangeString;
        private Holder<StringBuilder> rangeStringBuilder;
        private Holder<Range> rangeRange;
        private Holder<Object> rangeObject;
        private Holder<byte[]> bytesBytes;
        private Holder<ByteBuffer> bytesByteBuffer;
        private Holder<Object> bytesObject;
        private Holder<Instant> tsInstant;
        private Holder<java.sql.Timestamp> tsSqlTimestamp;
        private Holder<java.util.Date> tsUtilDate;
        private Holder<java.time.LocalDateTime> tsLocalDateTime;
        private Holder<java.time.OffsetDateTime> tsOffsetDateTime;
        private Holder<com.google.cloud.Timestamp> tsGoogleTimestamp;
        private Holder<java.util.Calendar> tsCalendar;
        private Holder<Object> tsObject;
        private Holder<java.sql.Time> timeSqlTime;
        private Holder<java.time.LocalTime> timeLocalTime;
        private Holder<com.google.cloud.Date> dateGoogleDate;
        private Holder<java.time.LocalDate> dateLocalDate;
        private Holder<Long> intLong;
        private Holder<String> strString;
    }

    @Data
    public static class JdkOptionalCells {
        private java.util.Optional<String> rangeString;
        private java.util.Optional<StringBuilder> rangeStringBuilder;
        private java.util.Optional<Range> rangeRange;
        private java.util.Optional<Object> rangeObject;
        private java.util.Optional<byte[]> bytesBytes;
        private java.util.Optional<ByteBuffer> bytesByteBuffer;
        private java.util.Optional<Object> bytesObject;
        private java.util.Optional<Instant> tsInstant;
        private java.util.Optional<java.sql.Timestamp> tsSqlTimestamp;
        private java.util.Optional<java.util.Date> tsUtilDate;
        private java.util.Optional<java.time.LocalDateTime> tsLocalDateTime;
        private java.util.Optional<java.time.OffsetDateTime> tsOffsetDateTime;
        private java.util.Optional<com.google.cloud.Timestamp> tsGoogleTimestamp;
        private java.util.Optional<java.util.Calendar> tsCalendar;
        private java.util.Optional<Object> tsObject;
        private java.util.Optional<java.sql.Time> timeSqlTime;
        private java.util.Optional<java.time.LocalTime> timeLocalTime;
        private java.util.Optional<com.google.cloud.Date> dateGoogleDate;
        private java.util.Optional<java.time.LocalDate> dateLocalDate;
        private java.util.Optional<Long> intLong;
        private java.util.Optional<String> strString;
    }

    // A wrapper of a wrapper: the innermost content type decides.
    @Data
    public static class NestedCells {
        private Optional<Optional<String>> rangeString;
        private Nullable<Holder<Range>> rangeRange;
        private Optional<Nullable<byte[]>> bytesBytes;
        private Holder<java.util.Optional<Instant>> tsInstant;
        private java.util.Optional<Optional<java.sql.Time>> timeSqlTime;
        private Nullable<Nullable<com.google.cloud.Date>> dateGoogleDate;
        private Optional<Holder<Long>> intLong;
    }

    public record NestedRecord(Optional<Optional<String>> rangeString, Nullable<Holder<Range>> rangeRange, Optional<Nullable<byte[]>> bytesBytes,
            Holder<java.util.Optional<Instant>> tsInstant, java.util.Optional<Optional<java.sql.Time>> timeSqlTime,
            Nullable<Nullable<com.google.cloud.Date>> dateGoogleDate, Optional<Holder<Long>> intLong) {
    }

    // An immutable bean collects its values as constructor arguments.
    public record CellsRecord(Optional<String> rangeString, Holder<StringBuilder> rangeStringBuilder, Nullable<byte[]> bytesBytes,
            java.util.Optional<ByteBuffer> bytesByteBuffer, Optional<Instant> tsInstant, Holder<java.sql.Timestamp> tsSqlTimestamp,
            Nullable<com.google.cloud.Timestamp> tsGoogleTimestamp, java.util.Optional<java.sql.Time> timeSqlTime,
            Optional<com.google.cloud.Date> dateGoogleDate, Holder<Long> intLong, Nullable<Object> tsObject) {
    }

    // A STRUCT bean property and REPEATED STRUCT bean elements of a cells bean (a type variable bound by the subclasses).
    @Data
    public static class Outer<T> {
        private T inner;
        private List<T> inners;
    }

    public static class PlainOuter extends Outer<PlainCells> {
    }

    public static class OptionalOuter extends Outer<OptionalCells> {
    }

    public static class NullableOuter extends Outer<NullableCells> {
    }

    public static class HolderOuter extends Outer<HolderCells> {
    }

    public static class JdkOptionalOuter extends Outer<JdkOptionalCells> {
    }

    // One property of the type the subclass binds: a type-variable property, stored in an erased Object field.
    public static class Slot<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    // @formatter:off
    public static class InstantList extends Slot<List<Instant>> { }
    public static class OptionalInstantList extends Slot<List<Optional<Instant>>> { }
    public static class HolderInstantList extends Slot<List<Holder<Instant>>> { }
    public static class NullableInstantList extends Slot<List<Nullable<Instant>>> { }
    public static class OptionalInstantArray extends Slot<Optional<Instant>[]> { }
    public static class OptionalOfInstantList extends Slot<Optional<List<Instant>>> { }
    public static class HolderOfInstantArray extends Slot<Holder<Instant[]>> { }
    public static class NullableOfJdkOptionalInstantList extends Slot<Nullable<List<java.util.Optional<Instant>>>> { }
    public static class JdkOptionalOfNullableInstantList extends Slot<java.util.Optional<List<Nullable<Instant>>>> { }
    public static class OptionalOfOptionalInstantList extends Slot<List<Optional<Optional<Instant>>>> { }
    public static class SqlTimestampList extends Slot<List<java.sql.Timestamp>> { }
    public static class OptionalSqlTimestampList extends Slot<List<Optional<java.sql.Timestamp>>> { }
    public static class BytesList extends Slot<List<byte[]>> { }
    public static class NullableBytesList extends Slot<List<Nullable<byte[]>>> { }
    public static class HolderOfBytesArray extends Slot<Holder<byte[][]>> { }
    public static class ByteBufferList extends Slot<List<ByteBuffer>> { }
    public static class OptionalOfByteBufferList extends Slot<Optional<List<ByteBuffer>>> { }
    public static class RangeList extends Slot<List<Range>> { }
    public static class OptionalRangeList extends Slot<List<Optional<Range>>> { }
    public static class OptionalOfRangeArray extends Slot<Optional<Range[]>> { }
    public static class StringList extends Slot<List<String>> { }
    public static class HolderStringList extends Slot<List<Holder<String>>> { }
    public static class JdkOptionalOfStringArray extends Slot<java.util.Optional<String[]>> { }
    public static class StringBuilderList extends Slot<List<StringBuilder>> { }
    public static class OptionalStringBuilderList extends Slot<List<Optional<StringBuilder>>> { }
    public static class SqlTimeList extends Slot<List<java.sql.Time>> { }
    public static class JdkOptionalSqlTimeList extends Slot<List<java.util.Optional<java.sql.Time>>> { }
    public static class NullableOfSqlTimeList extends Slot<Nullable<List<java.sql.Time>>> { }
    public static class GoogleDateList extends Slot<List<com.google.cloud.Date>> { }
    public static class OptionalGoogleDateList extends Slot<List<Optional<com.google.cloud.Date>>> { }
    public static class NullableOfGoogleDateArray extends Slot<Nullable<com.google.cloud.Date[]>> { }
    public static class LongList extends Slot<List<Long>> { }
    public static class OptionalLongList extends Slot<List<Optional<Long>>> { }
    public static class OptionalOfLongList extends Slot<Optional<List<Long>>> { }
    // @formatter:on

    // Directly declared (not erased) container properties, mutable and immutable.
    @Data
    public static class RepeatedWrappers {
        private List<Optional<Instant>> stamps;
        private Optional<List<Instant>> stampList;
        private Holder<byte[]>[] blobs;
        private Nullable<byte[][]> blobArray;
    }

    public record RepeatedRecord(List<Optional<Instant>> stamps, Optional<List<Instant>> stampList, Holder<byte[]>[] blobs, Nullable<byte[][]> blobArray) {
    }

    @Data
    public static class Box<T> {
        private T item;
    }

    @Data
    public static class StructWrappers {
        private Optional<Visit> visit;
        private Optional<Box<Instant>> box;
        private Nullable<Map<String, Long>> counts;
        private Holder<List<Long>> numbers;
        private java.util.Optional<Long[]> array;
        private Optional<FieldValueList> raw;
        private Optional<Long> single;
        private Optional<Optional<Visit>> nested;
    }

    public record StructRecord(Optional<Visit> visit, Optional<Box<Instant>> box, Nullable<Map<String, Long>> counts, Holder<List<Long>> numbers) {
    }

    @Data
    public static class StructElements {
        private List<Optional<Visit>> visits;
        private Optional<List<Visit>> visitList;
        private Holder<Visit[]> visitArray;
        private Nullable<List<java.util.Optional<Box<Instant>>>> boxes;
    }

    @Data
    public static class ObjectWrappers {
        private Optional<Object> any;
    }

    private static Field rangeField(final String name) {
        return Field.newBuilder(name, StandardSQLTypeName.RANGE).setRangeElementType(FieldElementType.newBuilder().setType("DATE").build()).build();
    }

    private static FieldValue rangeCell() {
        return FieldValue.of(FieldValue.Attribute.RANGE, Range.of(LITERAL));
    }

    private void stubRows(final FieldList fields, final FieldValueList row) {
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.iterateAll()).thenReturn(List.of(row));
        when(mockTableResult.getValues()).thenReturn(List.of(row));
    }

    private static TableResult result(final FieldList fields, final FieldValueList... rows) {
        final TableResult result = mock(TableResult.class);
        when(result.getNumDmlAffectedRows()).thenReturn(null);
        when(result.getSchema()).thenReturn(Schema.of(fields));
        when(result.getTotalRows()).thenReturn((long) rows.length);
        when(result.iterateAll()).thenReturn(Arrays.asList(rows));
        when(result.getValues()).thenReturn(Arrays.asList(rows));
        return result;
    }

    private static FieldValue nullCell() {
        return FieldValue.of(FieldValue.Attribute.PRIMITIVE, null);
    }

    private static StandardSQLTypeName sqlTypeOf(final String name) {
        return name.startsWith("range") ? StandardSQLTypeName.RANGE
                : name.startsWith("bytes") ? StandardSQLTypeName.BYTES
                        : name.startsWith("ts") ? StandardSQLTypeName.TIMESTAMP
                                : name.startsWith("time") ? StandardSQLTypeName.TIME
                                        : name.startsWith("date") ? StandardSQLTypeName.DATE
                                                : name.startsWith("int") ? StandardSQLTypeName.INT64 : StandardSQLTypeName.STRING;
    }

    // The column of a matrix property, typed by the property name's prefix.
    private static Field fieldOf(final String name, final boolean repeated) {
        final Field.Builder builder = Field.newBuilder(name, sqlTypeOf(name));

        if (name.startsWith("range")) {
            builder.setRangeElementType(FieldElementType.newBuilder().setType("DATE").build());
        }

        return repeated ? builder.setMode(Field.Mode.REPEATED).build() : builder.build();
    }

    // The cell of a matrix column as the client returns it: text, except a top-level RANGE cell (a Range); inside a REPEATED
    // value a RANGE is its literal text.
    private static FieldValue cellOf(final String name, final boolean insideRepeated) {
        return name.startsWith("range") ? (insideRepeated ? verifyCell(OPEN_LITERAL) : rangeCell())
                : verifyCell(name.startsWith("bytes") ? "AQID"
                        : name.startsWith("ts") ? TIMESTAMP_TEXT
                                : name.startsWith("time") ? "12:34:56.789" : name.startsWith("date") ? "2024-06-21" : name.startsWith("int") ? "42" : "txt");
    }

    private static FieldList matrixFields(final List<PropInfo> props) {
        final List<Field> fields = new ArrayList<>();

        for (final PropInfo prop : props) {
            fields.add(fieldOf(prop.name, false));
        }

        return FieldList.of(fields);
    }

    private static List<FieldValue> matrixCells(final List<PropInfo> props, final boolean insideRepeated) {
        final List<FieldValue> cells = new ArrayList<>();

        for (final PropInfo prop : props) {
            cells.add(cellOf(prop.name, insideRepeated));
        }

        return cells;
    }

    private static boolean isWrapper(final Object value) {
        return value instanceof Optional || value instanceof Nullable || value instanceof Holder || value instanceof java.util.Optional;
    }

    // The content of one wrapper; null for an empty one.
    private static Object contentOf(final Object wrapper) {
        return wrapper instanceof final Optional<?> optional ? optional.orElseNull()
                : wrapper instanceof final Nullable<?> nullable ? nullable.orElseNull()
                        : wrapper instanceof final Holder<?> holder ? holder.value() : ((java.util.Optional<?>) wrapper).orElse(null);
    }

    // The value without any wrapper around it or around its elements, in a form that compares by content: a byte[] as hex text, a
    // StringBuilder as its text, an array or collection as a List.
    private static Object strip(final Object value) {
        if (value != null && isWrapper(value)) {
            return strip(contentOf(value));
        } else if (value instanceof final byte[] bytes) {
            return "bytes:" + HexFormat.of().formatHex(bytes);
        } else if (value instanceof StringBuilder) {
            return "StringBuilder:" + value;
        } else if (value instanceof final Object[] array) {
            return strip(Arrays.asList(array));
        } else if (value instanceof final Collection<?> collection && !(value instanceof FieldValueList)) {
            final List<Object> list = new ArrayList<>();

            for (final Object element : collection) {
                list.add(strip(element));
            }

            return list;
        }

        return value;
    }

    // A wrapper property must hold, in exactly one wrapper of its class, a value of the class and content the plain property has.
    private static void assertWraps(final Class<?> wrapperClass, final Object expected, final Object actual, final String label) {
        assertNotNull(expected, label);
        assertNotNull(actual, label);
        assertSame(wrapperClass, actual.getClass(), label);

        final Object content = contentOf(actual);

        assertNotNull(content, label);
        assertSame(expected.getClass(), content.getClass(), label);
        assertEquals(strip(expected), strip(content), label);
    }

    private static void assertEmptyWrapper(final Class<?> wrapperClass, final Object actual, final String label) {
        assertNotNull(actual, label);
        assertSame(wrapperClass, actual.getClass(), label);
        assertNull(contentOf(actual), label);

        if (actual instanceof final Nullable<?> nullable) {
            assertTrue(nullable.isEmpty(), label);
        }
    }

    // Reads one cell of the column type of field into the value property of a slot class.
    private static <T> T read(final Class<? extends Slot<T>> slotClass, final Field field, final FieldValue cell) {
        final FieldList fields = FieldList.of(field.toBuilder().setName("value").build());
        final FieldValueList row = FieldValueList.of(List.of(cell), fields);
        final T value = BigQueryExecutor.toEntity(fields, row, slotClass).getValue();
        final String label = slotClass.getSimpleName();

        // The same value through the row mapper (second row: the reused plan) and in the bean-class Dataset.
        assertEquals(strip(value), strip(BigQueryExecutor.toList(result(fields, row, row), slotClass).get(1).getValue()), label);
        final Object cellValue = BigQueryExecutor.extractData(result(fields, row), slotClass).getColumn("value").get(0);
        assertEquals(strip(value), strip(cellValue), label);
        assertSame(value == null ? null : value.getClass(), cellValue == null ? null : cellValue.getClass(), label);

        return value;
    }

    private static FieldValue repeatedOf(final String kind, final int count) {
        final FieldValue[] elements = new FieldValue[count];
        Arrays.fill(elements, cellOf(kind, true));
        return fixBqRepeated(elements);
    }

    @Test
    public void rangeCellIntoObjectWrapperPropertiesKeepsTheRange() {
        final FieldList fields = FieldList.of(rangeField("optional_range"), rangeField("nullable_range"), rangeField("holder_range"),
                rangeField("java_optional_range"), rangeField("optional_text"));
        stubRows(fields, FieldValueList.of(List.of(rangeCell(), rangeCell(), rangeCell(), rangeCell(), rangeCell()), fields));

        final RangeWrappers bean = BigQueryExecutor.toList(mockTableResult, RangeWrappers.class).get(0);

        assertEquals(Range.of(LITERAL), assertInstanceOf(Range.class, bean.getOptionalRange().orElseThrow()));
        assertEquals(Range.of(LITERAL), assertInstanceOf(Range.class, bean.getNullableRange().orElseThrow()));
        assertEquals(Range.of(LITERAL), assertInstanceOf(Range.class, bean.getHolderRange().value()));
        assertEquals(Range.of(LITERAL), assertInstanceOf(Range.class, bean.getJavaOptionalRange().orElseThrow()));
        // A text element still receives the RANGE literal, exactly as a plain String property does.
        assertEquals(LITERAL, bean.getOptionalText().orElseThrow());
    }

    @Test
    public void rangeCellIntoRawWrapperRowClassKeepsTheRange() {
        final FieldList fields = FieldList.of(rangeField("r"));
        stubRows(fields, FieldValueList.of(List.of(rangeCell()), fields));

        assertEquals(Range.of(LITERAL),
                assertInstanceOf(Range.class, ((Optional<?>) BigQueryExecutor.toList(mockTableResult, Optional.class).get(0)).orElseThrow()));
        assertEquals(Range.of(LITERAL),
                assertInstanceOf(Range.class, ((Nullable<?>) BigQueryExecutor.toList(mockTableResult, Nullable.class).get(0)).orElseThrow()));
        assertEquals(Range.of(LITERAL), assertInstanceOf(Range.class, ((Holder<?>) BigQueryExecutor.toList(mockTableResult, Holder.class).get(0)).value()));
        assertEquals(Range.of(LITERAL), assertInstanceOf(Range.class,
                ((java.util.Optional<?>) BigQueryExecutor.toList(mockTableResult, java.util.Optional.class).get(0)).orElseThrow()));
    }

    /**
     * Every scalar cell kind read into every wrapper kind, as a bean property (single row, row mapper with its reused plan, and
     * the bean-class Dataset): the wrapper holds what the plain property of its content type holds. The earlier code decoded
     * for the wrapper class, i.e. nothing, and converted the raw cell: a RANGE cell's debug text for a text content, a
     * NumberFormatException for {@code Optional<byte[]>}, an empty buffer for {@code Optional<ByteBuffer>}, a parse failure for
     * every date/time content of a TIMESTAMP cell and for {@code java.sql.Time} of a TIME cell, and the cell text as the
     * content of an {@code Optional<com.google.cloud.Timestamp>} / {@code Optional<com.google.cloud.Date>}.
     */
    @Test
    public void scalarCellIntoWrapperPropertyIsDecodedForTheContentType() {
        final List<PropInfo> props = ParserUtil.getBeanInfo(PlainCells.class).propInfoList;
        final FieldList fields = matrixFields(props);
        final FieldValueList row = FieldValueList.of(matrixCells(props, false), fields);
        final List<FieldValue> nulls = new ArrayList<>();
        props.forEach(prop -> nulls.add(nullCell()));
        final FieldValueList nullRow = FieldValueList.of(nulls, fields);

        // The oracle: the plain properties hold the decoded values.
        final PlainCells plain = BigQueryExecutor.toEntity(fields, row, PlainCells.class);
        assertEquals(LITERAL, plain.getRangeString());
        assertEquals(LITERAL, plain.getRangeStringBuilder().toString());
        assertEquals(Range.of(LITERAL), plain.getRangeRange());
        assertEquals(Range.of(LITERAL), plain.getRangeObject());
        assertArrayEquals(new byte[] { 1, 2, 3 }, plain.getBytesBytes());
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, 3 }), plain.getBytesByteBuffer());
        assertEquals("AQID", plain.getBytesObject());
        assertEquals(INSTANT, plain.getTsInstant());
        assertEquals(INSTANT, plain.getTsSqlTimestamp().toInstant());
        assertEquals(INSTANT.toEpochMilli(), plain.getTsUtilDate().getTime());
        assertEquals(INSTANT, plain.getTsLocalDateTime().atZone(java.time.ZoneId.systemDefault()).toInstant());
        assertEquals(INSTANT, plain.getTsOffsetDateTime().toInstant());
        assertEquals(com.google.cloud.Timestamp.ofTimeMicroseconds(1_718_928_000_123_456L), plain.getTsGoogleTimestamp());
        assertEquals(INSTANT.toEpochMilli(), plain.getTsCalendar().getTimeInMillis());
        assertEquals(TIMESTAMP_TEXT, plain.getTsObject());
        assertEquals(java.time.LocalTime.parse("12:34:56.789"), plain.getTimeSqlTime().toLocalTime().plusNanos(789_000_000));
        assertEquals(java.time.LocalTime.parse("12:34:56.789"), plain.getTimeLocalTime());
        assertEquals(com.google.cloud.Date.fromYearMonthDay(2024, 6, 21), plain.getDateGoogleDate());
        assertEquals(java.time.LocalDate.of(2024, 6, 21), plain.getDateLocalDate());
        assertEquals(42L, plain.getIntLong());
        assertEquals("txt", plain.getStrString());

        final Map<Class<?>, Class<?>> wrapperBeans = Map.of(OptionalCells.class, Optional.class, NullableCells.class, Nullable.class, HolderCells.class,
                Holder.class, JdkOptionalCells.class, java.util.Optional.class);

        for (final Map.Entry<Class<?>, Class<?>> entry : wrapperBeans.entrySet()) {
            final Class<?> beanClass = entry.getKey();
            final Class<?> wrapperClass = entry.getValue();
            final BeanInfo beanInfo = ParserUtil.getBeanInfo(beanClass);
            final Object entity = BigQueryExecutor.toEntity(fields, row, beanClass);
            final List<?> rows = BigQueryExecutor.toList(result(fields, row, nullRow, row), beanClass);
            final Dataset dataset = BigQueryExecutor.extractData(result(fields, row, nullRow), beanClass);

            for (final PropInfo plainProp : props) {
                final String label = beanClass.getSimpleName() + "." + plainProp.name;
                final Object expected = plainProp.getPropValue(plain);
                final PropInfo prop = beanInfo.getPropInfo(plainProp.name);

                assertWraps(wrapperClass, expected, prop.getPropValue(entity), label);
                assertWraps(wrapperClass, expected, prop.getPropValue(rows.get(0)), label);
                assertWraps(wrapperClass, expected, prop.getPropValue(rows.get(2)), label);
                assertWraps(wrapperClass, expected, dataset.getColumn(plainProp.name).get(0), label);

                // A NULL cell: the wrapper's empty value in a bean, a null cell in the Dataset.
                assertEmptyWrapper(wrapperClass, prop.getPropValue(rows.get(1)), label);
                assertNull(dataset.getColumn(plainProp.name).get(1), label);
            }
        }
    }

    /** The same cells for an immutable bean (constructor arguments) and for wrappers of wrappers, where the innermost content type decides. */
    @Test
    public void scalarCellIntoRecordAndNestedWrapperIsDecodedForTheContentType() {
        final List<PropInfo> recordProps = ParserUtil.getBeanInfo(CellsRecord.class).propInfoList;
        final FieldList recordFields = matrixFields(recordProps);
        final FieldValueList recordRow = FieldValueList.of(matrixCells(recordProps, false), recordFields);

        for (final CellsRecord cells : List.of(BigQueryExecutor.toEntity(recordFields, recordRow, CellsRecord.class),
                BigQueryExecutor.toList(result(recordFields, recordRow, recordRow), CellsRecord.class).get(1))) {
            assertEquals(LITERAL, cells.rangeString().get());
            assertEquals(LITERAL, assertInstanceOf(StringBuilder.class, cells.rangeStringBuilder().value()).toString());
            assertArrayEquals(new byte[] { 1, 2, 3 }, cells.bytesBytes().get());
            assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, 3 }), cells.bytesByteBuffer().get());
            assertEquals(INSTANT, cells.tsInstant().get());
            assertEquals(INSTANT, cells.tsSqlTimestamp().value().toInstant());
            assertEquals(com.google.cloud.Timestamp.ofTimeMicroseconds(1_718_928_000_123_456L), cells.tsGoogleTimestamp().get());
            assertEquals(java.time.LocalTime.parse("12:34:56"), cells.timeSqlTime().get().toLocalTime());
            assertEquals(com.google.cloud.Date.fromYearMonthDay(2024, 6, 21), cells.dateGoogleDate().get());
            assertEquals(42L, cells.intLong().value());
            // Object content: the cell text, as for an Object property.
            assertEquals(TIMESTAMP_TEXT, cells.tsObject().get());
        }

        final List<PropInfo> nestedProps = ParserUtil.getBeanInfo(NestedCells.class).propInfoList;
        final FieldList nestedFields = matrixFields(nestedProps);
        final FieldValueList nestedRow = FieldValueList.of(matrixCells(nestedProps, false), nestedFields);
        final NestedCells nested = BigQueryExecutor.toEntity(nestedFields, nestedRow, NestedCells.class);
        final NestedRecord nestedRecord = BigQueryExecutor.toList(result(nestedFields, nestedRow), NestedRecord.class).get(0);
        final Dataset dataset = BigQueryExecutor.extractData(result(nestedFields, nestedRow), NestedCells.class);

        assertEquals(Optional.of(Optional.of(LITERAL)), nested.getRangeString());
        assertEquals(Optional.of(Optional.of(LITERAL)), nestedRecord.rangeString());
        assertEquals(Optional.of(Optional.of(LITERAL)), dataset.getColumn("rangeString").get(0));

        for (final Nullable<Holder<Range>> range : List.of(nested.getRangeRange(), nestedRecord.rangeRange())) {
            assertEquals(Range.of(LITERAL), assertInstanceOf(Range.class, range.get().value()));
        }

        for (final Optional<Nullable<byte[]>> bytes : List.of(nested.getBytesBytes(), nestedRecord.bytesBytes())) {
            assertArrayEquals(new byte[] { 1, 2, 3 }, bytes.get().get());
        }

        for (final Holder<java.util.Optional<Instant>> stamp : List.of(nested.getTsInstant(), nestedRecord.tsInstant())) {
            assertEquals(INSTANT, stamp.value().get());
        }

        assertEquals(INSTANT, ((java.util.Optional<?>) ((Holder<?>) dataset.getColumn("tsInstant").get(0)).value()).get());

        for (final java.util.Optional<Optional<java.sql.Time>> time : List.of(nested.getTimeSqlTime(), nestedRecord.timeSqlTime())) {
            assertEquals(java.time.LocalTime.parse("12:34:56"), time.get().get().toLocalTime());
        }

        for (final Nullable<Nullable<com.google.cloud.Date>> date : List.of(nested.getDateGoogleDate(), nestedRecord.dateGoogleDate())) {
            assertEquals(com.google.cloud.Date.fromYearMonthDay(2024, 6, 21), date.get().get());
        }

        for (final Optional<Holder<Long>> number : List.of(nested.getIntLong(), nestedRecord.intLong())) {
            assertEquals(42L, number.get().value());
        }
    }

    /**
     * The wrapper properties of a STRUCT bean property, of REPEATED STRUCT bean elements (where a RANGE is its literal text, with
     * {@code NULL} for an open bound) and of a dotted-path column, in the mapped bean and in the bean-class Dataset.
     */
    @Test
    public void wrapperPropertyOfNestedStructBeanIsDecodedForTheContentType() {
        final List<PropInfo> props = ParserUtil.getBeanInfo(PlainCells.class).propInfoList;
        final FieldList subFields = matrixFields(props);
        final FieldList fields = FieldList.of(Field.newBuilder("inner", StandardSQLTypeName.STRUCT, subFields).build(),
                verifyRepeatedStruct("inners", subFields));
        final FieldValue struct = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(matrixCells(props, false), subFields));
        // As the client decodes them, the STRUCT elements of a REPEATED value carry no schema.
        final FieldValue element = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(matrixCells(props, true)));
        final FieldValueList row = FieldValueList.of(List.of(struct, fixBqRepeated(element, element)), fields);

        final PlainOuter plain = BigQueryExecutor.toEntity(fields, row, PlainOuter.class);
        final PlainCells plainInner = plain.getInner();
        final PlainCells plainElement = plain.getInners().get(1);
        assertEquals(LITERAL, plainInner.getRangeString());
        assertEquals("[2021-01-01, UNBOUNDED)", plainElement.getRangeString());
        assertEquals(OPEN_RANGE, plainElement.getRangeRange());
        assertEquals(INSTANT, plainElement.getTsInstant());

        final Map<Class<? extends Outer<?>>, Class<?>> outers = Map.of(OptionalOuter.class, Optional.class, NullableOuter.class, Nullable.class,
                HolderOuter.class, Holder.class, JdkOptionalOuter.class, java.util.Optional.class);

        for (final Map.Entry<Class<? extends Outer<?>>, Class<?>> entry : outers.entrySet()) {
            final Class<? extends Outer<?>> outerClass = entry.getKey();
            final Class<?> wrapperClass = entry.getValue();
            final Outer<?> outer = BigQueryExecutor.toList(result(fields, row, row), outerClass).get(1);
            final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), outerClass);
            final Object inner = outer.getInner();
            final Object lastElement = outer.getInners().get(1);
            final BeanInfo beanInfo = ParserUtil.getBeanInfo(inner.getClass());

            assertEquals(2, outer.getInners().size());

            for (final PropInfo plainProp : props) {
                final String label = outerClass.getSimpleName() + "." + plainProp.name;
                final PropInfo prop = beanInfo.getPropInfo(plainProp.name);

                assertWraps(wrapperClass, plainProp.getPropValue(plainInner), prop.getPropValue(inner), label);
                assertWraps(wrapperClass, plainProp.getPropValue(plainElement), prop.getPropValue(lastElement), label);
                assertWraps(wrapperClass, plainProp.getPropValue(plainInner), prop.getPropValue(dataset.getColumn("inner").get(0)), label);
                assertWraps(wrapperClass, plainProp.getPropValue(plainElement), prop.getPropValue(((List<?>) dataset.getColumn("inners").get(0)).get(0)),
                        label);
            }
        }

        // A dotted-path column writes the wrapper property of the nested bean.
        final FieldList dotted = FieldList.of(Field.of("inner.tsInstant", StandardSQLTypeName.TIMESTAMP),
                Field.of("inner.bytesBytes", StandardSQLTypeName.BYTES), rangeField("inner.rangeString"));
        final FieldValueList dottedRow = FieldValueList.of(List.of(verifyCell(TIMESTAMP_TEXT), verifyCell("AQID"), rangeCell()), dotted);
        final HolderCells dottedInner = BigQueryExecutor.toEntity(dotted, dottedRow, HolderOuter.class).getInner();
        assertEquals(INSTANT, dottedInner.getTsInstant().value());
        assertArrayEquals(new byte[] { 1, 2, 3 }, dottedInner.getBytesBytes().value());
        assertEquals(LITERAL, dottedInner.getRangeString().value());
        final Dataset dottedData = BigQueryExecutor.extractData(result(dotted, dottedRow), HolderOuter.class);
        assertEquals(Holder.of(INSTANT), dottedData.getColumn("inner.tsInstant").get(0));
        assertEquals(Holder.of(LITERAL), dottedData.getColumn("inner.rangeString").get(0));
    }

    /**
     * A REPEATED column read into a container of wrappers ({@code List<Optional<T>>}, {@code Optional<T>[]}) or a wrapper of a
     * container ({@code Optional<List<T>>}, {@code Holder<T[]>}), also both at once: the elements are decoded as for the plain
     * {@code List<T>} property. The earlier code sent the whole value to the wrapper's JSON codec, with the raw element text.
     */
    @Test
    public void repeatedCellIntoWrapperContainersIsDecodedForTheContentType() {
        final Field stamps = fieldOf("ts", true);
        final FieldValue twoStamps = repeatedOf("ts", 2);
        final List<Instant> plainStamps = read(InstantList.class, stamps, twoStamps);
        assertEquals(List.of(INSTANT, INSTANT), plainStamps);

        assertEquals(List.of(Optional.of(INSTANT), Optional.of(INSTANT)), read(OptionalInstantList.class, stamps, twoStamps));
        assertEquals(List.of(Holder.of(INSTANT), Holder.of(INSTANT)), read(HolderInstantList.class, stamps, twoStamps));
        assertEquals(List.of(Nullable.of(INSTANT), Nullable.of(INSTANT)), read(NullableInstantList.class, stamps, twoStamps));
        final Optional<Instant>[] stampArray = read(OptionalInstantArray.class, stamps, twoStamps);
        assertSame(Optional[].class, stampArray.getClass());
        assertEquals(List.of(Optional.of(INSTANT), Optional.of(INSTANT)), Arrays.asList(stampArray));
        assertEquals(Optional.of(plainStamps), read(OptionalOfInstantList.class, stamps, twoStamps));
        assertArrayEquals(new Instant[] { INSTANT, INSTANT }, read(HolderOfInstantArray.class, stamps, twoStamps).value());
        assertEquals(Nullable.of(List.of(java.util.Optional.of(INSTANT), java.util.Optional.of(INSTANT))),
                read(NullableOfJdkOptionalInstantList.class, stamps, twoStamps));
        assertEquals(java.util.Optional.of(List.of(Nullable.of(INSTANT), Nullable.of(INSTANT))),
                read(JdkOptionalOfNullableInstantList.class, stamps, twoStamps));
        assertEquals(List.of(Optional.of(Optional.of(INSTANT)), Optional.of(Optional.of(INSTANT))),
                read(OptionalOfOptionalInstantList.class, stamps, twoStamps));
        assertEquals(strip(read(SqlTimestampList.class, stamps, twoStamps)), strip(read(OptionalSqlTimestampList.class, stamps, twoStamps)));
        assertInstanceOf(java.sql.Timestamp.class, read(OptionalSqlTimestampList.class, stamps, twoStamps).get(0).get());

        final Field blobs = fieldOf("bytes", true);
        final FieldValue twoBlobs = repeatedOf("bytes", 2);
        assertEquals(List.of("bytes:010203", "bytes:010203"), strip(read(BytesList.class, blobs, twoBlobs)));
        final List<Nullable<byte[]>> nullableBlobs = read(NullableBytesList.class, blobs, twoBlobs);
        assertEquals(2, nullableBlobs.size());
        assertArrayEquals(new byte[] { 1, 2, 3 }, nullableBlobs.get(1).get());
        assertArrayEquals(new byte[][] { { 1, 2, 3 }, { 1, 2, 3 } }, read(HolderOfBytesArray.class, blobs, twoBlobs).value());
        assertEquals(Optional.of(read(ByteBufferList.class, blobs, twoBlobs)), read(OptionalOfByteBufferList.class, blobs, twoBlobs));
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, 3 }), read(OptionalOfByteBufferList.class, blobs, twoBlobs).get().get(0));

        // RANGE elements are their literal text: parsed for a Range content, normalized for a text content.
        final Field ranges = fieldOf("range", true);
        final FieldValue twoRanges = repeatedOf("range", 2);
        final List<Range> plainRanges = read(RangeList.class, ranges, twoRanges);
        assertEquals(OPEN_RANGE, plainRanges.get(0));
        assertEquals(List.of(Optional.of(plainRanges.get(0)), Optional.of(plainRanges.get(1))), read(OptionalRangeList.class, ranges, twoRanges));
        assertArrayEquals(plainRanges.toArray(new Range[0]), read(OptionalOfRangeArray.class, ranges, twoRanges).get());
        final List<String> plainLiterals = read(StringList.class, ranges, twoRanges);
        assertEquals(List.of("[2021-01-01, UNBOUNDED)", "[2021-01-01, UNBOUNDED)"), plainLiterals);
        assertEquals(List.of(Holder.of(plainLiterals.get(0)), Holder.of(plainLiterals.get(1))), read(HolderStringList.class, ranges, twoRanges));
        assertArrayEquals(plainLiterals.toArray(new String[0]), read(JdkOptionalOfStringArray.class, ranges, twoRanges).get());
        final List<Optional<StringBuilder>> builders = read(OptionalStringBuilderList.class, ranges, twoRanges);
        assertEquals(strip(read(StringBuilderList.class, ranges, twoRanges)), strip(builders));
        assertEquals(plainLiterals.get(0), assertInstanceOf(StringBuilder.class, builders.get(0).get()).toString());

        final Field times = fieldOf("time", true);
        final FieldValue twoTimes = repeatedOf("time", 2);
        final List<java.sql.Time> plainTimes = read(SqlTimeList.class, times, twoTimes);
        assertEquals(java.time.LocalTime.parse("12:34:56"), plainTimes.get(0).toLocalTime());
        assertEquals(List.of(java.util.Optional.of(plainTimes.get(0)), java.util.Optional.of(plainTimes.get(1))),
                read(JdkOptionalSqlTimeList.class, times, twoTimes));
        assertEquals(Nullable.of(plainTimes), read(NullableOfSqlTimeList.class, times, twoTimes));

        final Field dates = fieldOf("date", true);
        final FieldValue twoDates = repeatedOf("date", 2);
        final com.google.cloud.Date date = com.google.cloud.Date.fromYearMonthDay(2024, 6, 21);
        assertEquals(List.of(date, date), read(GoogleDateList.class, dates, twoDates));
        assertEquals(List.of(Optional.of(date), Optional.of(date)), read(OptionalGoogleDateList.class, dates, twoDates));
        assertArrayEquals(new com.google.cloud.Date[] { date, date }, read(NullableOfGoogleDateArray.class, dates, twoDates).get());

        // Elements that need no native decoding are read as before, by the wrapper's own codec.
        final Field numbers = fieldOf("int", true);
        final FieldValue twoNumbers = repeatedOf("int", 2);
        assertEquals(List.of(42L, 42L), read(LongList.class, numbers, twoNumbers));
        assertEquals(List.of(Optional.of(42L), Optional.of(42L)), read(OptionalLongList.class, numbers, twoNumbers));
        assertEquals(Optional.of(List.of(42L, 42L)), read(OptionalOfLongList.class, numbers, twoNumbers));

        // An empty REPEATED value is an empty container, in its wrapper.
        assertEquals(List.of(), read(OptionalInstantList.class, stamps, fixBqRepeated()));
        assertEquals(Optional.of(List.of()), read(OptionalOfInstantList.class, stamps, fixBqRepeated()));
        assertEquals(0, read(HolderOfInstantArray.class, stamps, fixBqRepeated()).value().length);

        // A NULL element (BigQuery itself returns none) is what the wrapper's codec gives it, as for the undecoded element types.
        final FieldValue withNull = fixBqRepeated(cellOf("ts", true), nullCell());
        final FieldValue numberWithNull = fixBqRepeated(cellOf("int", true), nullCell());
        assertEquals(Arrays.asList(Optional.of(INSTANT), Optional.empty()), read(OptionalInstantList.class, stamps, withNull));
        assertEquals(Arrays.asList(Optional.of(42L), Optional.empty()), read(OptionalLongList.class, numbers, numberWithNull));
        assertEquals(Arrays.asList(Nullable.of(INSTANT), Nullable.empty()), read(NullableInstantList.class, stamps, withNull));
        assertEquals(Arrays.asList(Holder.of(INSTANT), null), read(HolderInstantList.class, stamps, withNull));
        assertEquals(Optional.of(Arrays.asList(INSTANT, null)), read(OptionalOfInstantList.class, stamps, withNull));
    }

    /** Directly declared container properties of a settable bean and of a record, in every read. */
    @Test
    public void repeatedCellIntoDeclaredWrapperContainerProperties() {
        final FieldList fields = FieldList.of(fixBqRepeatedField("stamps", StandardSQLTypeName.TIMESTAMP),
                fixBqRepeatedField("stampList", StandardSQLTypeName.TIMESTAMP), fixBqRepeatedField("blobs", StandardSQLTypeName.BYTES),
                fixBqRepeatedField("blobArray", StandardSQLTypeName.BYTES));
        final FieldValueList row = FieldValueList.of(List.of(repeatedOf("ts", 2), repeatedOf("ts", 1), repeatedOf("bytes", 1), repeatedOf("bytes", 2)), fields);

        final RepeatedWrappers bean = BigQueryExecutor.toList(result(fields, row, row), RepeatedWrappers.class).get(1);
        assertEquals(List.of(Optional.of(INSTANT), Optional.of(INSTANT)), bean.getStamps());
        assertEquals(Optional.of(List.of(INSTANT)), bean.getStampList());
        assertEquals(1, bean.getBlobs().length);
        assertArrayEquals(new byte[] { 1, 2, 3 }, bean.getBlobs()[0].value());
        assertArrayEquals(new byte[][] { { 1, 2, 3 }, { 1, 2, 3 } }, bean.getBlobArray().get());

        final RepeatedRecord record = BigQueryExecutor.toEntity(fields, row, RepeatedRecord.class);
        assertEquals(bean.getStamps(), record.stamps());
        assertEquals(bean.getStampList(), record.stampList());
        assertSame(Holder[].class, record.blobs().getClass());
        assertArrayEquals(new byte[] { 1, 2, 3 }, record.blobs()[0].value());
        assertArrayEquals(new byte[][] { { 1, 2, 3 }, { 1, 2, 3 } }, record.blobArray().get());

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), RepeatedWrappers.class);
        assertEquals(bean.getStamps(), dataset.getColumn("stamps").get(0));
        assertEquals(bean.getStampList(), dataset.getColumn("stampList").get(0));
        assertArrayEquals(new byte[] { 1, 2, 3 }, ((Holder<byte[]>[]) dataset.getColumn("blobs").get(0))[0].value());
        assertArrayEquals(new byte[][] { { 1, 2, 3 }, { 1, 2, 3 } }, ((Nullable<byte[][]>) dataset.getColumn("blobArray").get(0)).get());
    }

    /**
     * A STRUCT cell read into a wrapper of a typed content is mapped as for a property of that content. The earlier code read the
     * record as a single-value row of the wrapper class: "Field count must be 1 ..." for two or more fields, and the only field's
     * text as the content (a String in an {@code Optional<Long>}) for one.
     */
    @Test
    public void structCellIntoWrapperPropertyIsMappedForTheContentType() {
        final FieldList visitFields = FieldList.of(Field.of("city", StandardSQLTypeName.STRING), Field.of("zip", StandardSQLTypeName.INT64),
                Field.of("seenAt", StandardSQLTypeName.TIMESTAMP), Field.of("blob", StandardSQLTypeName.BYTES));
        final FieldList boxFields = FieldList.of(Field.of("item", StandardSQLTypeName.TIMESTAMP));
        final FieldList pairFields = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));
        final FieldList oneField = FieldList.of(Field.of("a", StandardSQLTypeName.INT64));
        final FieldValue visit = FieldValue.of(FieldValue.Attribute.RECORD,
                FieldValueList.of(List.of(verifyCell("Paris"), verifyCell("75001"), verifyCell(TIMESTAMP_TEXT), verifyCell("AQID")), visitFields));
        final FieldValue box = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(List.of(verifyCell(TIMESTAMP_TEXT)), boxFields));
        final FieldValue pair = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(List.of(verifyCell("1"), verifyCell("2")), pairFields));
        final FieldValue one = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(List.of(verifyCell("7")), oneField));

        final FieldList fields = FieldList.of(Field.newBuilder("visit", StandardSQLTypeName.STRUCT, visitFields).build(),
                Field.newBuilder("box", StandardSQLTypeName.STRUCT, boxFields).build(),
                Field.newBuilder("counts", StandardSQLTypeName.STRUCT, pairFields).build(),
                Field.newBuilder("numbers", StandardSQLTypeName.STRUCT, pairFields).build(),
                Field.newBuilder("array", StandardSQLTypeName.STRUCT, pairFields).build(),
                Field.newBuilder("raw", StandardSQLTypeName.STRUCT, pairFields).build(),
                Field.newBuilder("single", StandardSQLTypeName.STRUCT, oneField).build(),
                Field.newBuilder("nested", StandardSQLTypeName.STRUCT, visitFields).build());
        final FieldValueList row = FieldValueList.of(List.of(visit, box, pair, pair, pair, pair, one, visit), fields);
        final List<FieldValue> nulls = new ArrayList<>();
        fields.forEach(field -> nulls.add(FieldValue.of(FieldValue.Attribute.RECORD, null)));
        final FieldValueList nullRow = FieldValueList.of(nulls, fields);

        final List<StructWrappers> beans = BigQueryExecutor.toList(result(fields, row, nullRow, row), StructWrappers.class);

        for (final StructWrappers bean : List.of(BigQueryExecutor.toEntity(fields, row, StructWrappers.class), beans.get(0), beans.get(2))) {
            final Visit mapped = bean.getVisit().get();
            assertEquals("Paris", mapped.getCity());
            assertEquals(75001L, mapped.getZip());
            assertEquals(INSTANT, mapped.getSeenAt());
            assertArrayEquals(new byte[] { 1, 2, 3 }, mapped.getBlob());
            // A parameterized bean content is mapped with its type arguments.
            assertEquals(INSTANT, bean.getBox().get().getItem());
            assertEquals(Map.of("a", 1L, "b", 2L), bean.getCounts().get());
            assertEquals(List.of(1L, 2L), bean.getNumbers().value());
            assertArrayEquals(new Long[] { 1L, 2L }, bean.getArray().get());
            assertSame(pair.getValue(), bean.getRaw().get());
            assertEquals(7L, assertInstanceOf(Long.class, (Object) bean.getSingle().get()));
            assertEquals(INSTANT, bean.getNested().get().get().getSeenAt());
        }

        // A NULL STRUCT cell is the wrapper's empty value, as a NULL scalar cell is.
        assertTrue(beans.get(1).getVisit().isEmpty());
        assertTrue(beans.get(1).getCounts().isEmpty());
        assertNull(beans.get(1).getNumbers().value());
        assertTrue(beans.get(1).getArray().isEmpty());

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row, nullRow), StructWrappers.class);
        assertEquals(INSTANT, ((Optional<Visit>) dataset.getColumn("visit").get(0)).get().getSeenAt());
        assertEquals(INSTANT, ((Optional<Box<Instant>>) dataset.getColumn("box").get(0)).get().getItem());
        assertEquals(Nullable.of(Map.of("a", 1L, "b", 2L)), dataset.getColumn("counts").get(0));
        assertEquals(Holder.of(List.of(1L, 2L)), dataset.getColumn("numbers").get(0));
        assertEquals(Optional.of(7L), dataset.getColumn("single").get(0));
        assertNull(dataset.getColumn("visit").get(1));

        final FieldList recordFields = FieldList.of(fields.get(0), fields.get(1), fields.get(2), fields.get(3));
        final FieldValueList recordRow = FieldValueList.of(List.of(visit, box, pair, pair), recordFields);
        final StructRecord record = BigQueryExecutor.toList(result(recordFields, recordRow), StructRecord.class).get(0);
        assertEquals(INSTANT, record.visit().get().getSeenAt());
        assertEquals(INSTANT, assertInstanceOf(Instant.class, (Object) record.box().get().getItem()));
        assertEquals(Map.of("a", 1L, "b", 2L), record.counts().get());
        assertEquals(List.of(1L, 2L), record.numbers().value());

        // Object content is as before: such a wrapper has no type to map the STRUCT to, and a REPEATED value is its JSON text.
        final FieldList anyFields = FieldList.of(Field.newBuilder("any", StandardSQLTypeName.STRUCT, pairFields).build());
        final FieldValueList anyRow = FieldValueList.of(List.of(pair), anyFields);
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(anyFields, anyRow, ObjectWrappers.class));
        final FieldList anyRepeated = FieldList.of(fixBqRepeatedField("any", StandardSQLTypeName.INT64));
        assertEquals(Optional.of("[\"42\", \"42\"]"),
                BigQueryExecutor.toEntity(anyRepeated, FieldValueList.of(List.of(repeatedOf("int", 2)), anyRepeated), ObjectWrappers.class).getAny());
    }

    /** The STRUCT elements of a REPEATED column read into wrappers of beans, or into a wrapper of a container of beans. */
    @Test
    public void repeatedStructIntoWrapperContainersIsMappedForTheContentType() {
        final FieldList visitFields = FieldList.of(Field.of("city", StandardSQLTypeName.STRING), Field.of("seenAt", StandardSQLTypeName.TIMESTAMP));
        final FieldList boxFields = FieldList.of(Field.of("item", StandardSQLTypeName.TIMESTAMP));
        final FieldValue visit = fixBqRecord(verifyCell("Paris"), verifyCell(TIMESTAMP_TEXT));
        final FieldValue box = fixBqRecord(verifyCell(TIMESTAMP_TEXT));
        final FieldList fields = FieldList.of(verifyRepeatedStruct("visits", visitFields), verifyRepeatedStruct("visitList", visitFields),
                verifyRepeatedStruct("visitArray", visitFields), verifyRepeatedStruct("boxes", boxFields));
        final FieldValueList row = FieldValueList
                .of(List.of(fixBqRepeated(visit, visit), fixBqRepeated(visit), fixBqRepeated(visit, visit), fixBqRepeated(box, box)), fields);

        final StructElements bean = BigQueryExecutor.toList(result(fields, row, row), StructElements.class).get(1);
        assertEquals(2, bean.getVisits().size());
        assertEquals(INSTANT, bean.getVisits().get(1).get().getSeenAt());
        assertEquals("Paris", bean.getVisits().get(1).get().getCity());
        assertEquals(1, bean.getVisitList().get().size());
        assertEquals(INSTANT, assertInstanceOf(Visit.class, (Object) bean.getVisitList().get().get(0)).getSeenAt());
        assertEquals(2, bean.getVisitArray().value().length);
        assertEquals(INSTANT, bean.getVisitArray().value()[1].getSeenAt());
        assertEquals(2, bean.getBoxes().get().size());
        assertEquals(INSTANT, assertInstanceOf(Instant.class, (Object) bean.getBoxes().get().get(1).get().getItem()));

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), StructElements.class);
        assertEquals(INSTANT, ((List<Optional<Visit>>) dataset.getColumn("visits").get(0)).get(0).get().getSeenAt());
        assertEquals(INSTANT, ((Optional<List<Visit>>) dataset.getColumn("visitList").get(0)).get().get(0).getSeenAt());
    }

    /**
     * A NULL cell read with a wrapper row class is the wrapper's empty value, as {@code queryForSingleValue} returns it, not a
     * {@code null} row; a non-NULL cell is wrapped as before, and an ordinary reference row class still gets {@code null}.
     */
    @Test
    public void nullCellIntoWrapperRowClassIsTheEmptyWrapper() throws Exception {
        final FieldList fields = FieldList.of(Field.of("v", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("txt")), fields);
        final FieldValueList nullRow = FieldValueList.of(List.of(nullCell()), fields);

        assertEquals(Arrays.asList(Optional.of("txt"), Optional.empty(), Optional.of("txt")),
                BigQueryExecutor.toList(result(fields, row, nullRow, row), Optional.class));
        assertEquals(Arrays.asList(Optional.empty(), Optional.of("txt")), BigQueryExecutor.toList(result(fields, nullRow, row), Optional.class));
        assertEquals(Arrays.asList(Nullable.of("txt"), Nullable.empty()), BigQueryExecutor.toList(result(fields, row, nullRow), Nullable.class));
        assertEquals(Arrays.asList(java.util.Optional.of("txt"), java.util.Optional.empty()),
                BigQueryExecutor.toList(result(fields, row, nullRow), java.util.Optional.class));
        final List<Holder> holders = BigQueryExecutor.toList(result(fields, row, nullRow, nullRow), Holder.class);
        assertEquals(Arrays.asList(Holder.of("txt"), new Holder<>(), new Holder<>()), holders);
        // Each NULL row is a Holder of its own (a Holder is mutable).
        assertTrue(holders.get(1) != holders.get(2));

        final TableResult streamed = result(fields, row, nullRow);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(streamed);
        assertEquals(Arrays.asList(Optional.of("txt"), Optional.empty()), executor.stream(Optional.class, "SELECT v FROM t").toList());
        assertEquals(Arrays.asList(Optional.of("txt"), Optional.empty()), executor.list(Optional.class, "SELECT v FROM t"));

        final TableResult nullResult = result(fields, nullRow);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(nullResult);
        assertEquals(Nullable.of(Optional.empty()), executor.queryForSingleValue(Optional.class, "SELECT v FROM t"));

        assertEquals(Arrays.asList("txt", null), BigQueryExecutor.toList(result(fields, row, nullRow), String.class));
        assertEquals(Arrays.asList(null, "txt"), BigQueryExecutor.toList(result(fields, nullRow, row), CharSequence.class));
    }

    /**
     * The same for the primitive optional row classes of abacus-common and of the JDK: a NULL cell is the class's empty value, as
     * {@code queryForSingleValue} returns it, not a {@code null} row, wherever the NULL row comes in the result.
     */
    @Test
    public void nullCellIntoPrimitiveOptionalRowClassIsTheEmptyValue() throws Exception {
        final FieldList fields = FieldList.of(Field.of("n", StandardSQLTypeName.INT64));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("42")), fields);
        final FieldValueList nullRow = FieldValueList.of(List.of(nullCell()), fields);

        final Map<Class<?>, List<Object>> expected = Map.of(com.landawn.abacus.util.u.OptionalInt.class,
                List.of(com.landawn.abacus.util.u.OptionalInt.of(42), com.landawn.abacus.util.u.OptionalInt.empty()),
                com.landawn.abacus.util.u.OptionalLong.class,
                List.of(com.landawn.abacus.util.u.OptionalLong.of(42L), com.landawn.abacus.util.u.OptionalLong.empty()),
                com.landawn.abacus.util.u.OptionalDouble.class,
                List.of(com.landawn.abacus.util.u.OptionalDouble.of(42d), com.landawn.abacus.util.u.OptionalDouble.empty()), java.util.OptionalInt.class,
                List.of(java.util.OptionalInt.of(42), java.util.OptionalInt.empty()), java.util.OptionalLong.class,
                List.of(java.util.OptionalLong.of(42L), java.util.OptionalLong.empty()), java.util.OptionalDouble.class,
                List.of(java.util.OptionalDouble.of(42d), java.util.OptionalDouble.empty()));

        for (final Map.Entry<Class<?>, List<Object>> entry : expected.entrySet()) {
            final Class<?> rowClass = entry.getKey();
            final Object present = entry.getValue().get(0);
            final Object empty = entry.getValue().get(1);
            final String label = rowClass.getName();

            assertEquals(Arrays.asList(present, empty, present), BigQueryExecutor.toList(result(fields, row, nullRow, row), rowClass), label);
            assertEquals(Arrays.asList(empty, empty, present), BigQueryExecutor.toList(result(fields, nullRow, nullRow, row), rowClass), label);

            final TableResult streamed = result(fields, nullRow, row);
            when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(streamed);
            assertEquals(Arrays.asList(empty, present), executor.stream(rowClass, "SELECT n FROM t").toList(), label);
            assertEquals(Arrays.asList(empty, present), executor.list(rowClass, "SELECT n FROM t"), label);
            assertEquals(Nullable.of(empty), executor.queryForSingleValue(rowClass, "SELECT n FROM t"), label);
        }
    }
}
