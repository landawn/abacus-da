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
import java.util.Set;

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
 * Value wrapper ({@code Optional}, {@code Nullable}, {@code Holder}, {@code java.util.Optional}, primitive optionals),
 * parameterized array, and {@code Iterable} content mapping contracts for {@link BigQueryExecutor}.
 */
public class BigQueryValueWrapperMappingTest extends BigQueryExecutorTestSupport {

    private static final String LITERAL = "[2020-01-01, 2020-12-31)";
    private static final String OPEN_LITERAL = "[2021-01-01, NULL)";
    private static final Range OPEN_RANGE = Range.of(OPEN_LITERAL, FieldElementType.newBuilder().setType("DATE").build());
    private static final String TIMESTAMP_TEXT = "1.718928000123456E9";
    private static final Instant INSTANT = Instant.parse("2024-06-21T00:00:00.123456Z");
    private static final FieldList PAIR = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));
    private static final FieldList ONE = FieldList.of(Field.of("a", StandardSQLTypeName.INT64));

    // ---------------------------------------------------------------------------------------------------------------------
    // Scalar cells into value wrappers (properties, records, nested wrappers, nested structs)
    // ---------------------------------------------------------------------------------------------------------------------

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

    @Test
    public void scalarCellIntoWrapperPropertyIsDecodedForTheContentType() {
        final List<PropInfo> props = ParserUtil.getBeanInfo(PlainCells.class).propInfoList;
        final FieldList fields = matrixFields(props);
        final FieldValueList row = FieldValueList.of(matrixCells(props, false), fields);
        final List<FieldValue> nulls = new ArrayList<>();
        props.forEach(prop -> nulls.add(nullCell()));
        final FieldValueList nullRow = FieldValueList.of(nulls, fields);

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

                assertEmptyWrapper(wrapperClass, prop.getPropValue(rows.get(1)), label);
                assertNull(dataset.getColumn(plainProp.name).get(1), label);
            }
        }
    }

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

    @Test
    public void wrapperPropertyOfNestedStructBeanIsDecodedForTheContentType() {
        final List<PropInfo> props = ParserUtil.getBeanInfo(PlainCells.class).propInfoList;
        final FieldList subFields = matrixFields(props);
        final FieldList fields = FieldList.of(Field.newBuilder("inner", StandardSQLTypeName.STRUCT, subFields).build(),
                verifyRepeatedStruct("inners", subFields));
        final FieldValue struct = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(matrixCells(props, false), subFields));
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

    // ---------------------------------------------------------------------------------------------------------------------
    // REPEATED cells into wrapper containers, arrays, and raw content wrappers
    // ---------------------------------------------------------------------------------------------------------------------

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

        final Field numbers = fieldOf("int", true);
        final FieldValue twoNumbers = repeatedOf("int", 2);
        assertEquals(List.of(42L, 42L), read(LongList.class, numbers, twoNumbers));
        assertEquals(List.of(Optional.of(42L), Optional.of(42L)), read(OptionalLongList.class, numbers, twoNumbers));
        assertEquals(Optional.of(List.of(42L, 42L)), read(OptionalOfLongList.class, numbers, twoNumbers));

        assertEquals(List.of(), read(OptionalInstantList.class, stamps, fixBqRepeated()));
        assertEquals(Optional.of(List.of()), read(OptionalOfInstantList.class, stamps, fixBqRepeated()));
        assertEquals(0, read(HolderOfInstantArray.class, stamps, fixBqRepeated()).value().length);

        final FieldValue withNull = fixBqRepeated(cellOf("ts", true), nullCell());
        final FieldValue numberWithNull = fixBqRepeated(cellOf("int", true), nullCell());
        assertEquals(Arrays.asList(Optional.of(INSTANT), Optional.empty()), read(OptionalInstantList.class, stamps, withNull));
        assertEquals(Arrays.asList(Optional.of(42L), Optional.empty()), read(OptionalLongList.class, numbers, numberWithNull));
        assertEquals(Arrays.asList(Nullable.of(INSTANT), Nullable.empty()), read(NullableInstantList.class, stamps, withNull));
        assertEquals(Arrays.asList(Holder.of(INSTANT), null), read(HolderInstantList.class, stamps, withNull));
        assertEquals(Optional.of(Arrays.asList(INSTANT, null)), read(OptionalOfInstantList.class, stamps, withNull));
    }

    @Test
    @SuppressWarnings("unchecked")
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

    @Test
    public void repeatedValueIntoWrapperOfRawOrArrayContentHoldsTheContentType() {
        final FieldValue numbers = fixBqRepeated(verifyCell("1"), verifyCell("2"));
        final String[] names = { "plain", "wrapped", "held", "texts", "objects" };
        final Field[] fieldArray = new Field[names.length];
        final FieldValue[] cells = new FieldValue[names.length];

        for (int i = 0; i < names.length; i++) {
            fieldArray[i] = fixBqRepeatedField(names[i], StandardSQLTypeName.INT64);
            cells[i] = numbers;
        }

        final FieldList fields = FieldList.of(fieldArray);
        final FieldValueList row = FieldValueList.of(Arrays.asList(cells), fields);

        for (final RawValues bean : List.of(BigQueryExecutor.toEntity(fields, row, RawValues.class),
                BigQueryExecutor.toList(result(fields, row), RawValues.class).get(0))) {
            assertSame(numbers.getValue(), bean.getPlain());
            assertSame(numbers.getValue(), bean.getWrapped().get());
            assertSame(numbers.getValue(), bean.getHeld().value());
            assertArrayEquals(new String[] { "1", "2" }, assertInstanceOf(String[].class, bean.getTexts().get()));
            assertArrayEquals(new Object[] { "1", "2" }, assertInstanceOf(Object[].class, bean.getObjects().value()));
        }

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), RawValues.class);
        assertSame(numbers.getValue(), ((Optional<?>) dataset.getColumn("wrapped").get(0)).get());
        assertSame(numbers.getValue(), ((Holder<?>) dataset.getColumn("held").get(0)).value());
        assertInstanceOf(String[].class, ((Optional<?>) dataset.getColumn("texts").get(0)).get());

        final FieldList structFields = FieldList.of(verifyRepeatedStruct("texts", PAIR));
        final FieldValueList structRow = FieldValueList.of(List.of(fixBqRepeated(pairElement("1", "2"))), structFields);
        final Object texts = BigQueryExecutor.toEntity(structFields, structRow, RawValues.class).getTexts().get();
        assertEquals(1, assertInstanceOf(String[].class, texts).length);
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // STRUCT and REPEATED STRUCT into wrappers, wrapper arrays, and parameterized component arrays
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    @SuppressWarnings("unchecked")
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
            assertEquals(INSTANT, bean.getBox().get().getItem());
            assertEquals(Map.of("a", 1L, "b", 2L), bean.getCounts().get());
            assertEquals(List.of(1L, 2L), bean.getNumbers().value());
            assertArrayEquals(new Long[] { 1L, 2L }, bean.getArray().get());
            assertSame(pair.getValue(), bean.getRaw().get());
            assertEquals(7L, assertInstanceOf(Long.class, bean.getSingle().get()));
            assertEquals(INSTANT, bean.getNested().get().get().getSeenAt());
        }

        assertTrue(beans.get(1).getVisit().isEmpty());
        assertTrue(beans.get(1).getCounts().isEmpty());
        assertNull(beans.get(1).getNumbers().value());
        assertTrue(beans.get(1).getArray().isEmpty());

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row, nullRow), StructWrappers.class);
        assertEquals(INSTANT, ((Optional<Visit>) dataset.getColumn("visit").get(0)).get().getSeenAt());
        assertEquals(INSTANT, ((Optional<ItemBox<Instant>>) dataset.getColumn("box").get(0)).get().getItem());
        assertEquals(Nullable.of(Map.of("a", 1L, "b", 2L)), dataset.getColumn("counts").get(0));
        assertEquals(Holder.of(List.of(1L, 2L)), dataset.getColumn("numbers").get(0));
        assertEquals(Optional.of(7L), dataset.getColumn("single").get(0));
        assertNull(dataset.getColumn("visit").get(1));

        final FieldList recordFields = FieldList.of(fields.get(0), fields.get(1), fields.get(2), fields.get(3));
        final FieldValueList recordRow = FieldValueList.of(List.of(visit, box, pair, pair), recordFields);
        final StructRecord record = BigQueryExecutor.toList(result(recordFields, recordRow), StructRecord.class).get(0);
        assertEquals(INSTANT, record.visit().get().getSeenAt());
        assertEquals(INSTANT, assertInstanceOf(Instant.class, record.box().get().getItem()));
        assertEquals(Map.of("a", 1L, "b", 2L), record.counts().get());
        assertEquals(List.of(1L, 2L), record.numbers().value());

        final FieldList anyFields = FieldList.of(Field.newBuilder("any", StandardSQLTypeName.STRUCT, pairFields).build());
        final FieldValueList anyRow = FieldValueList.of(List.of(pair), anyFields);
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(anyFields, anyRow, ObjectWrappers.class));
        final FieldList anyRepeated = FieldList.of(fixBqRepeatedField("any", StandardSQLTypeName.INT64));
        assertEquals(Optional.of("[\"42\", \"42\"]"),
                BigQueryExecutor.toEntity(anyRepeated, FieldValueList.of(List.of(repeatedOf("int", 2)), anyRepeated), ObjectWrappers.class).getAny());
    }

    @Test
    @SuppressWarnings("unchecked")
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
        assertEquals(INSTANT, assertInstanceOf(Visit.class, bean.getVisitList().get().get(0)).getSeenAt());
        assertEquals(2, bean.getVisitArray().value().length);
        assertEquals(INSTANT, bean.getVisitArray().value()[1].getSeenAt());
        assertEquals(2, bean.getBoxes().get().size());
        assertEquals(INSTANT, assertInstanceOf(Instant.class, bean.getBoxes().get().get(1).get().getItem()));

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), StructElements.class);
        assertEquals(INSTANT, ((List<Optional<Visit>>) dataset.getColumn("visits").get(0)).get(0).get().getSeenAt());
        assertEquals(INSTANT, ((Optional<List<Visit>>) dataset.getColumn("visitList").get(0)).get().get(0).getSeenAt());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void repeatedStructIntoWrapperOfValueListsReadsTheFieldValues() {
        final FieldValue repeated = fixBqRepeated(pairElement("1", "2"), pairElement("3", null));
        final List<List<Long>> expected = List.of(List.of(1L, 2L), Arrays.asList(3L, null));
        final Long[][] expectedArray = { { 1L, 2L }, { 3L, null } };
        final String[] names = { "plain", "plainArray", "wrapped", "elements", "array", "arrays", "javaOptional" };
        final Field[] fieldArray = new Field[names.length];
        final FieldValue[] cells = new FieldValue[names.length];

        for (int i = 0; i < names.length; i++) {
            fieldArray[i] = verifyRepeatedStruct(names[i], PAIR);
            cells[i] = repeated;
        }

        final FieldList fields = FieldList.of(fieldArray);
        final FieldValueList row = FieldValueList.of(Arrays.asList(cells), fields);

        for (final ValueLists bean : List.of(BigQueryExecutor.toEntity(fields, row, ValueLists.class),
                BigQueryExecutor.toList(result(fields, row, row), ValueLists.class).get(1))) {
            assertEquals(expected, bean.getPlain());
            assertArrayEquals(expectedArray, bean.getPlainArray());
            assertEquals(Optional.of(expected), bean.getWrapped());
            assertEquals(List.of(Optional.of(List.of(1L, 2L)), Optional.of(Arrays.asList(3L, null))), bean.getElements());
            assertArrayEquals(expectedArray, assertInstanceOf(Long[][].class, bean.getArray().value()));
            final List<Long[]> arrays = bean.getArrays().get();
            assertEquals(2, arrays.size());
            assertArrayEquals(expectedArray[1], assertInstanceOf(Long[].class, arrays.get(1)));
            assertEquals(java.util.Optional.of(expected), bean.getJavaOptional());
        }

        final ValueListRecord record = BigQueryExecutor.toEntity(FieldList.of(fieldArray[0], fieldArray[2], fieldArray[3], fieldArray[4]),
                FieldValueList.of(List.of(repeated, repeated, repeated, repeated), FieldList.of(fieldArray[0], fieldArray[2], fieldArray[3], fieldArray[4])),
                ValueListRecord.class);
        assertEquals(expected, record.plain());
        assertEquals(Optional.of(expected), record.wrapped());
        assertEquals(List.of(Optional.of(List.of(1L, 2L)), Optional.of(Arrays.asList(3L, null))), record.elements());
        assertArrayEquals(expectedArray, record.array().value());

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), ValueLists.class);
        assertEquals(expected, dataset.getColumn("plain").get(0));
        assertEquals(Optional.of(expected), dataset.getColumn("wrapped").get(0));
        assertEquals(List.of(Optional.of(List.of(1L, 2L)), Optional.of(Arrays.asList(3L, null))), dataset.getColumn("elements").get(0));
        assertArrayEquals(expectedArray, ((Holder<Long[][]>) dataset.getColumn("array").get(0)).value());
    }

    @Test
    public void oneFieldStructIntoNestedObjectWrapperHoldsTheInnerWrapper() {
        final String[] names = { "plain", "nested", "nullableHolder", "javaOptional" };
        final Field[] structFields = new Field[names.length];
        final Field[] scalarFields = new Field[names.length];
        final FieldValue[] structs = new FieldValue[names.length];
        final FieldValue[] scalars = new FieldValue[names.length];

        for (int i = 0; i < names.length; i++) {
            structFields[i] = Field.newBuilder(names[i], StandardSQLTypeName.STRUCT, ONE).build();
            scalarFields[i] = Field.of(names[i], StandardSQLTypeName.INT64);
            structs[i] = struct(ONE, verifyCell("7"));
            scalars[i] = verifyCell("7");
        }

        final FieldList fields = FieldList.of(structFields);
        final FieldValueList row = FieldValueList.of(Arrays.asList(structs), fields);
        final FieldList scalarList = FieldList.of(scalarFields);
        final NestedObjectWrappers fromScalar = BigQueryExecutor.toEntity(scalarList, FieldValueList.of(Arrays.asList(scalars), scalarList),
                NestedObjectWrappers.class);

        for (final NestedObjectWrappers bean : List.of(BigQueryExecutor.toEntity(fields, row, NestedObjectWrappers.class),
                BigQueryExecutor.toList(result(fields, row), NestedObjectWrappers.class).get(0), fromScalar)) {
            assertEquals(Optional.of("7"), bean.getPlain());
            assertEquals(Optional.of(Optional.of("7")), bean.getNested());
            assertEquals(Nullable.of(Holder.of("7")), bean.getNullableHolder());
            assertEquals(java.util.Optional.of(Optional.of("7")), bean.getJavaOptional());
        }

        final NestedObjectWrapperRecord record = BigQueryExecutor.toEntity(FieldList.of(structFields[1], structFields[2]),
                FieldValueList.of(List.of(structs[1], structs[2]), FieldList.of(structFields[1], structFields[2])), NestedObjectWrapperRecord.class);
        assertEquals(Optional.of(Optional.of("7")), record.nested());
        assertEquals(Nullable.of(Holder.of("7")), record.nullableHolder());

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), NestedObjectWrappers.class);
        assertEquals(Optional.of(Optional.of("7")), dataset.getColumn("nested").get(0));
        assertEquals(Nullable.of(Holder.of("7")), dataset.getColumn("nullableHolder").get(0));

        final FieldList pairFields = FieldList.of(Field.newBuilder("nested", StandardSQLTypeName.STRUCT, PAIR).build());
        final FieldValueList pairRow = FieldValueList.of(List.of(struct(PAIR, verifyCell("1"), verifyCell("2"))), pairFields);
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(pairFields, pairRow, NestedObjectWrappers.class));
    }

    @Test
    public void nestedStructFieldsAreDecodedBeforeWrappingArrayElements() {
        final FieldList inner = FieldList.of(Field.newBuilder("item", StandardSQLTypeName.STRUCT, ONE).build());
        final FieldList fields = FieldList.of(Field.newBuilder("records", StandardSQLTypeName.STRUCT, inner).build(),
                Field.newBuilder("objects", StandardSQLTypeName.STRUCT, inner).build());
        final FieldValue nested = struct(inner, struct(ONE, verifyCell("42")));
        final FieldValueList row = FieldValueList.of(List.of(nested, nested), fields);
        final WrapperArrays bean = BigQueryExecutor.toEntity(fields, row, WrapperArrays.class);

        assertEquals(42L, bean.getRecords()[0].get().getA());
        assertEquals("42", bean.getObjects()[0].get());
    }

    @Test
    public void structIntoArrayOfWrappersReadsEachFieldForTheWrapperType() {
        final FieldList stampFields = FieldList.of(Field.of("a", StandardSQLTypeName.TIMESTAMP), Field.of("b", StandardSQLTypeName.TIMESTAMP));
        final FieldList repeatedFields = FieldList.of(fixBqRepeatedField("r", StandardSQLTypeName.INT64));
        final FieldList blobFields = FieldList.of(Field.of("a", StandardSQLTypeName.BYTES));
        final FieldValue pair = struct(PAIR, verifyCell("7"), verifyCell(null));
        final FieldValue stamps = struct(stampFields, verifyCell(TIMESTAMP_TEXT), verifyCell(null));
        final FieldValue repeated = struct(repeatedFields, fixBqRepeated(verifyCell("1"), verifyCell("2")));
        final FieldValue blob = struct(blobFields, verifyCell("AQID"));
        final FieldValue one = struct(ONE, verifyCell("7"));
        final FieldList fields = FieldList.of(Field.newBuilder("numbers", StandardSQLTypeName.STRUCT, PAIR).build(),
                Field.newBuilder("plainNumbers", StandardSQLTypeName.STRUCT, PAIR).build(),
                Field.newBuilder("stamps", StandardSQLTypeName.STRUCT, stampFields).build(),
                Field.newBuilder("plainStamps", StandardSQLTypeName.STRUCT, stampFields).build(),
                Field.newBuilder("lists", StandardSQLTypeName.STRUCT, repeatedFields).build(),
                Field.newBuilder("blobs", StandardSQLTypeName.STRUCT, blobFields).build(),
                Field.newBuilder("javaOptionals", StandardSQLTypeName.STRUCT, PAIR).build(),
                Field.newBuilder("nested", StandardSQLTypeName.STRUCT, ONE).build(), Field.newBuilder("objects", StandardSQLTypeName.STRUCT, ONE).build());
        final FieldValueList row = FieldValueList.of(List.of(pair, pair, stamps, stamps, repeated, blob, pair, one, one), fields);

        for (final WrapperArrays bean : List.of(BigQueryExecutor.toEntity(fields, row, WrapperArrays.class),
                BigQueryExecutor.toList(result(fields, row, row), WrapperArrays.class).get(1))) {
            assertArrayEquals(new Long[] { 7L, null }, bean.getPlainNumbers());
            assertArrayEquals(new Object[] { Optional.of(7L), Optional.empty() }, bean.getNumbers());
            assertArrayEquals(new Instant[] { INSTANT, null }, bean.getPlainStamps());
            assertArrayEquals(new Object[] { Holder.of(INSTANT), null }, bean.getStamps());
            assertArrayEquals(new Object[] { Optional.of(List.of(1L, 2L)) }, bean.getLists());
            assertArrayEquals(new byte[] { 1, 2, 3 }, bean.getBlobs()[0].get());
            assertArrayEquals(new Object[] { java.util.Optional.of(7L), java.util.Optional.empty() }, bean.getJavaOptionals());
            assertArrayEquals(new Object[] { Optional.of(Optional.of("7")) }, bean.getNested());
            assertArrayEquals(new Object[] { Optional.of("7") }, bean.getObjects());
        }

        final WrapperArrayRecord record = BigQueryExecutor.toEntity(FieldList.of(fields.get(0), fields.get(2), fields.get(4)),
                FieldValueList.of(List.of(pair, stamps, repeated), FieldList.of(fields.get(0), fields.get(2), fields.get(4))), WrapperArrayRecord.class);
        assertArrayEquals(new Object[] { Optional.of(7L), Optional.empty() }, record.numbers());
        assertArrayEquals(new Object[] { Holder.of(INSTANT), null }, record.stamps());
        assertArrayEquals(new Object[] { Optional.of(List.of(1L, 2L)) }, record.lists());

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), WrapperArrays.class);
        assertArrayEquals(new Object[] { Optional.of(7L), Optional.empty() }, (Object[]) dataset.getColumn("numbers").get(0));
        assertArrayEquals(new Object[] { Holder.of(INSTANT), null }, (Object[]) dataset.getColumn("stamps").get(0));
        assertArrayEquals(new Object[] { Optional.of(List.of(1L, 2L)) }, (Object[]) dataset.getColumn("lists").get(0));
    }

    @Test
    public void structIntoArrayOfParameterizedComponentsReadsEachFieldForTheComponentType() {
        final FieldList listFields = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), fixBqRepeatedField("r", StandardSQLTypeName.INT64));
        final FieldList nestedPair = FieldList.of(Field.newBuilder("s", StandardSQLTypeName.STRUCT, PAIR).build());
        final FieldList nestedOne = FieldList.of(Field.newBuilder("s", StandardSQLTypeName.STRUCT, ONE).build());
        final FieldValue lists = struct(listFields, verifyCell("7"), fixBqRepeated(verifyCell("1"), verifyCell("2")));
        final FieldValue pair = struct(PAIR, verifyCell("1"), verifyCell("2"));
        final FieldValue mapStruct = struct(nestedPair, struct(PAIR, verifyCell("1"), verifyCell("2")));
        final FieldValue boxStruct = struct(nestedOne, struct(ONE, verifyCell("7")));
        final FieldList fields = FieldList.of(Field.newBuilder("lists", StandardSQLTypeName.STRUCT, listFields).build(),
                Field.newBuilder("sets", StandardSQLTypeName.STRUCT, PAIR).build(), Field.newBuilder("maps", StandardSQLTypeName.STRUCT, nestedPair).build(),
                Field.newBuilder("boxes", StandardSQLTypeName.STRUCT, nestedOne).build(),
                Field.newBuilder("nested", StandardSQLTypeName.STRUCT, nestedOne).build(), Field.newBuilder("plain", StandardSQLTypeName.STRUCT, PAIR).build());
        final FieldValueList row = FieldValueList.of(List.of(lists, pair, mapStruct, boxStruct, boxStruct, pair), fields);

        for (final ParameterizedArrays bean : List.of(BigQueryExecutor.toEntity(fields, row, ParameterizedArrays.class),
                BigQueryExecutor.toList(result(fields, row, row), ParameterizedArrays.class).get(1))) {
            assertArrayEquals(new Object[] { List.of(7L), List.of(1L, 2L) }, bean.getLists());
            assertArrayEquals(new Object[] { Set.of(1L), Set.of(2L) }, bean.getSets());
            assertArrayEquals(new Object[] { Map.of("a", 1L, "b", 2L) }, bean.getMaps());
            assertEquals(7L, assertInstanceOf(Long.class, bean.getBoxes()[0].getA()));
            assertEquals(List.of(7L), bean.getNested()[0][0]);
            assertArrayEquals(new Long[] { 1L, 2L }, bean.getPlain());
        }

        final ParameterizedArrayRecord record = BigQueryExecutor.toEntity(FieldList.of(fields.get(0), fields.get(3)),
                FieldValueList.of(List.of(lists, boxStruct), FieldList.of(fields.get(0), fields.get(3))), ParameterizedArrayRecord.class);
        assertArrayEquals(new Object[] { List.of(7L), List.of(1L, 2L) }, record.lists());
        assertEquals(7L, assertInstanceOf(Long.class, record.boxes()[0].getA()));

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), ParameterizedArrays.class);
        assertArrayEquals(new Object[] { List.of(7L), List.of(1L, 2L) }, (Object[]) dataset.getColumn("lists").get(0));
        assertArrayEquals(new Object[] { Map.of("a", 1L, "b", 2L) }, (Object[]) dataset.getColumn("maps").get(0));

        final FieldList stampFields = FieldList.of(Field.of("a", StandardSQLTypeName.TIMESTAMP));
        final FieldList stampList = FieldList.of(Field.newBuilder("lists", StandardSQLTypeName.STRUCT, stampFields).build());
        assertThrows(NumberFormatException.class, () -> BigQueryExecutor.toEntity(stampList,
                FieldValueList.of(List.of(struct(stampFields, verifyCell(TIMESTAMP_TEXT))), stampList), ParameterizedArrays.class));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Iterable content inside wrappers, arrays, collections, and structs
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void repeatedStructIntoWrapperOfIterableElementIsRejectedAsThePlainElement() {
        for (final String name : List.of("plain", "wrapped")) {
            final FieldList fields = FieldList.of(verifyRepeatedStruct(name, PAIR));
            final FieldValueList row = FieldValueList.of(List.of(fixBqRepeated(pairElement("1", "2"))), fields);

            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> BigQueryExecutor.toEntity(fields, row, IterableElements.class), name);
            assertTrue(e.getMessage().contains("cannot be read into the Iterable type java.lang.Iterable"), e.getMessage());
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.extractData(result(fields, row), IterableElements.class), name);
        }
    }

    @Test
    public void typedIterableWrappersAndSetsConvertRepeatedNumbersAndPreserveOrder() {
        final FieldList children = FieldList.of(fixBqRepeatedField("r", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(fixBqRepeatedField("nullable", StandardSQLTypeName.INT64),
                fixBqRepeatedField("holder", StandardSQLTypeName.INT64), fixBqRepeatedField("jdk", StandardSQLTypeName.INT64),
                Field.newBuilder("longSet", StandardSQLTypeName.STRUCT, children).build());
        final FieldValue repeated = fixBqRepeated(verifyCell("2"), verifyCell("1"));
        final FieldValueList row = FieldValueList.of(List.of(repeated, repeated, repeated, struct(children, repeated)), fields);
        final IterableHolders bean = BigQueryExecutor.toEntity(fields, row, IterableHolders.class);
        final List<Long> expected = List.of(2L, 1L);

        assertEquals(expected, bean.getNullable().get());
        assertEquals(expected, bean.getHolder().value());
        assertEquals(expected, bean.getJdk().orElseThrow());
        assertEquals(Set.of(expected), bean.getLongSet());
    }

    @Test
    public void iterableContentHoldsOnlyIterables() {
        final FieldValue one = struct(ONE, verifyCell("7"));
        final FieldValue numbers = fixBqRepeated(verifyCell("2"), verifyCell("1"));
        final FieldList repeatedFields = FieldList.of(fixBqRepeatedField("r", StandardSQLTypeName.INT64));
        final FieldValue repeatedStruct = struct(repeatedFields, fixBqRepeated(verifyCell("1"), verifyCell("2")));

        for (final String name : List.of("plainArray", "wrappedArray", "list", "wrappedList", "wrapped", "plain")) {
            final boolean scalar = name.equals("wrapped") || name.equals("plain");
            final FieldList fields = FieldList
                    .of(scalar ? Field.of(name, StandardSQLTypeName.INT64) : Field.newBuilder(name, StandardSQLTypeName.STRUCT, ONE).build());
            final FieldValueList row = FieldValueList.of(List.of(scalar ? verifyCell("7") : one), fields);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, row, IterableHolders.class),
                    name);
            assertTrue(e.getMessage().contains("java.lang.Iterable"), name + ": " + e.getMessage());
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.extractData(result(fields, row), IterableHolders.class), name);
        }

        for (final String name : List.of("list", "wrappedList", "longList")) {
            final FieldList scalarElements = FieldList.of(fixBqRepeatedField(name, StandardSQLTypeName.INT64));
            final FieldValueList values = FieldValueList.of(List.of(numbers), scalarElements);
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(scalarElements, values, IterableHolders.class), name);
        }

        final FieldList json = FieldList.of(Field.of("numbers", StandardSQLTypeName.JSON));
        final FieldValueList encoded = FieldValueList.of(List.of(verifyCell("[1, 2]")), json);
        assertEquals(Optional.of(List.of(1L, 2L)), BigQueryExecutor.toEntity(json, encoded, IterableHolders.class).getNumbers());

        final FieldList fields = FieldList.of(fixBqRepeatedField("plain", StandardSQLTypeName.INT64), fixBqRepeatedField("wrapped", StandardSQLTypeName.INT64),
                fixBqRepeatedField("numbers", StandardSQLTypeName.INT64), Field.newBuilder("plainArray", StandardSQLTypeName.STRUCT, repeatedFields).build(),
                Field.newBuilder("wrappedArray", StandardSQLTypeName.STRUCT, repeatedFields).build());
        final FieldValueList row = FieldValueList.of(List.of(numbers, numbers, numbers, repeatedStruct, repeatedStruct), fields);

        for (final IterableHolders bean : List.of(BigQueryExecutor.toEntity(fields, row, IterableHolders.class),
                BigQueryExecutor.toList(result(fields, row), IterableHolders.class).get(0))) {
            assertEquals(List.of("2", "1"), bean.getPlain());
            assertEquals(Optional.of(List.of("2", "1")), bean.getWrapped());
            assertEquals(Optional.of(List.of(2L, 1L)), bean.getNumbers());
            assertArrayEquals(new Object[] { List.of("1", "2") }, bean.getPlainArray());
            assertArrayEquals(new Object[] { Optional.of(List.of("1", "2")) }, bean.getWrappedArray());
        }

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), IterableHolders.class);
        assertEquals(List.of("2", "1"), dataset.getColumn("plain").get(0));
        assertEquals(Optional.of(List.of(2L, 1L)), dataset.getColumn("numbers").get(0));
    }

    @Test
    public void typedIterableFromStructFieldsHoldsItsElementType() {
        final FieldList repeatedFields = FieldList.of(fixBqRepeatedField("r", StandardSQLTypeName.INT64));
        final FieldValue repeatedStruct = struct(repeatedFields, fixBqRepeated(verifyCell("1"), verifyCell("2")));
        final FieldList fields = FieldList.of(Field.newBuilder("longArray", StandardSQLTypeName.STRUCT, repeatedFields).build(),
                Field.newBuilder("longMap", StandardSQLTypeName.STRUCT, repeatedFields).build(),
                Field.newBuilder("longList", StandardSQLTypeName.STRUCT, repeatedFields).build());
        final FieldValueList row = FieldValueList.of(List.of(repeatedStruct, repeatedStruct, repeatedStruct), fields);

        for (final IterableHolders bean : List.of(BigQueryExecutor.toEntity(fields, row, IterableHolders.class),
                BigQueryExecutor.toList(result(fields, row), IterableHolders.class).get(0))) {
            assertArrayEquals(new Object[] { List.of(1L, 2L) }, bean.getLongArray());
            assertEquals(Map.of("r", List.of(1L, 2L)), bean.getLongMap());
            assertEquals(List.of(List.of(1L, 2L)), bean.getLongList());
        }

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), IterableHolders.class);
        assertEquals(Map.of("r", List.of(1L, 2L)), dataset.getColumn("longMap").get(0));
        assertArrayEquals(new Object[] { List.of(1L, 2L) }, (Object[]) dataset.getColumn("longArray").get(0));

        final FieldList address = FieldList.of(Field.of("city", StandardSQLTypeName.STRING), Field.of("zip", StandardSQLTypeName.INT64));
        final FieldList nested = FieldList.of(Field.newBuilder("x", StandardSQLTypeName.STRUCT, address).build());
        for (final String name : List.of("longList", "longArray")) {
            final FieldList structFields = FieldList.of(Field.newBuilder(name, StandardSQLTypeName.STRUCT, nested).build());
            final FieldValueList structRow = FieldValueList.of(List.of(struct(nested, struct(address, verifyCell("c"), verifyCell("5")))), structFields);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> BigQueryExecutor.toEntity(structFields, structRow, IterableHolders.class), name);
            assertTrue(e.getMessage().contains("cannot be read into the Iterable type java.lang.Iterable"), name + ": " + e.getMessage());
        }

        final FieldList scalarFields = FieldList.of(Field.newBuilder("longArray", StandardSQLTypeName.STRUCT, ONE).build());
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> BigQueryExecutor.toEntity(scalarFields, FieldValueList.of(List.of(struct(ONE, verifyCell("7"))), scalarFields), IterableHolders.class));
        assertTrue(e.getMessage().contains("java.lang.Iterable"), e.getMessage());
    }

    @Test
    public void iterableReadsARepeatedColumnAsAListOfItsElementType() {
        final FieldValue dates = fixBqRepeated(verifyCell("2024-06-21"), verifyCell("2024-06-22"));
        final List<com.google.cloud.Date> expectedDates = List.of(com.google.cloud.Date.fromYearMonthDay(2024, 6, 21),
                com.google.cloud.Date.fromYearMonthDay(2024, 6, 22));
        final FieldValue stamps = fixBqRepeated(verifyCell(TIMESTAMP_TEXT));
        final FieldValue rows = fixBqRepeated(pairElement("1", "2"), pairElement("3", null));
        final FieldList repeatedDates = FieldList.of(fixBqRepeatedField("r", StandardSQLTypeName.DATE));
        final FieldValue dateStruct = struct(repeatedDates, dates);
        final FieldList fields = FieldList.of(fixBqRepeatedField("dates", StandardSQLTypeName.DATE), fixBqRepeatedField("dateList", StandardSQLTypeName.DATE),
                fixBqRepeatedField("optionalDates", StandardSQLTypeName.DATE), fixBqRepeatedField("stamps", StandardSQLTypeName.TIMESTAMP),
                fixBqRepeatedField("stampList", StandardSQLTypeName.TIMESTAMP), fixBqRepeatedField("times", StandardSQLTypeName.TIME),
                fixBqRepeatedField("blobs", StandardSQLTypeName.BYTES), verifyRepeatedStruct("rows", PAIR), verifyRepeatedStruct("rowList", PAIR),
                Field.newBuilder("dateArray", StandardSQLTypeName.STRUCT, repeatedDates).build());
        final FieldValueList row = FieldValueList.of(List.of(dates, dates, dates, stamps, stamps, fixBqRepeated(verifyCell("12:34:56.789")),
                fixBqRepeated(verifyCell("AQID")), rows, rows, dateStruct), fields);

        for (final DecodedIterables bean : List.of(BigQueryExecutor.toEntity(fields, row, DecodedIterables.class),
                BigQueryExecutor.toList(result(fields, row), DecodedIterables.class).get(0))) {
            assertEquals(expectedDates, bean.getDateList());
            assertEquals(bean.getDateList(), bean.getDates());
            assertEquals(Optional.of(expectedDates), bean.getOptionalDates());
            assertEquals(List.of(INSTANT), bean.getStampList());
            assertEquals(bean.getStampList(), bean.getStamps());
            assertEquals(java.sql.Time.class, bean.getTimes().iterator().next().getClass());
            assertArrayEquals(new byte[] { 1, 2, 3 }, bean.getBlobs().iterator().next());
            assertEquals(List.of(List.of(1L, 2L), Arrays.asList(3L, null)), bean.getRowList());
            assertEquals(bean.getRowList(), bean.getRows());
            assertArrayEquals(new Object[] { expectedDates }, bean.getDateArray());
        }

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), DecodedIterables.class);
        assertEquals(expectedDates, dataset.getColumn("dates").get(0));
        assertEquals(List.of(INSTANT), dataset.getColumn("stamps").get(0));

        final FieldList mapFields = FieldList.of(Field.newBuilder("dateMap", StandardSQLTypeName.STRUCT, repeatedDates).build());
        final FieldValueList mapRow = FieldValueList.of(List.of(dateStruct), mapFields);
        assertEquals(Map.of("r", expectedDates), BigQueryExecutor.toEntity(mapFields, mapRow, DecodedIterables.class).getDateMap());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Wrapper and primitive-optional row classes for NULL cells and NULL-field structs
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    @SuppressWarnings("rawtypes")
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

    @Test
    public void oneFieldStructWithNullFieldIntoWrapperRowClassIsTheEmptyValue() throws Exception {
        final FieldList fields = FieldList.of(Field.newBuilder("s", StandardSQLTypeName.STRUCT, ONE).build());
        final FieldValueList nullField = FieldValueList.of(List.of(struct(ONE, verifyCell(null))), fields);
        final FieldValueList present = FieldValueList.of(List.of(struct(ONE, verifyCell("7"))), fields);
        final FieldValueList nullCell = FieldValueList.of(List.of(nullCell()), fields);

        final Object[][] cases = { { Optional.class, Optional.empty(), Optional.of("7") }, { Nullable.class, Nullable.empty(), Nullable.of("7") },
                { Holder.class, new Holder<>(), Holder.of("7") }, { java.util.Optional.class, java.util.Optional.empty(), java.util.Optional.of("7") },
                { java.util.OptionalLong.class, java.util.OptionalLong.empty(), java.util.OptionalLong.of(7L) },
                { com.landawn.abacus.util.u.OptionalLong.class, com.landawn.abacus.util.u.OptionalLong.empty(), com.landawn.abacus.util.u.OptionalLong.of(7L) },
                { com.landawn.abacus.util.u.OptionalInt.class, com.landawn.abacus.util.u.OptionalInt.empty(), com.landawn.abacus.util.u.OptionalInt.of(7) } };

        for (final Object[] c : cases) {
            final Class<?> rowClass = (Class<?>) c[0];
            final Object empty = c[1];
            final Object value = c[2];
            final String label = rowClass.getName();

            assertEquals(Arrays.asList(empty, value, empty), BigQueryExecutor.toList(result(fields, nullField, present, nullCell), rowClass), label);

            final TableResult rows = result(fields, nullField, present);
            when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(rows);
            assertEquals(Arrays.asList(empty, value), executor.stream(rowClass, "SELECT s FROM t").toList(), label);
            assertEquals(Arrays.asList(empty, value), executor.list(rowClass, "SELECT s FROM t"), label);
            assertEquals(Nullable.of(empty), executor.queryForSingleValue(rowClass, "SELECT s FROM t"), label);
            assertEquals(Optional.of(empty), executor.queryForSingleNonNull(rowClass, "SELECT s FROM t"), label);
        }

        assertEquals(Arrays.asList((Object) null), BigQueryExecutor.toList(result(fields, nullField), Long.class));
        assertEquals(List.of(0L), BigQueryExecutor.toList(result(fields, nullField), long.class));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Helpers & fixture types
    // ---------------------------------------------------------------------------------------------------------------------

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

    private static FieldValue pairElement(final String a, final String b) {
        return fixBqRecord(verifyCell(a), verifyCell(b));
    }

    private static FieldValue struct(final FieldList subFields, final FieldValue... values) {
        return FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(Arrays.asList(values), subFields));
    }

    private static StandardSQLTypeName sqlTypeOf(final String name) {
        return name.startsWith("range") ? StandardSQLTypeName.RANGE
                : name.startsWith("bytes") ? StandardSQLTypeName.BYTES
                        : name.startsWith("ts") ? StandardSQLTypeName.TIMESTAMP
                                : name.startsWith("time") ? StandardSQLTypeName.TIME
                                        : name.startsWith("date") ? StandardSQLTypeName.DATE
                                                : name.startsWith("int") ? StandardSQLTypeName.INT64 : StandardSQLTypeName.STRING;
    }

    private static Field fieldOf(final String name, final boolean repeated) {
        final Field.Builder builder = Field.newBuilder(name, sqlTypeOf(name));
        if (name.startsWith("range")) {
            builder.setRangeElementType(FieldElementType.newBuilder().setType("DATE").build());
        }
        return repeated ? builder.setMode(Field.Mode.REPEATED).build() : builder.build();
    }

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

    private static Object contentOf(final Object wrapper) {
        return wrapper instanceof final Optional<?> optional ? optional.orElseNull()
                : wrapper instanceof final Nullable<?> nullable ? nullable.orElseNull()
                        : wrapper instanceof final Holder<?> holder ? holder.value() : ((java.util.Optional<?>) wrapper).orElse(null);
    }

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

    private static <T> T read(final Class<? extends Slot<T>> slotClass, final Field field, final FieldValue cell) {
        final FieldList fields = FieldList.of(field.toBuilder().setName("value").build());
        final FieldValueList row = FieldValueList.of(List.of(cell), fields);
        final T value = BigQueryExecutor.toEntity(fields, row, slotClass).getValue();
        final String label = slotClass.getSimpleName();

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

    public record CellsRecord(Optional<String> rangeString, Holder<StringBuilder> rangeStringBuilder, Nullable<byte[]> bytesBytes,
            java.util.Optional<ByteBuffer> bytesByteBuffer, Optional<Instant> tsInstant, Holder<java.sql.Timestamp> tsSqlTimestamp,
            Nullable<com.google.cloud.Timestamp> tsGoogleTimestamp, java.util.Optional<java.sql.Time> timeSqlTime,
            Optional<com.google.cloud.Date> dateGoogleDate, Holder<Long> intLong, Nullable<Object> tsObject) {
    }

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
    public static class ItemBox<T> {
        private T item;
    }

    @Data
    public static class FieldABox<T> {
        private T a;
    }

    @Data
    public static class StructWrappers {
        private Optional<Visit> visit;
        private Optional<ItemBox<Instant>> box;
        private Nullable<Map<String, Long>> counts;
        private Holder<List<Long>> numbers;
        private java.util.Optional<Long[]> array;
        private Optional<FieldValueList> raw;
        private Optional<Long> single;
        private Optional<Optional<Visit>> nested;
    }

    public record StructRecord(Optional<Visit> visit, Optional<ItemBox<Instant>> box, Nullable<Map<String, Long>> counts, Holder<List<Long>> numbers) {
    }

    @Data
    public static class StructElements {
        private List<Optional<Visit>> visits;
        private Optional<List<Visit>> visitList;
        private Holder<Visit[]> visitArray;
        private Nullable<List<java.util.Optional<ItemBox<Instant>>>> boxes;
    }

    @Data
    public static class ObjectWrappers {
        private Optional<Object> any;
    }

    @Data
    public static class ValueLists {
        private List<List<Long>> plain;
        private Long[][] plainArray;
        private Optional<List<List<Long>>> wrapped;
        private List<Optional<List<Long>>> elements;
        private Holder<Long[][]> array;
        private Nullable<List<Long[]>> arrays;
        private java.util.Optional<List<List<Long>>> javaOptional;
    }

    public record ValueListRecord(List<List<Long>> plain, Optional<List<List<Long>>> wrapped, List<Optional<List<Long>>> elements, Holder<Long[][]> array) {
    }

    @Data
    public static class RawValues {
        private FieldValueList plain;
        private Optional<FieldValueList> wrapped;
        private Holder<FieldValueList> held;
        private Optional<String[]> texts;
        private Holder<Object[]> objects;
    }

    @Data
    public static class IterableElements {
        private List<Iterable<Object>> plain;
        private List<Optional<Iterable<Object>>> wrapped;
    }

    @Data
    public static class NestedObjectWrappers {
        private Optional<Object> plain;
        private Optional<Optional<Object>> nested;
        private Nullable<Holder<Object>> nullableHolder;
        private java.util.Optional<Optional<Object>> javaOptional;
    }

    public record NestedObjectWrapperRecord(Optional<Optional<Object>> nested, Nullable<Holder<Object>> nullableHolder) {
    }

    @Data
    public static class WrapperArrays {
        private Optional<FieldABox<Long>>[] records;
        private Optional<Long>[] numbers;
        private Long[] plainNumbers;
        private Holder<Instant>[] stamps;
        private Instant[] plainStamps;
        private Optional<List<Long>>[] lists;
        private Nullable<byte[]>[] blobs;
        private java.util.Optional<Long>[] javaOptionals;
        private Optional<Optional<Object>>[] nested;
        private Optional<Object>[] objects;
    }

    public record WrapperArrayRecord(Optional<Long>[] numbers, Holder<Instant>[] stamps, Optional<List<Long>>[] lists) {
    }

    @Data
    public static class ParameterizedArrays {
        private List<Long>[] lists;
        private Set<Long>[] sets;
        private Map<String, Long>[] maps;
        private FieldABox<Long>[] boxes;
        private List<Long>[][] nested;
        private Long[] plain;
    }

    public record ParameterizedArrayRecord(List<Long>[] lists, FieldABox<Long>[] boxes) {
    }

    @Data
    public static class IterableHolders {
        private Nullable<Iterable<Long>> nullable;
        private Holder<Iterable<Long>> holder;
        private java.util.Optional<Iterable<Long>> jdk;
        private Set<Iterable<Long>> longSet;
        private Iterable<Object> plain;
        private Optional<Iterable<Object>> wrapped;
        private Optional<Iterable<Long>> numbers;
        private List<Iterable<Object>> list;
        private List<Optional<Iterable<Object>>> wrappedList;
        private Iterable<Object>[] plainArray;
        private Optional<Iterable<Object>>[] wrappedArray;
        private Iterable<Long>[] longArray;
        private Map<String, Iterable<Long>> longMap;
        private List<Iterable<Long>> longList;
    }

    @Data
    public static class DecodedIterables {
        private Iterable<com.google.cloud.Date> dates;
        private List<com.google.cloud.Date> dateList;
        private Optional<Iterable<com.google.cloud.Date>> optionalDates;
        private Iterable<Instant> stamps;
        private List<Instant> stampList;
        private Iterable<java.sql.Time> times;
        private Iterable<byte[]> blobs;
        private Iterable<List<Long>> rows;
        private List<List<Long>> rowList;
        private Iterable<com.google.cloud.Date>[] dateArray;
        private Map<String, Iterable<com.google.cloud.Date>> dateMap;
    }
}
