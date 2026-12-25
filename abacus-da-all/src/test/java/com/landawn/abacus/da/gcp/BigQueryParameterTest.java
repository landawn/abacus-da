package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.sql.Time;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.mockito.ArgumentCaptor;

import com.google.cloud.bigquery.FieldElementType;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryParameterValue;
import com.google.cloud.bigquery.Range;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.OptionalBoolean;
import com.landawn.abacus.util.u.OptionalByte;
import com.landawn.abacus.util.u.OptionalChar;
import com.landawn.abacus.util.u.OptionalDouble;
import com.landawn.abacus.util.u.OptionalFloat;
import com.landawn.abacus.util.u.OptionalInt;
import com.landawn.abacus.util.u.OptionalLong;
import com.landawn.abacus.util.u.OptionalShort;

/**
 * Parameter conversion contracts for {@link BigQueryExecutor#buildQueryParameterValue(Object...)} and entity write parameter binding.
 */
public class BigQueryParameterTest extends BigQueryExecutorTestSupport {

    private static final long SAMPLE_MILLIS = 1_718_900_000_123L;

    // ---------------------------------------------------------------------------------------------------------------------
    // Empty, null, and pre-built QueryParameterValue inputs
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void buildQueryParameterValueWithEmptyParameters() {
        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue();

        assertNotNull(values);
        assertEquals(0, values.size());
    }

    @Test
    public void buildQueryParameterValueWithNullArrayReturnsEmptyList() {
        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue((Object[]) null);
        assertNotNull(values);
        assertEquals(0, values.size());
    }

    @Test
    public void buildQueryParameterValueRejectsUntypedNull() {
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.buildQueryParameterValue("abc", null));
    }

    @Test
    public void buildQueryParameterValueAcceptsTypedNull() {
        final QueryParameterValue typedNull = QueryParameterValue.int64((Long) null);

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(typedNull);

        assertEquals(1, values.size());
        assertSame(typedNull, values.get(0));
    }

    @Test
    public void buildQueryParameterValueUnwrapsWrappedQueryParameterValue() {
        final QueryParameterValue intParam = QueryParameterValue.int64(42L);
        final QueryParameterValue strParam = QueryParameterValue.string("hello");
        final QueryParameterValue typedNull = QueryParameterValue.int64((Long) null);

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(java.util.Optional.of(intParam),
                com.landawn.abacus.util.u.Optional.of(strParam), Nullable.of(intParam), Holder.of(strParam), java.util.Optional.of(Holder.of(typedNull)));

        assertEquals(5, values.size());
        assertSame(intParam, values.get(0));
        assertSame(strParam, values.get(1));
        assertSame(intParam, values.get(2));
        assertSame(strParam, values.get(3));
        assertSame(typedNull, values.get(4));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Scalar, numeric, binary, range, and complex types
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void buildQueryParameterValueWithDifferentTypes() {
        final Object[] parameters = new Object[] { "string", true, 'c', (byte) 1, (short) 2, 3, 4L, 5.0f, 6.0d, new BigDecimal("7.0"), new java.util.Date(),
                new byte[] { 1, 2, 3 } };

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(parameters);

        assertNotNull(values);
        assertEquals(parameters.length, values.size());
    }

    @Test
    public void buildQueryParameterValueExactNumericParameterValues() {
        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue((byte) 1, (short) 2, 3, 4L, 5.5f, 6.25d);

        assertEquals(6, values.size());
        assertEquals(StandardSQLTypeName.INT64, values.get(0).getType());
        assertEquals("1", values.get(0).getValue());
        assertEquals(StandardSQLTypeName.INT64, values.get(1).getType());
        assertEquals("2", values.get(1).getValue());
        assertEquals(StandardSQLTypeName.INT64, values.get(2).getType());
        assertEquals("3", values.get(2).getValue());
        assertEquals(StandardSQLTypeName.INT64, values.get(3).getType());
        assertEquals("4", values.get(3).getValue());
        assertEquals(StandardSQLTypeName.FLOAT64, values.get(4).getType());
        assertEquals("5.5", values.get(4).getValue());
        assertEquals(StandardSQLTypeName.FLOAT64, values.get(5).getType());
        assertEquals("6.25", values.get(5).getValue());
    }

    @Test
    public void buildQueryParameterValueByteBufferBindsRemainingBytesWithoutConsuming() {
        final ByteBuffer buffer = ByteBuffer.wrap(new byte[] { 9, 1, 2, 3 });
        buffer.get(); // position 1: remaining bytes are {1, 2, 3}

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(buffer);

        assertEquals(StandardSQLTypeName.BYTES, values.get(0).getType());
        assertEquals(QueryParameterValue.bytes(new byte[] { 1, 2, 3 }).getValue(), values.get(0).getValue());
        assertEquals(1, buffer.position());
    }

    @Test
    public void buildQueryParameterValueRangeBindsAsNativeRange() {
        final FieldElementType dateType = FieldElementType.newBuilder().setType("DATE").build();
        final Range range = Range.of("[2024-01-01, UNBOUNDED)", dateType);

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(range);

        assertEquals(1, values.size());
        assertEquals(StandardSQLTypeName.RANGE, values.get(0).getType());
        assertEquals(QueryParameterValue.range(range).getValue(), values.get(0).getValue());
    }

    @Test
    public void buildQueryParameterValueWithComplexTypes() {
        final List<String> list = Arrays.asList("a", "b", "c");
        final Map<String, Object> map = new HashMap<>();
        map.put("key", "value");
        final TestEntity entity = new TestEntity();
        entity.setId(1);

        final Object[] parameters = new Object[] { list, map, entity, new String[] { "x", "y" } };

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(parameters);

        assertNotNull(values);
        assertEquals(parameters.length, values.size());
    }

    @Test
    public void collectionsAndArraysBindAsJson() {
        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(List.of(1, 2), new String[] { "a" }, new int[] { 3 });

        for (final QueryParameterValue value : values) {
            assertEquals(StandardSQLTypeName.JSON, value.getType());
        }
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Temporal & locale-independent formatting
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void buildQueryParameterValueWithSqlTypes() {
        final Object[] params = new Object[] { java.sql.Date.valueOf("2024-01-01"), Time.valueOf("12:34:56"), new java.sql.Timestamp(1000L),
                com.google.cloud.Timestamp.ofTimeSecondsAndNanos(1L, 0) };

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(params);
        assertEquals(4, values.size());
        assertEquals(StandardSQLTypeName.DATE, values.get(0).getType());
        assertEquals("2024-01-01", values.get(0).getValue());
        assertEquals(StandardSQLTypeName.TIME, values.get(1).getType());
        assertEquals("12:34:56.000000", values.get(1).getValue());
        assertEquals(StandardSQLTypeName.TIMESTAMP, values.get(2).getType());
        assertEquals(QueryParameterValue.timestamp(1_000_000L).getValue(), values.get(2).getValue());
        assertEquals(QueryParameterValue.timestamp(1_000_000L).getValue(), values.get(3).getValue());
    }

    @Test
    public void buildQueryParameterValueWithUtilDateUsesTimestampMicros() {
        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(new java.util.Date(1000L));

        assertEquals(1, values.size());
        assertEquals(StandardSQLTypeName.TIMESTAMP, values.get(0).getType());
        assertEquals(QueryParameterValue.timestamp(1_000_000L).getValue(), values.get(0).getValue());
    }

    @Test
    public void buildQueryParameterValueWithGoogleTimestampPreservesMicros() {
        final com.google.cloud.Timestamp ts = com.google.cloud.Timestamp.ofTimeSecondsAndNanos(1_700_000_000L, 123_456_000);

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(ts);

        assertEquals(1, values.size());
        assertEquals(StandardSQLTypeName.TIMESTAMP, values.get(0).getType());
        assertEquals(QueryParameterValue.timestamp(1_700_000_000_123_456L).getValue(), values.get(0).getValue());
    }

    @Test
    public void buildQueryParameterValueWithGoogleDate() {
        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(com.google.cloud.Date.fromYearMonthDay(2024, 1, 1));
        assertEquals(1, values.size());
        assertEquals(StandardSQLTypeName.DATE, values.get(0).getType());
        assertEquals("2024-01-01", values.get(0).getValue());
    }

    @Test
    public void localDateParameterBindsAsItsText() {
        final LocalDate date = LocalDate.of(2026, 11, 1);

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(date);

        assertEquals(1, values.size());
        assertEquals(StandardSQLTypeName.STRING, values.get(0).getType());
        assertEquals("2026-11-01", values.get(0).getValue());
    }

    @Test
    public void calendarParameterBindsAsTimestamp() {
        final QueryParameterValue expected = QueryParameterValue.timestamp(SAMPLE_MILLIS * 1000L);
        final GregorianCalendar laCalendar = new GregorianCalendar(TimeZone.getTimeZone("America/Los_Angeles"));
        laCalendar.setTimeInMillis(SAMPLE_MILLIS);

        for (final Calendar value : Arrays.asList(laCalendar, Calendar.getInstance(TimeZone.getTimeZone("UTC")))) {
            value.setTimeInMillis(SAMPLE_MILLIS);
            final QueryParameterValue actual = BigQueryExecutor.buildQueryParameterValue(value).get(0);

            assertEquals(StandardSQLTypeName.TIMESTAMP, actual.getType());
            assertEquals(expected.getValue(), actual.getValue());
        }

        assertEquals(BigQueryExecutor.buildQueryParameterValue(new java.util.Date(SAMPLE_MILLIS)).get(0).getValue(),
                BigQueryExecutor.buildQueryParameterValue(laCalendar).get(0).getValue());
    }

    @Test
    @ResourceLock(Resources.LOCALE)
    public void timeParametersUseAsciiDigitsRegardlessOfDefaultLocale() {
        final Locale original = Locale.getDefault(Locale.Category.FORMAT);

        try {
            Locale.setDefault(Locale.Category.FORMAT, Locale.forLanguageTag("ar-EG"));

            for (final int millis : new int[] { 0, 7, 123, 999 }) {
                final Time time = Time.valueOf("12:34:56");
                time.setTime(time.getTime() + millis);
                final String expected = String.format(Locale.ROOT, "12:34:56.%03d000", millis);

                assertEquals(expected, BigQueryExecutor.buildQueryParameterValue(time).get(0).getValue());
            }
        } finally {
            Locale.setDefault(Locale.Category.FORMAT, original);
        }
    }

    @Test
    @ResourceLock(Resources.LOCALE)
    public void preEpochTimeParametersKeepMillisecondsInLocalizedJvm() {
        final Locale original = Locale.getDefault(Locale.Category.FORMAT);

        try {
            Locale.setDefault(Locale.Category.FORMAT, Locale.forLanguageTag("ar-EG"));
            final long[] epochs = { -1001L, -1000L, -993L, -1L, 0L };
            final String[] fractions = { "999000", "000000", "007000", "999000", "000000" };

            for (int i = 0; i < epochs.length; i++) {
                final Time time = new Time(epochs[i]);
                assertEquals(time + "." + fractions[i], BigQueryExecutor.buildQueryParameterValue(time).get(0).getValue());
                assertEquals(epochs[i], time.getTime());
            }
        } finally {
            Locale.setDefault(Locale.Category.FORMAT, original);
        }
    }

    @Test
    @ResourceLock(Resources.LOCALE)
    public void googleCloudDateParametersUseAsciiDigitsRegardlessOfDefaultLocale() {
        final Locale original = Locale.getDefault(Locale.Category.FORMAT);

        try {
            final List<Executable> checks = new ArrayList<>();

            for (final String tag : new String[] { "ar-EG", "fa-IR", "th-TH-u-nu-thai", "hi-IN-u-nu-deva" }) {
                checks.add(() -> {
                    Locale.setDefault(Locale.Category.FORMAT, Locale.forLanguageTag(tag));

                    final QueryParameterValue value = BigQueryExecutor.buildQueryParameterValue(com.google.cloud.Date.fromYearMonthDay(2024, 1, 5)).get(0);

                    assertEquals("2024-01-05", value.getValue(), tag);
                    assertEquals(StandardSQLTypeName.DATE, value.getType(), tag);
                });
            }

            checks.add(() -> {
                Locale.setDefault(Locale.Category.FORMAT, Locale.forLanguageTag("ar-EG"));
                assertEquals("0099-12-31", BigQueryExecutor.buildQueryParameterValue(com.google.cloud.Date.fromYearMonthDay(99, 12, 31)).get(0).getValue());
            });

            assertAll(checks);
        } finally {
            Locale.setDefault(Locale.Category.FORMAT, original);
        }
    }

    @Test
    @ResourceLock(Resources.LOCALE)
    public void googleCloudDateParameterTextIsUnchangedUnderAsciiLocalesAndRejectsFiveDigitYear() {
        final Locale original = Locale.getDefault(Locale.Category.FORMAT);

        try {
            final List<Executable> checks = new ArrayList<>();

            for (final Locale locale : new Locale[] { Locale.US, Locale.ROOT }) {
                for (final int[] ymd : new int[][] { { 1, 1, 1 }, { 999, 12, 31 }, { 2024, 2, 29 }, { 9999, 12, 31 } }) {
                    checks.add(() -> {
                        Locale.setDefault(Locale.Category.FORMAT, locale);
                        final com.google.cloud.Date date = com.google.cloud.Date.fromYearMonthDay(ymd[0], ymd[1], ymd[2]);

                        assertEquals(date.toString(), BigQueryExecutor.buildQueryParameterValue(date).get(0).getValue(), locale + " " + date);
                    });
                }
            }

            checks.add(() -> {
                Locale.setDefault(Locale.Category.FORMAT, Locale.US);
                assertThrows(IllegalArgumentException.class,
                        () -> BigQueryExecutor.buildQueryParameterValue(com.google.cloud.Date.fromYearMonthDay(10000, 1, 1)));
            });

            assertAll(checks);
        } finally {
            Locale.setDefault(Locale.Category.FORMAT, original);
        }
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Value wrappers, primitive optionals, and entity write typed NULLs
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void textAndEmptyValueWrappersBindAsString() {
        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(java.util.Optional.of(BigInteger.TWO),
                com.landawn.abacus.util.u.Optional.of("x"), java.util.Optional.empty(), com.landawn.abacus.util.u.Optional.empty(), Nullable.empty(),
                BigInteger.TEN);

        for (final QueryParameterValue value : values) {
            assertEquals(StandardSQLTypeName.STRING, value.getType());
        }

        assertEquals("2", values.get(0).getValue());
        assertEquals("x", values.get(1).getValue());
        assertNull(values.get(2).getValue());
        assertNull(values.get(3).getValue());
        assertNull(values.get(4).getValue());
        assertEquals("10", values.get(5).getValue());
    }

    @Test
    public void wrappedBufferAndRangeBindAsBareValues() {
        final ByteBuffer buffer = ByteBuffer.wrap(new byte[] { 9, 1, 2, 3 });
        buffer.get();
        final FieldElementType dateType = FieldElementType.newBuilder().setType("DATE").build();
        final Range range = Range.of("[2024-01-01, UNBOUNDED)", dateType);

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(com.landawn.abacus.util.u.Optional.of(buffer),
                java.util.Optional.of(Holder.of(buffer)), Nullable.of(range));

        for (final QueryParameterValue value : values.subList(0, 2)) {
            assertEquals(StandardSQLTypeName.BYTES, value.getType());
            assertEquals("AQID", value.getValue());
        }
        assertEquals(1, buffer.position());
        assertEquals(StandardSQLTypeName.RANGE, values.get(2).getType());
        assertEquals(range, values.get(2).getRangeValues());
    }

    @Test
    public void wrappedByteArrayAndCalendarBindAsBareValues() {
        final Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone("America/Los_Angeles"));
        calendar.setTimeInMillis(1_500);

        for (final Object bare : new Object[] { new byte[] { 1, 2, 3 }, calendar }) {
            final QueryParameterValue expected = BigQueryExecutor.buildQueryParameterValue(bare).get(0);

            assertEquals(bare == calendar ? StandardSQLTypeName.TIMESTAMP : StandardSQLTypeName.BYTES, expected.getType());
            assertEquals(Collections.nCopies(2, expected),
                    BigQueryExecutor.buildQueryParameterValue(com.landawn.abacus.util.u.Optional.of(bare), java.util.Optional.of(Holder.of(bare))));
        }
    }

    @Test
    public void wrappersBindAsTheirContent() {
        final TestEntity bean = new TestEntity();
        bean.setId(7);
        final Time time = new Time(Time.valueOf("12:34:56").getTime() + 789);
        final Object[] contents = { "text", 'c', new StringBuilder("text"), true, (byte) 1, (short) 2, 3, 4L, 5.5f, 6.25d, new BigDecimal("7.125"),
                new BigInteger("8"), new java.util.Date(1_234), java.sql.Date.valueOf("2024-01-01"), time, new java.sql.Timestamp(1_234),
                com.google.cloud.Date.fromYearMonthDay(2024, 1, 1), com.google.cloud.Timestamp.ofTimeSecondsAndNanos(1, 123_456_000), LocalDate.of(2024, 1, 1),
                UUID.fromString("00000000-0000-0001-0000-000000000002"), Color.RED, List.of(1L, 2L), new long[] { 1, 2 }, Map.of("key", 1), bean };

        for (final Object content : contents) {
            final QueryParameterValue expected = BigQueryExecutor.buildQueryParameterValue(content).get(0);
            final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(java.util.Optional.of(content),
                    com.landawn.abacus.util.u.Optional.of(content), Nullable.of(content), Holder.of(content), java.util.Optional.of(Holder.of(content)));

            assertEquals(Collections.nCopies(5, expected), values, content.getClass().getName());
        }

        assertEquals(List.of(QueryParameterValue.int64(4L), QueryParameterValue.bool(true), QueryParameterValue.time("12:34:56.789000")),
                BigQueryExecutor.buildQueryParameterValue(com.landawn.abacus.util.u.Optional.of(4L), java.util.Optional.of(true), Nullable.of(time)));
    }

    @Test
    public void primitiveOptionalsBindAsTheirContent() {
        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(java.util.OptionalInt.of(1), java.util.OptionalLong.of(2),
                java.util.OptionalDouble.of(2.5), OptionalByte.of((byte) 3), OptionalShort.of((short) 4), OptionalInt.of(5), OptionalLong.of(6),
                OptionalFloat.of(1.5f), OptionalDouble.of(3.5), OptionalBoolean.of(true), OptionalChar.of('c'), java.util.Optional.of(OptionalLong.of(7)));

        assertEquals(
                List.of(QueryParameterValue.int64(1), QueryParameterValue.int64(2), QueryParameterValue.float64(2.5), QueryParameterValue.int64(3),
                        QueryParameterValue.int64(4), QueryParameterValue.int64(5), QueryParameterValue.int64(6), QueryParameterValue.float64(1.5f),
                        QueryParameterValue.float64(3.5), QueryParameterValue.bool(true), QueryParameterValue.string("c"), QueryParameterValue.int64(7)),
                values);
    }

    @Test
    public void emptyWrappersBindNull() {
        final QueryParameterValue int64 = QueryParameterValue.int64((Long) null);
        final QueryParameterValue float64 = QueryParameterValue.float64((Double) null);

        assertEquals(
                List.of(int64, int64, float64, int64, int64, int64, int64, float64, float64, QueryParameterValue.bool(null), QueryParameterValue.string(null)),
                BigQueryExecutor.buildQueryParameterValue(java.util.OptionalInt.empty(), java.util.OptionalLong.empty(), java.util.OptionalDouble.empty(),
                        OptionalByte.empty(), OptionalShort.empty(), OptionalInt.empty(), OptionalLong.empty(), OptionalFloat.empty(), OptionalDouble.empty(),
                        OptionalBoolean.empty(), OptionalChar.empty()));

        for (final Object empty : new Object[] { java.util.Optional.empty(), com.landawn.abacus.util.u.Optional.empty(), Nullable.empty(), new Holder<>(),
                java.util.Optional.of(java.util.Optional.empty()) }) {
            assertEquals(List.of(QueryParameterValue.string(null)), BigQueryExecutor.buildQueryParameterValue(empty));
        }
    }

    @Test
    public void entityWritesTypeEmptyWrappersByTheirDeclaration() throws Exception {
        final WrappedRow empty = new WrappedRow(1, java.util.Optional.empty(), com.landawn.abacus.util.u.Optional.empty(), Nullable.empty(), new Holder<>(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.of(java.util.Optional.empty()), java.util.Optional.empty(),
                OptionalLong.empty());
        final List<StandardSQLTypeName> types = List.of(StandardSQLTypeName.INT64, StandardSQLTypeName.FLOAT64, StandardSQLTypeName.BOOL,
                StandardSQLTypeName.BIGNUMERIC, StandardSQLTypeName.DATE, StandardSQLTypeName.TIME, StandardSQLTypeName.TIMESTAMP, StandardSQLTypeName.BYTES,
                StandardSQLTypeName.STRING, StandardSQLTypeName.STRING, StandardSQLTypeName.JSON, StandardSQLTypeName.INT64, StandardSQLTypeName.STRING,
                StandardSQLTypeName.INT64);
        final List<QueryParameterValue> nulls = types.stream().map(type -> QueryParameterValue.of((String) null, type)).toList();
        final QueryParameterValue id = QueryParameterValue.int64(1L);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        executor.insert(empty);
        executor.update(empty);

        final ArgumentCaptor<QueryJobConfiguration> jobs = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery, times(2)).query(jobs.capture());
        final List<QueryParameterValue> inserted = new ArrayList<>(List.of(id));
        inserted.addAll(nulls);
        final List<QueryParameterValue> updated = new ArrayList<>(nulls);
        updated.add(id);
        assertEquals(inserted, jobs.getAllValues().get(0).getPositionalParameters());
        assertEquals(updated, jobs.getAllValues().get(1).getPositionalParameters());
    }

    @Test
    public void emptyAndPresentMappedBuffersUseBytesForEntityWrites() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        final MappedByteBuffer buffer = (MappedByteBuffer) ByteBuffer.allocateDirect(3);
        buffer.put(new byte[] { 9, 1, 2 }).flip().get();

        final BinaryRow empty = new BinaryRow(1, java.util.Optional.empty());
        final BinaryRow present = new BinaryRow(1, java.util.Optional.of(buffer));
        executor.insert(empty);
        executor.update(empty);
        executor.insert(present);
        executor.update(present);

        final ArgumentCaptor<QueryJobConfiguration> jobs = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery, times(4)).query(jobs.capture());
        final QueryParameterValue id = QueryParameterValue.int64(1L);
        final QueryParameterValue absent = QueryParameterValue.of((String) null, StandardSQLTypeName.BYTES);
        final QueryParameterValue bytes = QueryParameterValue.bytes(new byte[] { 1, 2 });
        assertEquals(List.of(List.of(id, absent), List.of(absent, id), List.of(id, bytes), List.of(bytes, id)),
                jobs.getAllValues().stream().map(QueryJobConfiguration::getPositionalParameters).toList());
        assertEquals(1, buffer.position());
    }

    @Test
    public void emptyWrapperOfAnOpenDeclarationBindsTheClosestNull() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        final List<StandardSQLTypeName> others = List.of(StandardSQLTypeName.BOOL, StandardSQLTypeName.INT64, StandardSQLTypeName.INT64,
                StandardSQLTypeName.JSON, StandardSQLTypeName.INT64, StandardSQLTypeName.STRING, StandardSQLTypeName.STRING, StandardSQLTypeName.STRING,
                StandardSQLTypeName.STRING);
        final Map<Measure<?>, StandardSQLTypeName> amounts = Map.<Measure<?>, StandardSQLTypeName> of(new Measure<Integer>(), StandardSQLTypeName.INT64,
                new RawMeasure(), StandardSQLTypeName.INT64, new DoubleMeasure(), StandardSQLTypeName.FLOAT64);

        for (final Map.Entry<Measure<?>, StandardSQLTypeName> entry : amounts.entrySet()) {
            clearInvocations(mockBigQuery);
            executor.insert(entry.getKey());

            final ArgumentCaptor<QueryJobConfiguration> job = ArgumentCaptor.forClass(QueryJobConfiguration.class);
            verify(mockBigQuery).query(job.capture());
            final List<QueryParameterValue> expected = new ArrayList<>(List.of(QueryParameterValue.int64(1L)));
            expected.add(QueryParameterValue.of((String) null, entry.getValue()));
            others.forEach(type -> expected.add(QueryParameterValue.of((String) null, type)));
            assertEquals(expected, job.getValue().getPositionalParameters(), entry.getKey().getClass().getName());
        }
    }

    @Test
    public void mapEntityBindsAnEmptyWrapperEntryAsStringNull() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        final MapRow row = new MapRow();
        row.put("count", java.util.Optional.empty());

        executor.insert(row);

        final ArgumentCaptor<QueryJobConfiguration> job = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(job.capture());
        assertEquals(List.of(QueryParameterValue.string(null)), job.getValue().getPositionalParameters());
    }

    @Test
    public void cyclicHolderPropertyIsRejectedBeforeTheQuery() throws Exception {
        final Holder<Object> cycle = new Holder<>();
        cycle.setValue(java.util.Optional.of(cycle));
        final Measure<Long> entity = new Measure<>();
        entity.undeclared = cycle;

        assertThrows(IllegalArgumentException.class, () -> executor.insert(entity));
        assertThrows(IllegalArgumentException.class, () -> executor.update(entity));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.buildQueryParameterValue(cycle));
        verify(mockBigQuery, times(0)).query(any(QueryJobConfiguration.class));
    }

    @Test
    public void wrappedConditionValueBindsAsItsContent() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        executor.update(TestEntity.class, Map.of("name", java.util.Optional.of("new")), Filters.eq("id", java.util.Optional.of(5)));

        final ArgumentCaptor<QueryJobConfiguration> job = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(job.capture());
        assertEquals(List.of(QueryParameterValue.string("new"), QueryParameterValue.int64(5)), job.getValue().getPositionalParameters());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Fixture types
    // ---------------------------------------------------------------------------------------------------------------------

    private enum Color {
        RED
    }

    public record WrappedRow(@Id long id, java.util.Optional<Long> count, com.landawn.abacus.util.u.Optional<Double> ratio, Nullable<Boolean> flag,
            Holder<BigDecimal> amount, java.util.Optional<java.sql.Date> day, java.util.Optional<Time> time, java.util.Optional<Calendar> at,
            java.util.Optional<byte[]> bytes, java.util.Optional<String> name, java.util.Optional<LocalDate> localDay, java.util.Optional<List<Long>> numbers,
            java.util.Optional<java.util.Optional<Long>> nested, java.util.Optional<Object> any, OptionalLong primitive) {
    }

    public record BinaryRow(@Id long id, java.util.Optional<MappedByteBuffer> payload) {
    }

    public static class Measure<N extends Number> {
        @Id
        public long id = 1;
        @Column(name = "flag")
        public com.landawn.abacus.util.u.Optional<N> amount = com.landawn.abacus.util.u.Optional.empty();
        @Column(name = "amount")
        public com.landawn.abacus.util.u.Optional<Boolean> flag = com.landawn.abacus.util.u.Optional.empty();
        public java.util.Optional<Number> number = java.util.Optional.empty();
        public java.util.Optional<? extends Number> bounded = java.util.Optional.empty();
        public java.util.Optional<Iterable<Long>> iterable = java.util.Optional.empty();
        public java.util.Optional<java.util.OptionalLong> primitive = java.util.Optional.empty();
        public java.util.Optional<Range> range = java.util.Optional.empty();
        public java.util.Optional<QueryParameterValue> parameter = java.util.Optional.empty();
        public java.util.Optional<?> wildcard = java.util.Optional.empty();
        public Object undeclared = java.util.Optional.empty();
        public com.landawn.abacus.util.u.Optional<Long> absent;
    }

    @SuppressWarnings("rawtypes")
    public static class RawMeasure extends Measure {
    }

    public static class DoubleMeasure extends Measure<Double> {
    }

    @Entity
    public static class MapRow extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        private java.util.Optional<Long> count;

        public java.util.Optional<Long> getCount() {
            return count;
        }

        public void setCount(final java.util.Optional<Long> count) {
            this.count = count;
        }
    }
}
