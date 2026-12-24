package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryParameterValue;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.u.OptionalBoolean;
import com.landawn.abacus.util.u.OptionalByte;
import com.landawn.abacus.util.u.OptionalChar;
import com.landawn.abacus.util.u.OptionalDouble;
import com.landawn.abacus.util.u.OptionalFloat;
import com.landawn.abacus.util.u.OptionalInt;
import com.landawn.abacus.util.u.OptionalLong;
import com.landawn.abacus.util.u.OptionalShort;

public class BigQueryParameterTest extends BigQueryExecutorTestSupport {

    //    @Test
    //    public void testExecuteWithExceptionHandling() throws Exception {
    //        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenThrow(new JobException("Test exception"));
    //
    //        assertThrows(RuntimeException.class, () -> {
    //            executor.execute("SELECT * FROM test_table", new Object[0]);
    //        });
    //    }

    @Test
    public void testBuildQueryParameterValueWithDifferentTypes() {
        Object[] parameters = new Object[] { "string", true, 'c', (byte) 1, (short) 2, 3, 4L, 5.0f, 6.0d, new BigDecimal("7.0"), new java.util.Date(),
                new byte[] { 1, 2, 3 } };

        List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(parameters);

        assertNotNull(values);
        assertEquals(parameters.length, values.size());
    }

    @Test
    public void testBuildQueryParameterValueWithEmptyParameters() {
        List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue();

        assertNotNull(values);
        assertEquals(0, values.size());
    }

    @Test
    public void testBuildQueryParameterValueWithComplexTypes() {
        List<String> list = Arrays.asList("a", "b", "c");
        Map<String, Object> map = new HashMap<>();
        map.put("key", "value");
        TestEntity entity = new TestEntity();
        entity.setId(1);

        Object[] parameters = new Object[] { list, map, entity, new String[] { "x", "y" } };

        List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(parameters);

        assertNotNull(values);
        assertEquals(parameters.length, values.size());
    }

    @Test
    public void testBuildQueryParameterValueRejectsUntypedNull() {
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.buildQueryParameterValue("abc", null));
    }

    @Test
    public void testBuildQueryParameterValueAcceptsTypedNull() {
        final QueryParameterValue typedNull = QueryParameterValue.int64((Long) null);

        List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(typedNull);

        assertEquals(1, values.size());
        assertTrue(values.get(0) == typedNull);
    }

    // ---------- buildQueryParameterValue: additional type coverage ----------

    @Test
    public void testBuildQueryParameterValueWithSqlTypes() {
        // Drives the java.sql.Date / Time / Timestamp branches and com.google.cloud.Timestamp.
        Object[] params = new Object[] { java.sql.Date.valueOf("2024-01-01"), java.sql.Time.valueOf("12:34:56"), new java.sql.Timestamp(1000L),
                com.google.cloud.Timestamp.ofTimeSecondsAndNanos(1L, 0) };

        List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(params);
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
    public void testBuildQueryParameterValueWithUtilDateUsesTimestampMicros() {
        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(new java.util.Date(1000L));

        assertEquals(1, values.size());
        assertEquals(StandardSQLTypeName.TIMESTAMP, values.get(0).getType());
        assertEquals(QueryParameterValue.timestamp(1_000_000L).getValue(), values.get(0).getValue());
    }

    /**
     * Regression: binding a com.google.cloud.Timestamp previously went through toDate().getTime(),
     * which truncates to millisecond precision — the microsecond component that BigQuery TIMESTAMP
     * carries was silently dropped (...123456 µs became ...123000 µs), so a WHERE equality on a value
     * read back from BigQuery could fail to match. The binding now computes
     * seconds * 1_000_000 + nanos / 1_000.
     */
    @Test
    public void testBuildQueryParameterValueWithGoogleTimestampPreservesMicros() {
        final com.google.cloud.Timestamp ts = com.google.cloud.Timestamp.ofTimeSecondsAndNanos(1_700_000_000L, 123_456_000);

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(ts);

        assertEquals(1, values.size());
        assertEquals(StandardSQLTypeName.TIMESTAMP, values.get(0).getType());
        // 1_700_000_000 s + 123_456_000 ns == 1_700_000_000_123_456 µs (not ...123_000 µs).
        assertEquals(QueryParameterValue.timestamp(1_700_000_000_123_456L).getValue(), values.get(0).getValue());
    }

    @Test
    public void testBuildQueryParameterValueWithGoogleDate() {
        Object[] params = new Object[] { com.google.cloud.Date.fromYearMonthDay(2024, 1, 1) };
        List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(params);
        assertEquals(1, values.size());
    }

    @Test
    public void testBuildQueryParameterValue_NullParametersArray() {
        // Passing a null array is treated as no parameters.
        List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue((Object[]) null);
        assertNotNull(values);
        assertEquals(0, values.size());
    }

    @Test
    public void testBuildQueryParameterValue_ByteBufferBindsRemainingBytes() {
        final java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(new byte[] { 9, 1, 2, 3 });
        buffer.get(); // position 1: the remaining bytes are {1, 2, 3}

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(buffer);

        assertEquals(StandardSQLTypeName.BYTES, values.get(0).getType());
        assertEquals(QueryParameterValue.bytes(new byte[] { 1, 2, 3 }).getValue(), values.get(0).getValue());
        assertEquals(1, buffer.position()); // not consumed
    }

    @Test
    public void testBuildQueryParameterValue_RangeBindsAsNativeRange() {
        final com.google.cloud.bigquery.FieldElementType dateType = com.google.cloud.bigquery.FieldElementType.newBuilder().setType("DATE").build();
        final com.google.cloud.bigquery.Range range = com.google.cloud.bigquery.Range.of("[2024-01-01, UNBOUNDED)", dateType);

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(range);

        assertEquals(1, values.size());
        assertEquals(StandardSQLTypeName.RANGE, values.get(0).getType());
        assertEquals(QueryParameterValue.range(range).getValue(), values.get(0).getValue());
    }

    @Test
    public void testBuildQueryParameterValue_UnwrapsWrappedQueryParameterValue() {
        final QueryParameterValue intParam = QueryParameterValue.int64(42L);
        final QueryParameterValue strParam = QueryParameterValue.string("hello");
        final QueryParameterValue typedNull = QueryParameterValue.int64((Long) null);

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(java.util.Optional.of(intParam),
                com.landawn.abacus.util.u.Optional.of(strParam), com.landawn.abacus.util.u.Nullable.of(intParam), com.landawn.abacus.util.Holder.of(strParam),
                java.util.Optional.of(com.landawn.abacus.util.Holder.of(typedNull)));

        assertEquals(5, values.size());
        assertSame(intParam, values.get(0));
        assertSame(strParam, values.get(1));
        assertSame(intParam, values.get(2));
        assertSame(strParam, values.get(3));
        assertSame(typedNull, values.get(4));
    }

    @Test
    public void testBuildQueryParameterValue_ExactNumericParameterValues() {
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

    /**
     * The text of a wrapped buffer is empty and that of a wrapped Range is AutoValue's debug text, so an
     * {@code Optional<ByteBuffer>} property read from a BYTES column was written back as an empty STRING.
     */
    @Test
    public void testBuildQueryParameterValue_WrappedBufferAndRangeBindAsBareValues() {
        final java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(new byte[] { 9, 1, 2, 3 });
        buffer.get();
        final com.google.cloud.bigquery.FieldElementType dateType = com.google.cloud.bigquery.FieldElementType.newBuilder().setType("DATE").build();
        final com.google.cloud.bigquery.Range range = com.google.cloud.bigquery.Range.of("[2024-01-01, UNBOUNDED)", dateType);

        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(com.landawn.abacus.util.u.Optional.of(buffer),
                java.util.Optional.of(com.landawn.abacus.util.Holder.of(buffer)), com.landawn.abacus.util.u.Nullable.of(range));

        for (final QueryParameterValue value : values.subList(0, 2)) {
            assertEquals(StandardSQLTypeName.BYTES, value.getType());
            assertEquals("AQID", value.getValue());
        }
        assertEquals(1, buffer.position());
        assertEquals(StandardSQLTypeName.RANGE, values.get(2).getType());
        assertEquals(range, values.get(2).getRangeValues());
    }

    /** The text "[1, 2, 3]" is no BYTES value, and BigQuery cannot coerce a zone id in brackets to a TIMESTAMP. */
    @Test
    public void testBuildQueryParameterValue_WrappedByteArrayAndCalendarBindAsBareValues() {
        final java.util.Calendar calendar = new java.util.GregorianCalendar(java.util.TimeZone.getTimeZone("America/Los_Angeles"));
        calendar.setTimeInMillis(1_500);

        for (final Object bare : new Object[] { new byte[] { 1, 2, 3 }, calendar }) {
            final QueryParameterValue expected = BigQueryExecutor.buildQueryParameterValue(bare).get(0);

            assertEquals(bare == calendar ? StandardSQLTypeName.TIMESTAMP : StandardSQLTypeName.BYTES, expected.getType());
            assertEquals(java.util.Collections.nCopies(2, expected), BigQueryExecutor.buildQueryParameterValue(com.landawn.abacus.util.u.Optional.of(bare),
                    java.util.Optional.of(com.landawn.abacus.util.Holder.of(bare))));
        }
    }

    private enum Color {
        RED
    }

    /** The text of a wrapped number or boolean was a STRING, which BigQuery cannot write to an INT64, FLOAT64 or BOOL column. */
    @Test
    public void testBuildQueryParameterValue_WrappersBindAsTheirContent() {
        final TestEntity bean = new TestEntity();
        bean.setId(7);
        final java.sql.Time time = new java.sql.Time(java.sql.Time.valueOf("12:34:56").getTime() + 789);
        final Object[] contents = { "text", 'c', new StringBuilder("text"), true, (byte) 1, (short) 2, 3, 4L, 5.5f, 6.25d, new BigDecimal("7.125"),
                new java.math.BigInteger("8"), new java.util.Date(1_234), java.sql.Date.valueOf("2024-01-01"), time, new java.sql.Timestamp(1_234),
                com.google.cloud.Date.fromYearMonthDay(2024, 1, 1), com.google.cloud.Timestamp.ofTimeSecondsAndNanos(1, 123_456_000),
                java.time.LocalDate.of(2024, 1, 1), java.util.UUID.fromString("00000000-0000-0001-0000-000000000002"), Color.RED, List.of(1L, 2L),
                new long[] { 1, 2 }, Map.of("key", 1), bean };

        for (final Object content : contents) {
            final QueryParameterValue expected = BigQueryExecutor.buildQueryParameterValue(content).get(0);
            final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(java.util.Optional.of(content),
                    com.landawn.abacus.util.u.Optional.of(content), com.landawn.abacus.util.u.Nullable.of(content), com.landawn.abacus.util.Holder.of(content),
                    java.util.Optional.of(com.landawn.abacus.util.Holder.of(content)));

            assertEquals(java.util.Collections.nCopies(5, expected), values, content.getClass().getName());
        }

        assertEquals(List.of(QueryParameterValue.int64(4L), QueryParameterValue.bool(true), QueryParameterValue.time("12:34:56.789000")), BigQueryExecutor
                .buildQueryParameterValue(com.landawn.abacus.util.u.Optional.of(4L), java.util.Optional.of(true), com.landawn.abacus.util.u.Nullable.of(time)));
    }

    @Test
    public void testBuildQueryParameterValue_PrimitiveOptionalsBindAsTheirContent() {
        final List<QueryParameterValue> values = BigQueryExecutor.buildQueryParameterValue(java.util.OptionalInt.of(1), java.util.OptionalLong.of(2),
                java.util.OptionalDouble.of(2.5), OptionalByte.of((byte) 3), OptionalShort.of((short) 4), OptionalInt.of(5), OptionalLong.of(6),
                OptionalFloat.of(1.5f), OptionalDouble.of(3.5), OptionalBoolean.of(true), OptionalChar.of('c'), java.util.Optional.of(OptionalLong.of(7)));

        assertEquals(
                List.of(QueryParameterValue.int64(1), QueryParameterValue.int64(2), QueryParameterValue.float64(2.5), QueryParameterValue.int64(3),
                        QueryParameterValue.int64(4), QueryParameterValue.int64(5), QueryParameterValue.int64(6), QueryParameterValue.float64(1.5f),
                        QueryParameterValue.float64(3.5), QueryParameterValue.bool(true), QueryParameterValue.string("c"), QueryParameterValue.int64(7)),
                values);
    }

    /** An empty primitive optional names its type. Any other empty wrapper has none to give, and keeps binding a STRING NULL. */
    @Test
    public void testBuildQueryParameterValue_EmptyWrappersBindNull() {
        final QueryParameterValue int64 = QueryParameterValue.int64((Long) null);
        final QueryParameterValue float64 = QueryParameterValue.float64((Double) null);

        assertEquals(
                List.of(int64, int64, float64, int64, int64, int64, int64, float64, float64, QueryParameterValue.bool(null), QueryParameterValue.string(null)),
                BigQueryExecutor.buildQueryParameterValue(java.util.OptionalInt.empty(), java.util.OptionalLong.empty(), java.util.OptionalDouble.empty(),
                        OptionalByte.empty(), OptionalShort.empty(), OptionalInt.empty(), OptionalLong.empty(), OptionalFloat.empty(), OptionalDouble.empty(),
                        OptionalBoolean.empty(), OptionalChar.empty()));

        for (final Object empty : new Object[] { java.util.Optional.empty(), com.landawn.abacus.util.u.Optional.empty(),
                com.landawn.abacus.util.u.Nullable.empty(), new com.landawn.abacus.util.Holder<>(), java.util.Optional.of(java.util.Optional.empty()) }) {
            assertEquals(List.of(QueryParameterValue.string(null)), BigQueryExecutor.buildQueryParameterValue(empty));
        }
    }

    public record WrappedRow(@Id long id, java.util.Optional<Long> count, com.landawn.abacus.util.u.Optional<Double> ratio,
            com.landawn.abacus.util.u.Nullable<Boolean> flag, com.landawn.abacus.util.Holder<BigDecimal> amount, java.util.Optional<java.sql.Date> day,
            java.util.Optional<java.sql.Time> time, java.util.Optional<java.util.Calendar> at, java.util.Optional<byte[]> bytes,
            java.util.Optional<String> name, java.util.Optional<java.time.LocalDate> localDay, java.util.Optional<List<Long>> numbers,
            java.util.Optional<java.util.Optional<Long>> nested, java.util.Optional<Object> any, OptionalLong primitive) {
    }

    /** BigQuery rejects a STRING NULL for an INT64 column, so an empty property binds the NULL of its declared content type. */
    @Test
    public void testEntityWritesTypeEmptyWrappersByTheirDeclaration() throws Exception {
        final WrappedRow empty = new WrappedRow(1, java.util.Optional.empty(), com.landawn.abacus.util.u.Optional.empty(),
                com.landawn.abacus.util.u.Nullable.empty(), new com.landawn.abacus.util.Holder<>(), java.util.Optional.empty(), java.util.Optional.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty(),
                java.util.Optional.of(java.util.Optional.empty()), java.util.Optional.empty(), OptionalLong.empty());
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

    public record BinaryRow(@Id long id, java.util.Optional<java.nio.MappedByteBuffer> payload) {
    }

    @Test
    public void testEmptyAndPresentMappedBuffersUseBytesForEntityWrites() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        final java.nio.MappedByteBuffer buffer = (java.nio.MappedByteBuffer) java.nio.ByteBuffer.allocateDirect(3);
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
        public java.util.Optional<com.google.cloud.bigquery.Range> range = java.util.Optional.empty();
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

    /** BigQuery coerces an INT64 NULL to every numeric column but a STRING NULL to none. Reads resolve a type variable by its bound too. */
    @Test
    public void testEmptyWrapperOfAnOpenDeclarationBindsTheClosestNull() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        final List<StandardSQLTypeName> others = List.of(StandardSQLTypeName.BOOL, StandardSQLTypeName.INT64, StandardSQLTypeName.INT64,
                StandardSQLTypeName.JSON, StandardSQLTypeName.INT64, StandardSQLTypeName.STRING, StandardSQLTypeName.STRING, StandardSQLTypeName.STRING,
                StandardSQLTypeName.STRING);
        // Eclipse infers the raw key type from RawMeasure without the explicit type arguments.
        final Map<Measure<?>, StandardSQLTypeName> amounts = Map.<Measure<?>, StandardSQLTypeName> of(new Measure<Integer>(), StandardSQLTypeName.INT64,
                new RawMeasure(), StandardSQLTypeName.INT64, new DoubleMeasure(), StandardSQLTypeName.FLOAT64);

        for (final Map.Entry<Measure<?>, StandardSQLTypeName> entry : amounts.entrySet()) {
            org.mockito.Mockito.clearInvocations(mockBigQuery);
            executor.insert(entry.getKey());

            final ArgumentCaptor<QueryJobConfiguration> job = ArgumentCaptor.forClass(QueryJobConfiguration.class);
            verify(mockBigQuery).query(job.capture());
            final List<QueryParameterValue> expected = new ArrayList<>(List.of(QueryParameterValue.int64(1L)));
            expected.add(QueryParameterValue.of((String) null, entry.getValue()));
            others.forEach(type -> expected.add(QueryParameterValue.of((String) null, type)));
            assertEquals(expected, job.getValue().getPositionalParameters(), entry.getKey().getClass().getName());
        }
    }

    /** The entries of a Map entity are written instead of its bean properties, so an empty wrapper has no declared type. */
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

    @Test
    public void testMapEntityBindsAnEmptyWrapperEntryAsStringNull() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        final MapRow row = new MapRow();
        row.put("count", java.util.Optional.empty());

        executor.insert(row);

        final ArgumentCaptor<QueryJobConfiguration> job = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(job.capture());
        assertEquals(List.of(QueryParameterValue.string(null)), job.getValue().getPositionalParameters());
    }

    @Test
    public void testCyclicHolderPropertyIsRejectedBeforeTheQuery() throws Exception {
        final com.landawn.abacus.util.Holder<Object> cycle = new com.landawn.abacus.util.Holder<>();
        cycle.setValue(java.util.Optional.of(cycle));
        final Measure<Long> entity = new Measure<>();
        entity.undeclared = cycle;

        assertThrows(IllegalArgumentException.class, () -> executor.insert(entity));
        assertThrows(IllegalArgumentException.class, () -> executor.update(entity));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.buildQueryParameterValue(cycle));
        verify(mockBigQuery, times(0)).query(any(QueryJobConfiguration.class));
    }

    @Test
    public void testWrappedConditionValueBindsAsItsContent() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        executor.update(TestEntity.class, Map.of("name", java.util.Optional.of("new")), Filters.eq("id", java.util.Optional.of(5)));

        final ArgumentCaptor<QueryJobConfiguration> job = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(job.capture());
        assertEquals(List.of(QueryParameterValue.string("new"), QueryParameterValue.int64(5)), job.getValue().getPositionalParameters());
    }
}
