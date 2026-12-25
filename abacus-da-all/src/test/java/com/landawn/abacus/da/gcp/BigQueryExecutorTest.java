package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.JobException;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.da.AllocationAssertions;
import com.landawn.abacus.da.TestLogging;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Core {@link BigQueryExecutor} construction, configuration, result boundary, allocation, error propagation, and debug logging contracts.
 */
public class BigQueryExecutorTest extends BigQueryExecutorTestSupport {

    private static final String NAME_SQL = "SELECT name FROM dataset.customers WHERE id = 7";
    private static final String STATUS_SQL = "SELECT name FROM dataset.customers WHERE status = ?";

    enum QueryOperation {
        EXECUTE, TYPED_STREAM, RAW_STREAM
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Construction, naming policy, and bigQuery() accessor
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void constructorWithBigQueryStoresClient() {
        final BigQueryExecutor created = new BigQueryExecutor(mockBigQuery);
        assertNotNull(created);
        assertSame(mockBigQuery, created.bigQuery());
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "SNAKE_CASE", "SCREAMING_SNAKE_CASE", "CAMEL_CASE" })
    public void constructorSupportsConfiguredNamingPolicies(final NamingPolicy policy) throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final BigQueryExecutor configured = new BigQueryExecutor(mockBigQuery, policy);
        assertSame(mockBigQuery, configured.bigQuery());

        final TestEntity entity = new TestEntity();
        entity.setId(1);
        configured.insert(entity);

        verify(mockBigQuery).query(any(QueryJobConfiguration.class));
    }

    @Test
    public void constructorRejectsUnsupportedNamingPolicy() {
        assertThrows(IllegalArgumentException.class, () -> new BigQueryExecutor(mockBigQuery, NamingPolicy.NO_CHANGE));
    }

    @Test
    public void constructorRejectsNullArguments() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> new BigQueryExecutor(null)),
                () -> assertThrows(IllegalArgumentException.class, () -> new BigQueryExecutor(mockBigQuery, null)),
                () -> assertThrows(IllegalArgumentException.class, () -> new BigQueryExecutor(null, NamingPolicy.SNAKE_CASE)));
    }

    @Test
    public void bigQueryReturnsSameInstance() {
        final BigQuery another = mock(BigQuery.class);
        final BigQueryExecutor created = new BigQueryExecutor(another);
        assertSame(another, created.bigQuery());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Row-reading & conversion boundaries
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void nullRowReadsTheDeclaredDefault() throws Exception {
        assertNull(invokeReadRow(null));
        assertNull(invokeReadRow(String.class));
        assertEquals(Integer.valueOf(0), invokeReadRow(int.class));
        assertEquals(Boolean.FALSE, invokeReadRow(boolean.class));
    }

    @Test
    public void registeredRowConverterRejectsMultipleColumnsForAScalar() {
        final FieldList fields = FieldList.of(Field.of("first", StandardSQLTypeName.INT64), Field.of("second", StandardSQLTypeName.INT64));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("1"), verifyCell("2")), fields);
        assertThrows(IllegalArgumentException.class, () -> N.convert(row, Long.class));
    }

    @Test
    public void rowWidthMismatchRejectedAcrossArrayCollectionBeanAndExtractData() {
        final FieldList twoFields = FieldList.of(Field.of("first", StandardSQLTypeName.INT64), Field.of("second", StandardSQLTypeName.INT64));
        final FieldValueList oneCellRow = FieldValueList.of(List.of(verifyCell("1")));
        when(mockTableResult.getSchema()).thenReturn(Schema.of(twoFields));
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getNumDmlAffectedRows()).thenReturn(null);
        when(mockTableResult.iterateAll()).thenReturn(List.of(oneCellRow));

        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, Object[].class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, List.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.extractData(mockTableResult, TestEntity.class));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // toList / extractData sizing, DML vs SELECT row counts, and allocation caps
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void extractDataShortCircuitsZeroRowResultsWithoutIterating() {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("name", StandardSQLTypeName.STRING));
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockTableResult.getNumDmlAffectedRows()).thenReturn(null);

        final Dataset dataset = BigQueryExecutor.extractData(mockTableResult, TestEntity.class);
        assertEquals(2, dataset.columnCount());
        assertEquals(List.of("id", "name"), dataset.columnNames());
        assertEquals(0, dataset.size());
        verify(mockTableResult, never()).iterateAll();

        // A DML result has an unknown result-row count and still reads iterateAll().
        when(mockTableResult.getNumDmlAffectedRows()).thenReturn(3L);
        when(mockTableResult.iterateAll()).thenReturn(List.of());
        final Dataset dmlDataset = BigQueryExecutor.extractData(mockTableResult, TestEntity.class);
        assertEquals(0, dmlDataset.size());
        verify(mockTableResult).iterateAll();
    }

    @Test
    public void dmlResultWithSchemaAndHugeAffectedRowCountIsEmpty() {
        final long affected = Integer.MAX_VALUE + 10L;

        assertAll(() -> assertTrue(BigQueryExecutor.toList(dmlResult(affected, List.of()), TestEntity.class).isEmpty()),
                () -> assertTrue(BigQueryExecutor.toList(dmlResult(affected, List.of()), Object[].class).isEmpty()), () -> {
                    final Dataset ds = BigQueryExecutor.extractData(dmlResult(affected, List.of()), TestEntity.class);
                    assertEquals(0, ds.size());
                    assertEquals(List.of("a", "b"), ds.columnNames());
                });
    }

    @Test
    public void dmlResultDoesNotPreSizeToTheAffectedRowCount() {
        AllocationAssertions.assumeAllocationCountersAvailable();
        final TableResult none = dmlResult(0, List.of());
        final TableResult many = dmlResult(10_000_000L, List.of());

        AllocationAssertions.assertAllocationOverhead("BigQuery toList of a DML result", () -> BigQueryExecutor.toList(none, Object[].class),
                () -> BigQueryExecutor.toList(many, Object[].class), 1 << 20);
        AllocationAssertions.assertAllocationOverhead("BigQuery extractData of a DML result", () -> BigQueryExecutor.extractData(none, null),
                () -> BigQueryExecutor.extractData(many, null), 1 << 20);
    }

    @Test
    public void selectResultDoesNotPreSizeBeyondTheCap() {
        AllocationAssertions.assumeAllocationCountersAvailable();
        final TableResult one = selectResultWithoutRows(1);
        final TableResult many = selectResultWithoutRows(10_000_000L);

        AllocationAssertions.assertAllocationOverhead("BigQuery toList of a SELECT result", () -> BigQueryExecutor.toList(one, Object[].class),
                () -> BigQueryExecutor.toList(many, Object[].class), 1 << 20);
        AllocationAssertions.assertAllocationOverhead("BigQuery extractData of a SELECT result", () -> BigQueryExecutor.extractData(one, null),
                () -> BigQueryExecutor.extractData(many, null), 1 << 20);
    }

    @Test
    public void dmlCountedResultIsDecidedByItsRows() throws Exception {
        final TableResult withRow = dmlResult(0, List.of(nullCellRow()));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(withRow);

        assertAll(() -> assertEquals(1, BigQueryExecutor.toList(withRow, Object[].class).size()),
                () -> assertEquals(1, BigQueryExecutor.extractData(withRow, null).size()),
                () -> assertEquals(Long.valueOf(1), executor.queryForSingleValue(Long.class, "SELECT a, b FROM ds.t").get()),
                () -> assertEquals(Long.valueOf(1), executor.queryForSingleNonNull(Long.class, "SELECT a, b FROM ds.t").get()));

        final TableResult noRows = dmlResult(7, List.of());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(noRows);

        assertAll(() -> assertFalse(executor.queryForSingleValue(Long.class, "UPDATE ds.t SET a = 1 WHERE TRUE").isPresent()),
                () -> assertFalse(executor.queryForSingleNonNull(Long.class, "UPDATE ds.t SET a = 1 WHERE TRUE").isPresent()));
    }

    @Test
    public void selectResultCountBehaviorAndOverflowGuard() throws Exception {
        fixBqStubResult(abFields(), nullCellRow());

        assertAll(() -> assertEquals(1, BigQueryExecutor.toList(mockTableResult, Object[].class).size()),
                () -> assertEquals(1, BigQueryExecutor.extractData(mockTableResult, null).size()));

        when(mockTableResult.getTotalRows()).thenReturn(0L);
        assertTrue(BigQueryExecutor.toList(mockTableResult, Object[].class).isEmpty());

        when(mockTableResult.getTotalRows()).thenReturn(Integer.MAX_VALUE + 1L);
        assertAll(() -> assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toList(mockTableResult, Object[].class)),
                () -> assertThrows(ArithmeticException.class, () -> BigQueryExecutor.extractData(mockTableResult, null)));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Single-value & streaming boundary contracts
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void singleValueOverloadsRejectNullValueClassBeforeExecutingQuery() {
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(TestEntity.class, null, "name", Filters.eq("id", 1)));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(null, "SELECT value FROM items"));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull(TestEntity.class, null, "name", Filters.eq("id", 1)));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull(null, "SELECT value FROM items"));
        verifyNoInteractions(mockBigQuery);
    }

    @ParameterizedTest
    @ValueSource(longs = { 0, 3 })
    public void nonNullSingleValueIsEmptyForNoRowsOrDmlCounts(final long reportedRows) throws Exception {
        when(mockTableResult.getTotalRows()).thenReturn(reportedRows);
        when(mockTableResult.getNumDmlAffectedRows()).thenReturn(reportedRows == 0 ? null : reportedRows);
        when(mockTableResult.getValues()).thenReturn(List.of());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        assertFalse(executor.queryForSingleNonNull(Long.class, "SELECT value FROM items").isPresent());
    }

    @Test
    public void nonNullSingleValueDistinguishesSqlNullFromPrimitiveDefaults() throws Exception {
        final FieldList fields = FieldList.of(Field.of("value", StandardSQLTypeName.INT64));
        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, null)), fields);
        fixBqStubResult(fields, row);
        assertThrows(NullPointerException.class, () -> executor.queryForSingleNonNull(Long.class, "SELECT value FROM items"));
        assertEquals(0L, executor.queryForSingleNonNull(long.class, "SELECT value FROM items").get());
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull(null, "SELECT value FROM items"));
    }

    @Test
    public void selectResultWithNoRowsTakesTheSingleValueShortcut() throws Exception {
        fixBqStubResult(abFields(), nullCellRow());
        when(mockTableResult.getTotalRows()).thenReturn(0L);

        assertAll(() -> assertFalse(executor.queryForSingleValue(Long.class, "SELECT a, b FROM ds.t").isPresent()),
                () -> assertFalse(executor.queryForSingleNonNull(Long.class, "SELECT a, b FROM ds.t").isPresent()));
        verify(mockTableResult, never()).getValues();

        when(mockTableResult.getTotalRows()).thenReturn(1L);
        assertEquals(Long.valueOf(1), executor.queryForSingleValue(Long.class, "SELECT a, b FROM ds.t").get());
        verify(mockTableResult).getValues();
    }

    @Test
    public void schemaLessScalarStreamCachesMapperAcrossMultipleRows() throws Exception {
        final List<FieldValueList> rows = List.of(FieldValueList.of(List.of(verifyCell("10"))), FieldValueList.of(List.of(verifyCell("20"))),
                FieldValueList.of(List.of(verifyCell("30"))));
        when(mockTableResult.getSchema()).thenReturn(null);
        when(mockTableResult.iterateAll()).thenReturn(rows);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertEquals(List.of(10L, 20L, 30L), executor.stream(Long.class, "SELECT id FROM items").toList());

        final List<FieldValueList> ragged = List.of(FieldValueList.of(List.of(verifyCell("10"))),
                FieldValueList.of(List.of(verifyCell("20"), verifyCell("extra"))));
        when(mockTableResult.iterateAll()).thenReturn(ragged);
        assertThrows(IllegalArgumentException.class, () -> executor.stream(Long.class, "SELECT id FROM items").toList());
    }

    @Test
    public void toListAndStreamSupportNullTargetClassWithAndWithoutResultSchema() throws Exception {
        final FieldList fields = abFields();
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("7"), verifyCell("Ada")), fields);
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getNumDmlAffectedRows()).thenReturn(null);
        when(mockTableResult.iterateAll()).thenReturn(List.of(row));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        // With explicit schema
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        final List<Object[]> withSchema = BigQueryExecutor.toList(mockTableResult, null);
        assertEquals(1, withSchema.size());
        assertEquals("7", withSchema.get(0)[0]);
        assertEquals("Ada", withSchema.get(0)[1]);

        // Without result schema via stream (falls back to row-attached schema across all rowClass shapes)
        when(mockTableResult.getSchema()).thenReturn(null);
        assertEquals(1, executor.stream((Class<Object[]>) null, "SELECT a, b FROM t").toList().size());
        assertEquals(1, executor.stream(Object[].class, "SELECT a, b FROM t").toList().size());
        assertEquals(1, executor.stream(List.class, "SELECT a, b FROM t").toList().size());
        assertEquals(1, executor.stream(java.util.Map.class, "SELECT a, b FROM t").toList().size());

        final FieldList entityFields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("name", StandardSQLTypeName.STRING));
        final FieldValueList entityRow = FieldValueList.of(List.of(verifyCell("9"), verifyCell("Grace")), entityFields);
        when(mockTableResult.iterateAll()).thenReturn(List.of(entityRow));
        final List<TestEntity> entities = executor.stream(TestEntity.class, "SELECT id, name FROM t").toList();
        assertEquals(1, entities.size());
        assertEquals(9, entities.get(0).getId());
        assertEquals("Grace", entities.get(0).getName());
    }

    @Test
    public void singleValueHandlesEmptyPageWhoseNextPageIsNull() throws Exception {
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getValues()).thenReturn(List.of());
        when(mockTableResult.hasNextPage()).thenReturn(true);
        when(mockTableResult.getNextPage()).thenReturn(null);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertFalse(executor.queryForSingleValue(Long.class, "SELECT id FROM items").isPresent());
    }

    @Test
    public void schemaAccessHandlesNullRowDisabledAccessorAndInaccessibleField() throws Exception {
        final Method tryGetSchema = BigQueryExecutor.class.getDeclaredMethod("tryGetSchema", FieldValueList.class);
        tryGetSchema.setAccessible(true);
        assertNull(tryGetSchema.invoke(null, new Object[] { null }));

        final java.lang.reflect.Field holderField = BigQueryExecutor.class.getDeclaredField("schemaFieldOfFieldList");
        holderField.setAccessible(true);
        final java.lang.reflect.Field originalAccessor = (java.lang.reflect.Field) holderField.get(null);
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("42")), fields);

        try {
            // Disabled accessor: tryGetSchema returns null, getSchema throws IllegalArgumentException
            holderField.set(null, null);
            assertNull(tryGetSchema.invoke(null, row));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.getSchema(row));

            // Inaccessible Field object: tryGetSchema logs warning, disables accessor, and returns null
            final java.lang.reflect.Field inaccessibleForTry = FieldValueList.class.getDeclaredField("schema");
            holderField.set(null, inaccessibleForTry);
            assertNull(tryGetSchema.invoke(null, row));
            assertNull(holderField.get(null));

            // Inaccessible Field object: getSchema logs warning, disables accessor, and rethrows RuntimeException
            final java.lang.reflect.Field inaccessibleForGet = FieldValueList.class.getDeclaredField("schema");
            holderField.set(null, inaccessibleForGet);
            assertThrows(RuntimeException.class, () -> BigQueryExecutor.getSchema(row));
            assertNull(holderField.get(null));
        } finally {
            holderField.set(null, originalAccessor);
        }
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Job execution errors & debug logging
    // ---------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @EnumSource(QueryOperation.class)
    public void failedJobsPreserveTheDriverException(final QueryOperation operation) throws Exception {
        // The SDK's JobException constructor is package-private.
        final JobException failure = mock(JobException.class);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenThrow(failure);
        final QueryJobConfiguration configuration = QueryJobConfiguration.newBuilder("SELECT value FROM items").build();
        assertSame(failure, assertThrows(JobException.class, () -> {
            switch (operation) {
                case EXECUTE -> executor.execute(configuration.getQuery());
                case TYPED_STREAM -> executor.stream(String.class, configuration);
                case RAW_STREAM -> executor.stream(configuration);
            }
        }));
    }

    @Test
    public void debugEnabledQueriesLogTheSubmittedSql() throws Exception {
        final FieldList fields = FieldList.of(Field.of("name", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "Ada")), fields);
        final QueryJobConfiguration config = QueryJobConfiguration.newBuilder(NAME_SQL).build();
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.iterateAll()).thenReturn(List.of(row));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        try (AutoCloseable ignored = TestLogging.enableDebug(BigQueryExecutor.class)) {
            assertEquals(List.of("Ada"), executor.stream(String.class, config).toList());
            final List<FieldValueList> rows = executor.stream(config).toList();
            assertEquals(1, rows.size());
            assertEquals("Ada", rows.get(0).get(0).getValue());
            assertSame(mockTableResult, executor.execute(STATUS_SQL, "active"));
        }

        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery, times(3)).query(captor.capture());
        assertSame(config, captor.getAllValues().get(0));
        assertSame(config, captor.getAllValues().get(1));
        assertEquals(NAME_SQL, config.getQuery());
        final QueryJobConfiguration executed = captor.getAllValues().get(2);
        assertEquals(STATUS_SQL, executed.getQuery());
        assertEquals(1, executed.getPositionalParameters().size());
        assertEquals(StandardSQLTypeName.STRING, executed.getPositionalParameters().get(0).getType());
        assertEquals("active", executed.getPositionalParameters().get(0).getValue());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------------------------------------

    private static FieldList abFields() {
        return FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.STRING));
    }

    private static FieldValueList nullCellRow() {
        return FieldValueList.of(Arrays.asList(verifyCell("1"), verifyCell(null)), abFields());
    }

    private static TableResult dmlResult(final long affectedRows, final List<FieldValueList> rows) {
        final TableResult result = mock(TableResult.class);
        when(result.getSchema()).thenReturn(Schema.of(abFields()));
        when(result.getTotalRows()).thenReturn(affectedRows);
        when(result.getNumDmlAffectedRows()).thenReturn(affectedRows);
        when(result.iterateAll()).thenReturn(rows);
        when(result.getValues()).thenReturn(rows);
        return result;
    }

    private static TableResult selectResultWithoutRows(final long totalRows) {
        final TableResult result = mock(TableResult.class);
        when(result.getSchema()).thenReturn(Schema.of(abFields()));
        when(result.getTotalRows()).thenReturn(totalRows);
        when(result.getNumDmlAffectedRows()).thenReturn(null);
        when(result.iterateAll()).thenReturn(List.of());
        when(result.getValues()).thenReturn(List.of());
        return result;
    }

    private static Object invokeReadRow(final Class<?> rowClass) throws Exception {
        final Method method = BigQueryExecutor.class.getDeclaredMethod("readRow", FieldList.class, FieldValueList.class, Class.class);
        method.setAccessible(true);
        return method.invoke(null, null, null, rowClass);
    }
}
