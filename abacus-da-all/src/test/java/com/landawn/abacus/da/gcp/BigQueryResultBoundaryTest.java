package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.JobException;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.N;

class BigQueryResultBoundaryTest extends BigQueryExecutorTestSupport {
    enum QueryOperation {
        EXECUTE, TYPED_STREAM, RAW_STREAM
    }

    @ParameterizedTest
    @EnumSource(QueryOperation.class)
    void failedJobsPreserveTheDriverException(final QueryOperation operation) throws Exception {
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

    @ParameterizedTest
    @ValueSource(longs = { 0, 3 })
    void nonNullSingleValueIsEmptyForNoRowsOrDmlCounts(final long reportedRows) throws Exception {
        // 0: a SELECT with no rows (no DML count); 3: a DML result, whose getTotalRows() is the affected-row count.
        when(mockTableResult.getTotalRows()).thenReturn(reportedRows);
        when(mockTableResult.getNumDmlAffectedRows()).thenReturn(reportedRows == 0 ? null : reportedRows);
        when(mockTableResult.getValues()).thenReturn(List.of());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        assertFalse(executor.queryForSingleNonNull(Long.class, "SELECT value FROM items").isPresent());
    }

    @Test
    void nonNullSingleValueDistinguishesSqlNullFromPrimitiveDefaults() throws Exception {
        final FieldList fields = FieldList.of(Field.of("value", StandardSQLTypeName.INT64));
        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, null)), fields);
        fixBqStubResult(fields, row);
        assertThrows(NullPointerException.class, () -> executor.queryForSingleNonNull(Long.class, "SELECT value FROM items"));
        assertEquals(0L, executor.queryForSingleNonNull(long.class, "SELECT value FROM items").get());
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull(null, "SELECT value FROM items"));
    }

    @Test
    void registeredRowConverterRejectsMultipleColumnsForAScalar() {
        // Initialize the executor's public FieldValueList converter through the fixture.
        final FieldList fields = FieldList.of(Field.of("first", StandardSQLTypeName.INT64), Field.of("second", StandardSQLTypeName.INT64));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("1"), verifyCell("2")), fields);
        assertThrows(IllegalArgumentException.class, () -> N.convert(row, Long.class));
    }

    @Test
    void rowWidthMismatchRejectedAcrossArrayCollectionBeanAndExtractData() {
        final FieldList twoFields = FieldList.of(Field.of("first", StandardSQLTypeName.INT64), Field.of("second", StandardSQLTypeName.INT64));
        final FieldValueList oneCellRow = FieldValueList.of(List.of(verifyCell("1")));
        when(mockTableResult.getSchema()).thenReturn(com.google.cloud.bigquery.Schema.of(twoFields));
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getNumDmlAffectedRows()).thenReturn(null);
        when(mockTableResult.iterateAll()).thenReturn(List.of(oneCellRow));

        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, Object[].class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, List.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.extractData(mockTableResult, TestEntity.class));
    }

    @Test
    void singleValueOverloadsRejectNullValueClassBeforeExecutingQuery() {
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(TestEntity.class, null, "name", Filters.eq("id", 1)));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(null, "SELECT value FROM items"));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull(TestEntity.class, null, "name", Filters.eq("id", 1)));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull(null, "SELECT value FROM items"));
        verifyNoInteractions(mockBigQuery);
    }

    @Test
    void extractDataShortCircuitsZeroRowResultsWithoutIterating() {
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
    void schemaLessScalarStreamCachesMapperAcrossMultipleRows() throws Exception {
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
}
