package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.time.LocalDate;
import java.util.AbstractQueue;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.ImmutableSortedMap;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u.Nullable;

/**
 * Query execution, SQL rendering, single-value reads, list/stream row mapping, and raw execution contracts for {@link BigQueryExecutor}.
 */
public class BigQueryQueryTest extends BigQueryExecutorTestSupport {

    // ---------------------------------------------------------------------------------------------------------------------
    // exists(...)
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void existsWithClassAndIds() throws Exception {
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertTrue(executor.exists(TestEntity.class, 1));
        verify(mockBigQuery).query(any(QueryJobConfiguration.class));
    }

    @Test
    public void existsWithClassAndCondition() throws Exception {
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertFalse(executor.exists(TestEntity.class, Filters.eq("id", 1)));
        verify(mockBigQuery).query(any(QueryJobConfiguration.class));
    }

    @Test
    public void existsWithNullWhereClauseReflectsRowCount() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        when(mockTableResult.getTotalRows()).thenReturn(3L);
        assertTrue(executor.exists(TestEntity.class, (Condition) null));

        when(mockTableResult.getTotalRows()).thenReturn(0L);
        assertFalse(executor.exists(TestEntity.class, (Condition) null));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // queryForSingleValue(...) and queryForSingleNonNull(...)
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void queryForSingleValueWithTargetClassUsesLimitOne() throws Exception {
        final FieldList fields = FieldList.of(Field.of("name", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(Arrays.asList(verifyCell("TestName")), fields);

        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getValues()).thenReturn(Arrays.asList(row));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final Nullable<String> result = executor.queryForSingleValue(TestEntity.class, String.class, "name", Filters.eq("id", 1));

        assertTrue(result.isPresent());
        assertEquals("TestName", result.get());

        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(captor.capture());
        assertTrue(captor.getValue().getQuery().contains("LIMIT 1"), captor.getValue().getQuery());
    }

    @Test
    public void queryForSingleValueWithConditionNullColumnValueIsPresentNull() throws Exception {
        final FieldList fields = FieldList.of(Field.of("name", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(Arrays.asList(verifyCell(null)), fields);

        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getValues()).thenReturn(Arrays.asList(row));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final Nullable<String> result = executor.queryForSingleValue(TestEntity.class, String.class, "name", Filters.eq("id", 1));
        assertTrue(result.isPresent());
        assertNull(result.orElse(null));
    }

    @Test
    public void queryForSingleValueWithQuery() throws Exception {
        final FieldList fields = FieldList.of(Field.of("count", StandardSQLTypeName.INT64));
        final FieldValueList row = FieldValueList.of(Arrays.asList(verifyCell("5")), fields);

        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getValues()).thenReturn(Arrays.asList(row));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final Nullable<Integer> result = executor.queryForSingleValue(Integer.class, "SELECT COUNT(*) FROM test_table", new Object[0]);

        assertTrue(result.isPresent());
        assertEquals(5, result.get());
    }

    @Test
    public void queryForSingleValueWithNoRowsReturnsEmpty() throws Exception {
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertFalse(executor.queryForSingleValue(Long.class, "SELECT COUNT(*) FROM t WHERE id = ?", 0).isPresent());
        assertFalse(executor.queryForSingleValue(String.class, "SELECT name FROM test_table WHERE id = ?", 999).isPresent());
    }

    @Test
    public void queryForSingleValueWithPositiveTotalRowsButEmptyValuesReturnsEmpty() throws Exception {
        when(mockTableResult.getTotalRows()).thenReturn(5L);
        when(mockTableResult.getValues()).thenReturn(Collections.emptyList());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertFalse(executor.queryForSingleValue(String.class, "UPDATE test_table SET name = ? WHERE id < ?", "x", 10).isPresent());
    }

    @Test
    public void queryForSingleNonNullWithTargetClassUsesLimitOne() throws Exception {
        final FieldList fields = FieldList.of(Field.of("name", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(Arrays.asList(verifyCell("TestName")), fields);

        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getValues()).thenReturn(Arrays.asList(row));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertEquals("TestName", executor.queryForSingleNonNull(TestEntity.class, String.class, "name", Filters.eq("id", 1)).get());

        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(captor.capture());
        assertTrue(captor.getValue().getQuery().contains("LIMIT 1"), captor.getValue().getQuery());
    }

    @Test
    public void singleValueOfSchemaLessResultUsesTheRowSchema() throws Exception {
        final FieldList bytesFields = FieldList.of(Field.of("payload", StandardSQLTypeName.BYTES));
        final BigQueryExecutor bytes = executorFor(result(null, FieldValueList.of(List.of(verifyCell("AQID")), bytesFields)));
        final FieldList tsFields = FieldList.of(Field.of("ts", StandardSQLTypeName.TIMESTAMP));
        final BigQueryExecutor ts = executorFor(result(null, FieldValueList.of(List.of(verifyCell("1.7E9")), tsFields)));
        final Instant expected = Instant.ofEpochSecond(1_700_000_000L);

        assertAll(() -> assertArrayEquals(new byte[] { 1, 2, 3 }, bytes.queryForSingleValue(byte[].class, "SELECT payload FROM t").orElseThrow()),
                () -> assertArrayEquals(new byte[] { 1, 2, 3 }, bytes.queryForSingleNonNull(byte[].class, "SELECT payload FROM t").orElseThrow()),
                () -> assertArrayEquals(new byte[] { 1, 2, 3 }, bytes.stream(byte[].class, "SELECT payload FROM t").first().orElseThrow()),
                () -> assertEquals("AQID", bytes.queryForSingleValue(String.class, "SELECT payload FROM t").orElseThrow()),
                () -> assertEquals(expected, ts.queryForSingleValue(Instant.class, "SELECT ts FROM t").orElseThrow()),
                () -> assertEquals(expected, ts.queryForSingleNonNull(Instant.class, "SELECT ts FROM t").orElseThrow()),
                () -> assertEquals(expected, ts.stream(Instant.class, "SELECT ts FROM t").first().orElseThrow()));

        final BigQueryExecutor noSchema = executorFor(result(null, FieldValueList.of(List.of(verifyCell("AQID")))));
        assertAll(() -> assertThrows(NumberFormatException.class, () -> noSchema.queryForSingleValue(byte[].class, "SELECT payload FROM t")),
                () -> assertThrows(NumberFormatException.class, () -> noSchema.stream(byte[].class, "SELECT payload FROM t").first()),
                () -> assertEquals("AQID", noSchema.queryForSingleValue(String.class, "SELECT payload FROM t").orElseThrow()));
    }

    @Test
    public void plainRepeatedColumnWithoutSchemaStaysText() throws Exception {
        final FieldList fields = FieldList.of(fixBqRepeatedField("tags", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList("alpha", "beta"))), fields);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.iterateAll()).thenReturn(List.of(row));

        final Dataset dataset = BigQueryExecutor.extractData(mockTableResult, null);
        assertEquals(1, dataset.size());
        assertEquals(List.of("alpha", "beta"), dataset.getColumn("tags").get(0));

        final FieldValueList schemaless = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList("alpha", "beta"))));
        when(mockTableResult.getSchema()).thenReturn(null);
        when(mockTableResult.getValues()).thenReturn(List.of(schemaless));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final String[] tags = executor.queryForSingleValue(String[].class, "SELECT tags FROM dataset.t").get();
        assertArrayEquals(new String[] { "alpha", "beta" }, tags);
        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(captor.capture());
        assertEquals("SELECT tags FROM dataset.t", captor.getValue().getQuery());
        assertEquals(List.of(), captor.getValue().getPositionalParameters());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // query(...) and SQL generation
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void queryWithClassAndCondition() throws Exception {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("name", StandardSQLTypeName.STRING));
        final List<FieldValueList> rows = List.of(FieldValueList.of(Arrays.asList(verifyCell("1"), verifyCell("Name1")), fields));

        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.iterateAll()).thenReturn(rows);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final Dataset dataset = executor.query(TestEntity.class, Filters.eq("id", 1));
        assertNotNull(dataset);
        assertEquals(1, dataset.size());
    }

    @Test
    public void queryWithNullCondition() throws Exception {
        final Schema schema = Schema.of(FieldList.of(Field.of("id", StandardSQLTypeName.INT64)));
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockTableResult.getSchema()).thenReturn(schema);
        when(mockTableResult.iterateAll()).thenReturn(new ArrayList<>());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertNotNull(executor.query(TestEntity.class, (Condition) null));
    }

    @Test
    public void queryWithClassSelectPropsAndCondition() throws Exception {
        final FieldList fields = FieldList.of(Field.of("name", StandardSQLTypeName.STRING));
        final List<FieldValueList> rows = List.of(FieldValueList.of(Arrays.asList(verifyCell("Name1")), fields));

        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.iterateAll()).thenReturn(rows);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final Dataset dataset = executor.query(TestEntity.class, Arrays.asList("name"), Filters.eq("id", 1));
        assertNotNull(dataset);
        assertEquals(1, dataset.size());
        assertEquals(1, dataset.columnCount());
    }

    @Test
    public void queryWithClassQueryAndParameters() throws Exception {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("name", StandardSQLTypeName.STRING));
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.iterateAll()).thenReturn(new ArrayList<>());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final Dataset dataset = executor.query(TestEntity.class, "SELECT * FROM test_table WHERE id = ?", 1);
        assertNotNull(dataset);
        assertEquals(0, dataset.size());
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "SCREAMING_SNAKE_CASE", "CAMEL_CASE" })
    public void queryAndSelectPropsSupportConfiguredNamingPolicies(final NamingPolicy policy) throws Exception {
        final BigQueryExecutor exec = new BigQueryExecutor(mockBigQuery, policy);
        final Schema schema = Schema.of(FieldList.of(Field.of("id", StandardSQLTypeName.INT64)));
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockTableResult.getSchema()).thenReturn(schema);
        when(mockTableResult.iterateAll()).thenReturn(new ArrayList<>());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertNotNull(exec.query(TestEntity.class, Filters.eq("id", 1)));
        assertNotNull(exec.query(TestEntity.class, Arrays.asList("name"), null));
    }

    @Test
    public void queryGeneratesBacktickQuotedAliasesNotDoubleQuotes() throws Exception {
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(FieldList.of(Field.of("id", StandardSQLTypeName.INT64))));
        when(mockTableResult.iterateAll()).thenReturn(new ArrayList<>());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        executor.query(TestEntity.class, Filters.eq("id", 1));

        final String sql = captureGeneratedSql();
        assertFalse(sql.contains("\""), "alias must not be ANSI double-quoted: " + sql);
        assertTrue(sql.contains("`"), "alias must be backtick-quoted for BigQuery: " + sql);
    }

    @Test
    public void queryPreservesLiteralsInRawConditions() throws Exception {
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(FieldList.of(Field.of("id", StandardSQLTypeName.INT64))));
        when(mockTableResult.iterateAll()).thenReturn(new ArrayList<>());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        executor.query(TestEntity.class, Filters.expr("note = 'AS \"not_an_alias\"'"));
        final String singleQuotedSql = captureGeneratedSql();
        assertTrue(singleQuotedSql.contains("'AS \"not_an_alias\"'"), singleQuotedSql);
        assertTrue(singleQuotedSql.contains("`"), singleQuotedSql);

        clearInvocations(mockBigQuery);
        executor.query(TestEntity.class, Filters.expr("name = \"Alice\""));
        final String doubleQuotedSql = captureGeneratedSql();
        assertTrue(doubleQuotedSql.contains("\"Alice\""), doubleQuotedSql);
        assertTrue(doubleQuotedSql.contains("`"), doubleQuotedSql);
    }

    @Test
    public void rawExpressionNamesAfterBackslashEscapedQuoteAreNotTranslated() throws Exception {
        when(mockTableResult.getSchema()).thenReturn(null);
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        executor.list(ExprEntity.class, Arrays.asList("accountId"), Filters.expr("firstName = 'O\\'Brien' AND bonusPoints > 1"));
        assertEquals("SELECT account_id AS `accountId` FROM expr_entity WHERE first_name = 'O\\'Brien' AND bonusPoints > 1", captureGeneratedSql());

        clearInvocations(mockBigQuery);
        executor.list(ExprEntity.class, Arrays.asList("accountId"), Filters.expr("bonusPoints > 1 AND firstName = 'ab'"));
        assertEquals("SELECT account_id AS `accountId` FROM expr_entity WHERE bonus_points > 1 AND first_name = 'ab'", captureGeneratedSql());
    }

    @Test
    public void reservedKeywordNamesNeedBacktickQuotedAnnotations() throws Exception {
        when(mockTableResult.getSchema()).thenReturn(null);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        executor.list(KeywordOrder.class, Filters.and(Filters.eq("from", 1), Filters.expr("from > 0")));
        assertEquals("SELECT `from` AS `from`, name AS `name` FROM `order` WHERE (`from` = ?) AND (`from` > 0)", captureGeneratedSql());

        clearInvocations(mockBigQuery);
        final KeywordOrder order = new KeywordOrder();
        order.setFrom(1);
        order.setName("a");
        executor.insert(order);
        assertEquals("INSERT INTO `order` (`from`, name) VALUES (?, ?)", captureGeneratedSql());

        clearInvocations(mockBigQuery);
        executor.update(order, N.asSet("from"));
        assertEquals("UPDATE `order` SET name = ? WHERE `from` = ?", captureGeneratedSql());

        clearInvocations(mockBigQuery);
        executor.delete(KeywordOrder.class, Filters.eq("from", 1));
        assertEquals("DELETE FROM `order` WHERE `from` = ?", captureGeneratedSql());

        clearInvocations(mockBigQuery);
        executor.list(BareKeywordOrder.class, Filters.eq("from", 1));
        assertEquals("SELECT from AS `from` FROM order WHERE from = ?", captureGeneratedSql());
    }

    @Test
    public void generatedStatementsUseQualifiedTableNameWithoutDefaultDataset() throws Exception {
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final QualifiedCustomer customer = new QualifiedCustomer();
        customer.setId("c1");
        customer.setName("n");

        executor.insert(customer);
        executor.list(QualifiedCustomer.class, Filters.eq("name", "n"));
        executor.execute("SELECT 1");

        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery, times(3)).query(captor.capture());
        final List<QueryJobConfiguration> configs = captor.getAllValues();

        assertAll(() -> assertEquals("INSERT INTO mydataset.customer (id, name) VALUES (?, ?)", configs.get(0).getQuery()),
                () -> assertTrue(configs.get(1).getQuery().contains(" FROM mydataset.customer WHERE "), configs.get(1).getQuery()),
                () -> assertNull(configs.get(0).getDefaultDataset()), () -> assertNull(configs.get(1).getDefaultDataset()),
                () -> assertNull(configs.get(2).getDefaultDataset()));
    }

    @Test
    public void dottedPathThroughBeanPropertyRendering() throws Exception {
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        executor.list(SubEntityPerson.class, Filters.eq("homeAddress.city", "SF"));
        executor.list(ColumnPerson.class, Filters.eq("homeAddress.city", "SF"));
        executor.list(NamedColumnPerson.class, Filters.eq("homeAddress.city", "SF"));
        executor.list(NamedColumnPerson.class, Filters.eq("`home_addr`.city", "SF"));

        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery, times(4)).query(captor.capture());
        final List<QueryJobConfiguration> configs = captor.getAllValues();

        final String subEntityTable = NamingPolicy.SNAKE_CASE.convert("QueryAddress");

        assertAll(
                () -> assertEquals("SELECT id AS `id`, name AS `name` FROM " + NamingPolicy.SNAKE_CASE.convert("SubEntityPerson") + " WHERE " + subEntityTable
                        + ".city = ?", configs.get(0).getQuery()),
                () -> assertTrue(configs.get(1).getQuery().contains("home_address AS `homeAddress`"), configs.get(1).getQuery()),
                () -> assertTrue(configs.get(1).getQuery().endsWith(" WHERE home_address.city = ?"), configs.get(1).getQuery()),
                () -> assertTrue(configs.get(2).getQuery().contains("home_addr AS `homeAddress`"), configs.get(2).getQuery()),
                () -> assertTrue(configs.get(2).getQuery().endsWith(" WHERE home_address.city = ?"), configs.get(2).getQuery()),
                () -> assertTrue(configs.get(3).getQuery().endsWith(" WHERE `home_addr`.city = ?"), configs.get(3).getQuery()));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // list(...) and row-class contracts
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void listWithClassAndCondition() throws Exception {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("name", StandardSQLTypeName.STRING));
        final List<FieldValueList> rows = List.of(FieldValueList.of(Arrays.asList(verifyCell("1"), verifyCell("Name1")), fields));

        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.iterateAll()).thenReturn(rows);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final List<TestEntity> list = executor.list(TestEntity.class, Filters.eq("id", 1));
        assertNotNull(list);
        assertEquals(1, list.size());
    }

    @Test
    public void listWithClassAndConditionNoMatching() throws Exception {
        final Schema schema = Schema.of(FieldList.of(Field.of("id", StandardSQLTypeName.INT64)));
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockTableResult.getSchema()).thenReturn(schema);
        when(mockTableResult.iterateAll()).thenReturn(new ArrayList<>());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final List<TestEntity> list = executor.list(TestEntity.class, Filters.eq("id", -1));
        assertNotNull(list);
        assertEquals(0, list.size());
    }

    @Test
    public void listWithClassSelectPropsAndCondition() throws Exception {
        final FieldList fields = FieldList.of(Field.of("name", StandardSQLTypeName.STRING));
        final List<FieldValueList> rows = List.of(FieldValueList.of(Arrays.asList(verifyCell("Name1")), fields));

        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.iterateAll()).thenReturn(rows);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final Collection<String> selectProps = Arrays.asList("name");
        final List<TestEntity> list = executor.list(TestEntity.class, selectProps, Filters.eq("id", 1));
        assertNotNull(list);
        assertEquals(1, list.size());
    }

    @Test
    public void listWithClassQueryAndParameters() throws Exception {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("name", StandardSQLTypeName.STRING));
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.iterateAll()).thenReturn(new ArrayList<>());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final List<TestEntity> list = executor.list(TestEntity.class, "SELECT * FROM test_table WHERE id = ?", 1);
        assertNotNull(list);
        assertEquals(0, list.size());
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void immutableRowClassesGetRowsOfThatClass() throws Exception {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("name", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(Arrays.asList(verifyCell("1"), verifyCell("n")), fields);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.iterateAll()).thenReturn(Arrays.asList(row));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final FieldList structFields = FieldList.of(Field.of("pair", StandardSQLTypeName.STRUCT, fields));
        final FieldValueList structRow = FieldValueList.of(Arrays.asList(fixBqRecord(verifyCell("2"), verifyCell("m"))), structFields);
        final TableResult structResult = mock(TableResult.class);
        when(structResult.getSchema()).thenReturn(Schema.of(structFields));
        when(structResult.getTotalRows()).thenReturn(1L);
        when(structResult.getNumDmlAffectedRows()).thenReturn(null);
        when(structResult.getValues()).thenReturn(Arrays.asList(structRow));

        final Map<String, Object> expectedMap = new HashMap<>();
        expectedMap.put("id", "1");
        expectedMap.put("name", "n");

        assertAll(() -> {
            final Object r = BigQueryExecutor.toList(mockTableResult, ImmutableMap.class).get(0);
            assertTrue(r instanceof ImmutableMap, r.getClass().getName());
            assertEquals(expectedMap, r);
        }, () -> {
            final Object r = executor.list(ImmutableSortedMap.class, "SELECT id, name FROM t").get(0);
            assertTrue(r instanceof ImmutableSortedMap, r.getClass().getName());
            assertEquals(expectedMap, r);
        }, () -> {
            final Object r = executor.list(ImmutableList.class, "SELECT id, name FROM t").get(0);
            assertTrue(r instanceof ImmutableList, r.getClass().getName());
            assertEquals(Arrays.asList("1", "n"), r);
        }, () -> {
            final Object r = ((Stream<Object>) (Stream) executor.stream(ImmutableSet.class, "SELECT id, name FROM t")).first().orElseNull();
            assertTrue(r instanceof ImmutableSet, String.valueOf(r));
            assertEquals(new HashSet<>(Arrays.asList("1", "n")), r);
        }, () -> {
            final Object r = N.convert(row, ImmutableMap.class);
            assertTrue(r instanceof ImmutableMap, r.getClass().getName());
            assertEquals(expectedMap, r);
        }, () -> {
            when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(structResult);
            final Object r = executor.queryForSingleValue(ImmutableList.class, "SELECT pair FROM t").orElseNull();
            assertTrue(r instanceof ImmutableList, r.getClass().getName());
            assertEquals(Arrays.asList("2", "m"), r);
        });
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void rowClassesHandleNullCellsStandInRejectionsAndMutableTypes() throws Exception {
        final FieldList fields = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("id", StandardSQLTypeName.INT64));
        final FieldValueList row = FieldValueList.of(Arrays.asList(verifyCell("n"), verifyCell(null)), fields);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.iterateAll()).thenReturn(Arrays.asList(row));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final Map<String, Object> expectedMap = new HashMap<>();
        expectedMap.put("name", "n");
        expectedMap.put("id", null);

        assertAll(() -> {
            final Object r = BigQueryExecutor.toList(mockTableResult, ImmutableMap.class).get(0);
            assertTrue(r instanceof ImmutableMap, r.getClass().getName());
            assertEquals(expectedMap, r);
        }, () -> {
            final Object r = executor.list(ImmutableList.class, "SELECT name, id FROM t").get(0);
            assertTrue(r instanceof ImmutableList, r.getClass().getName());
            assertEquals(Arrays.asList("n", null), r);
        }, () -> {
            final Object r = N.convert(row, ImmutableList.class);
            assertTrue(r instanceof ImmutableList, r.getClass().getName());
            assertEquals(Arrays.asList("n", null), r);
        }, () -> assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, EnumMap.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.list(AbstractQueue.class, "SELECT name, id FROM t")), () -> {
                    final Object r = BigQueryExecutor.toList(mockTableResult, LinkedHashMap.class).get(0);
                    assertEquals(LinkedHashMap.class, r.getClass());
                    assertEquals(Arrays.asList("name", "id"), new ArrayList<>(((Map) r).keySet()));
                }, () -> assertEquals(TreeMap.class, executor.list(TreeMap.class, "SELECT name, id FROM t").get(0).getClass()), () -> {
                    final Object r = executor.list(LinkedList.class, "SELECT name, id FROM t").get(0);
                    assertEquals(LinkedList.class, r.getClass());
                    assertEquals(Arrays.asList("n", null), r);
                });
    }

    @Test
    public void fieldValueListRowClassReturnsTheRawRow() throws Exception {
        final FieldList structSub = FieldList.of(Field.of("x", StandardSQLTypeName.INT64));
        final FieldValueList struct = FieldValueList.of(List.of(verifyCell("1")), structSub);
        final FieldValueList structRow = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.RECORD, struct)),
                FieldList.of(Field.of("payload", StandardSQLTypeName.STRUCT, structSub)));
        final FieldValueList twoColumnRow = FieldValueList.of(List.of(verifyCell("1"), verifyCell("x")),
                FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.STRING)));
        final FieldValueList repeated = FieldValueList.of(List.of(verifyCell("1")));
        final FieldValueList repeatedRow = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, repeated)),
                FieldList.of(fixBqRepeatedField("r", StandardSQLTypeName.INT64)));
        final List<Executable> checks = new ArrayList<>();

        for (final FieldValueList row : List.of(structRow, twoColumnRow, repeatedRow)) {
            final TableResult withSchema = result(Schema.of(BigQueryExecutor.getSchema(row)), row);
            final BigQueryExecutor exec = executorFor(withSchema);
            final BigQueryExecutor schemaLess = executorFor(result(null, row));

            checks.add(() -> assertSame(row, BigQueryExecutor.toList(withSchema, FieldValueList.class).get(0)));
            checks.add(() -> assertSame(row, exec.list(FieldValueList.class, "SELECT * FROM t").get(0)));
            checks.add(() -> assertSame(row, exec.stream(FieldValueList.class, "SELECT * FROM t").first().orElseThrow()));
            checks.add(() -> assertSame(row, exec.stream(FieldValueList.class, QueryJobConfiguration.of("SELECT * FROM t")).first().orElseThrow()));
            checks.add(() -> assertSame(row, schemaLess.stream(FieldValueList.class, "SELECT * FROM t").first().orElseThrow()));
            checks.add(() -> assertSame(row, N.convert(row, FieldValueList.class)));
        }

        checks.add(() -> assertSame(struct,
                executorFor(result(Schema.of(BigQueryExecutor.getSchema(structRow)), structRow))
                        .queryForSingleValue(FieldValueList.class, "SELECT payload FROM t")
                        .orElseThrow()));
        checks.add(() -> assertSame(repeated,
                executorFor(result(Schema.of(BigQueryExecutor.getSchema(repeatedRow)), repeatedRow))
                        .queryForSingleValue(FieldValueList.class, "SELECT r FROM t")
                        .orElseThrow()));

        assertAll(checks);
    }

    @Test
    public void beanWithInvalidMetadataFailsOnFirstRowNotWhenTheMapperIsBuilt() throws Exception {
        final FieldList fields = FieldList.of(Field.of("day", StandardSQLTypeName.STRING), Field.of("name", StandardSQLTypeName.STRING));
        final TableResult empty = result(Schema.of(fields));
        final BigQueryExecutor emptyExecutor = executorFor(empty);

        assertEquals(0, emptyExecutor.stream(LongDateBean.class, "SELECT day, name FROM t").count());
        assertEquals(0, emptyExecutor.stream(LongDateBean.class, QueryJobConfiguration.of("SELECT day, name FROM t")).count());
        assertEquals(List.of(), emptyExecutor.list(LongDateBean.class, "SELECT day, name FROM t"));
        assertEquals(List.of(), BigQueryExecutor.toList(empty, LongDateBean.class));

        final TableResult dml = result(Schema.of(fields));
        when(dml.getNumDmlAffectedRows()).thenReturn(0L);
        assertEquals(List.of(), BigQueryExecutor.toList(dml, LongDateBean.class));

        final TableResult schemaLess = mock(TableResult.class);
        when(schemaLess.getSchema()).thenReturn(null);
        when(schemaLess.iterateAll()).thenReturn(List.of());
        assertEquals(0, executorFor(schemaLess).stream(LongDateBean.class, "SELECT day, name FROM t").count());

        final FieldValueList row = FieldValueList.of(List.of(verifyCell("1"), verifyCell("n")), fields);
        final TableResult twoRows = result(Schema.of(fields), row, row);
        final BigQueryExecutor rowExecutor = executorFor(twoRows);

        final Stream<LongDateBean> stream = rowExecutor.stream(LongDateBean.class, "SELECT day, name FROM t");
        assertThrows(UnsupportedOperationException.class, stream::toList);
        final Stream<LongDateBean> configStream = rowExecutor.stream(LongDateBean.class, QueryJobConfiguration.of("SELECT day, name FROM t"));
        assertThrows(UnsupportedOperationException.class, configStream::toList);
        assertThrows(UnsupportedOperationException.class, () -> rowExecutor.list(LongDateBean.class, "SELECT day, name FROM t"));
        assertThrows(UnsupportedOperationException.class, () -> BigQueryExecutor.toList(twoRows, LongDateBean.class));

        try (Stream<LongDateBean> rows = rowExecutor.stream(LongDateBean.class, "SELECT day, name FROM t")) {
            final Iterator<LongDateBean> rowIterator = rows.iterator();
            assertThrows(UnsupportedOperationException.class, rowIterator::next);
            assertThrows(UnsupportedOperationException.class, rowIterator::next);
        }

        final FieldList beanFields = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("score", StandardSQLTypeName.INT64));
        final FieldValueList beanRow = FieldValueList.of(List.of(verifyCell("a"), verifyCell("7")), beanFields);
        final List<RowBean> beans = BigQueryExecutor.toList(result(Schema.of(beanFields), beanRow, beanRow), RowBean.class);
        assertEquals(2, beans.size());
        assertEquals("a", beans.get(1).getName());
        assertEquals(7L, beans.get(1).getScore());

        final TableResult beanSchemaLess = mock(TableResult.class);
        when(beanSchemaLess.getSchema()).thenReturn(null);
        when(beanSchemaLess.iterateAll()).thenReturn(List.of(beanRow, beanRow));
        final List<RowBean> schemaLessBeans = executorFor(beanSchemaLess).stream(RowBean.class, "SELECT name, score FROM t").toList();
        assertEquals(2, schemaLessBeans.size());
        assertEquals(7L, schemaLessBeans.get(0).getScore());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // stream(...)
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void streamWithClassAndConditionEmptyAndPopulated() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        when(mockTableResult.iterateAll()).thenReturn(List.of());
        final Stream<TestEntity> empty = executor.stream(TestEntity.class, Filters.eq("id", 1));
        assertNotNull(empty);
        assertEquals(0, empty.count());

        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("name", StandardSQLTypeName.STRING));
        final List<FieldValueList> rows = List.of(FieldValueList.of(Arrays.asList(verifyCell("10"), verifyCell("Eve")), fields));
        when(mockTableResult.iterateAll()).thenReturn(rows);

        final List<TestEntity> collected = executor.stream(TestEntity.class, Filters.eq("id", 10)).toList();
        assertEquals(1, collected.size());
        assertEquals(10, collected.get(0).getId());
        assertEquals("Eve", collected.get(0).getName());
    }

    @Test
    public void streamWithClassSelectPropsAndCondition() throws Exception {
        when(mockTableResult.iterateAll()).thenReturn(List.of());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final Stream<TestEntity> stream = executor.stream(TestEntity.class, Arrays.asList("name"), Filters.eq("id", 1));
        assertNotNull(stream);
        assertEquals(0, stream.count());
    }

    @Test
    public void streamWithClassQueryAndParameters() throws Exception {
        when(mockTableResult.iterateAll()).thenReturn(List.of());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final Stream<TestEntity> stream = executor.stream(TestEntity.class, "SELECT * FROM test_table WHERE id = ?", 1);
        assertNotNull(stream);
        assertEquals(0, stream.count());
    }

    @Test
    public void streamWithClassAndQueryJobConfiguration() throws Exception {
        final QueryJobConfiguration queryConfig = QueryJobConfiguration.newBuilder("SELECT id, name FROM test_table").build();
        when(mockBigQuery.query(queryConfig)).thenReturn(mockTableResult);

        when(mockTableResult.iterateAll()).thenReturn(List.of());
        assertEquals(0, executor.stream(TestEntity.class, queryConfig).count());

        when(mockTableResult.iterateAll()).thenReturn(oneTwoColumnRow(9, "John"));
        final List<TestEntity> collected = executor.stream(TestEntity.class, queryConfig).toList();
        assertEquals(1, collected.size());
        assertEquals(9, collected.get(0).getId());
    }

    @Test
    public void streamWithQueryJobConfiguration() throws Exception {
        final QueryJobConfiguration queryConfig = QueryJobConfiguration.newBuilder("SELECT id FROM test_table").build();
        when(mockBigQuery.query(queryConfig)).thenReturn(mockTableResult);

        when(mockTableResult.iterateAll()).thenReturn(List.of());
        assertEquals(0, executor.stream(queryConfig).count());

        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64));
        when(mockTableResult.iterateAll()).thenReturn(List.of(FieldValueList.of(Arrays.asList(verifyCell("11")), fields)));
        assertEquals(1, executor.stream(queryConfig).toList().size());
    }

    @Test
    public void streamRejectsNullQueryJobConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> executor.stream((QueryJobConfiguration) null));
        assertThrows(IllegalArgumentException.class, () -> executor.stream(TestEntity.class, (QueryJobConfiguration) null));
    }

    @Test
    public void streamRowTypeBranchesForArrayCollectionMapAndSingleValue() throws Exception {
        when(mockTableResult.iterateAll()).thenReturn(oneTwoColumnRow(1, "Alice"));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        final QueryJobConfiguration cfg = QueryJobConfiguration.newBuilder("SELECT id, name FROM t").build();

        final List<Object[]> arrays = executor.stream(Object[].class, cfg).toList();
        assertEquals(1, arrays.size());
        assertEquals(2, arrays.get(0).length);

        @SuppressWarnings({ "unchecked", "rawtypes" })
        final List<List> lists = executor.stream((Class) List.class, cfg).toList();
        assertEquals(1, lists.size());
        assertEquals(2, lists.get(0).size());

        @SuppressWarnings({ "unchecked", "rawtypes" })
        final List<Map> maps = executor.stream((Class) Map.class, cfg).toList();
        assertEquals(1, maps.size());
        assertNotNull(maps.get(0).get("id"));

        final Stream<String> multiColumnSingle = executor.stream(String.class, cfg);
        assertThrows(IllegalArgumentException.class, multiColumnSingle::toList);

        final FieldList oneField = FieldList.of(Field.of("v", StandardSQLTypeName.STRING));
        when(mockTableResult.iterateAll()).thenReturn(List.of(FieldValueList.of(Arrays.asList(verifyCell("hello")), oneField)));
        assertEquals(List.of("hello"), executor.stream(String.class, QueryJobConfiguration.newBuilder("SELECT v FROM t").build()).toList());
    }

    @Test
    public void streamAsObjectArrayExpandsNestedFieldValueList() throws Exception {
        final FieldList innerFields = FieldList.of(Field.of("a", StandardSQLTypeName.STRING));
        final FieldValueList innerList = FieldValueList.of(Arrays.asList(verifyCell("x")), innerFields);
        final FieldList outerFields = FieldList.of(Field.newBuilder("s", StandardSQLTypeName.STRUCT, innerFields).build());
        final FieldValueList row = FieldValueList.of(Arrays.asList(FieldValue.of(FieldValue.Attribute.RECORD, innerList)), outerFields);

        when(mockTableResult.iterateAll()).thenReturn(Arrays.asList(row));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final List<Object[]> result = executor.stream(Object[].class, QueryJobConfiguration.newBuilder("SELECT s FROM t").build()).toList();
        assertEquals(1, result.size());
        assertTrue(result.get(0)[0] instanceof Object[]);
    }

    @Test
    public void streamHandlesInterruptedExceptionByThrowingRuntimeException() throws Exception {
        final QueryJobConfiguration cfg = QueryJobConfiguration.newBuilder("SELECT 1").build();
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenThrow(new InterruptedException("interrupted"));

        Thread.interrupted();
        assertThrows(RuntimeException.class, () -> executor.stream(TestEntity.class, cfg));
        Thread.interrupted();

        assertThrows(RuntimeException.class, () -> executor.stream(cfg));
        Thread.interrupted();
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // execute(String, Object...)
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void executeWithQueryAndParameters() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final TableResult result = executor.execute("SELECT * FROM test_table WHERE id = ?", 42);

        assertSame(mockTableResult, result);
        verify(mockBigQuery).query(any(QueryJobConfiguration.class));
    }

    @Test
    public void executeHandlesInterruptedExceptionByThrowingRuntimeException() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenThrow(new InterruptedException("interrupted"));

        Thread.interrupted();
        assertThrows(RuntimeException.class, () -> executor.execute("SELECT 1"));
        Thread.interrupted();
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Helpers & fixture types
    // ---------------------------------------------------------------------------------------------------------------------

    private static List<FieldValueList> oneTwoColumnRow(final Object v1, final Object v2) {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("name", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(Arrays.asList(verifyCell(String.valueOf(v1)), verifyCell(String.valueOf(v2))), fields);
        return Arrays.asList(row);
    }

    private static TableResult result(final Schema schema, final FieldValueList... rows) {
        final TableResult result = mock(TableResult.class);
        when(result.getSchema()).thenReturn(schema);
        when(result.getTotalRows()).thenReturn((long) rows.length);
        when(result.getNumDmlAffectedRows()).thenReturn(null);
        when(result.iterateAll()).thenReturn(Arrays.asList(rows));
        when(result.getValues()).thenReturn(Arrays.asList(rows));
        return result;
    }

    private static BigQueryExecutor executorFor(final TableResult result) throws Exception {
        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(result);
        return new BigQueryExecutor(client);
    }

    public static class ExprEntity {
        private String accountId;
        private String firstName;
        private Long bonusPoints;

        public String getAccountId() {
            return accountId;
        }

        public void setAccountId(final String accountId) {
            this.accountId = accountId;
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public Long getBonusPoints() {
            return bonusPoints;
        }

        public void setBonusPoints(final Long bonusPoints) {
            this.bonusPoints = bonusPoints;
        }
    }

    @Table("`order`")
    public static class KeywordOrder {
        @Column("`from`")
        private int from;
        private String name;

        public int getFrom() {
            return from;
        }

        public void setFrom(final int from) {
            this.from = from;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Table("order")
    public static class BareKeywordOrder {
        private int from;

        public int getFrom() {
            return from;
        }

        public void setFrom(final int from) {
            this.from = from;
        }
    }

    @Table("mydataset.customer")
    public static class QualifiedCustomer {
        @Id
        private String id;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class QueryAddress {
        private String city;

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }
    }

    public static class SubEntityPerson {
        @Id
        private String id;
        private String name;
        private QueryAddress homeAddress;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public QueryAddress getHomeAddress() {
            return homeAddress;
        }

        public void setHomeAddress(final QueryAddress homeAddress) {
            this.homeAddress = homeAddress;
        }
    }

    public static class ColumnPerson {
        @Id
        private String id;
        private String name;
        @Column
        private QueryAddress homeAddress;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public QueryAddress getHomeAddress() {
            return homeAddress;
        }

        public void setHomeAddress(final QueryAddress homeAddress) {
            this.homeAddress = homeAddress;
        }
    }

    public static class NamedColumnPerson {
        @Id
        private String id;
        private String name;
        @Column("home_addr")
        private QueryAddress homeAddress;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public QueryAddress getHomeAddress() {
            return homeAddress;
        }

        public void setHomeAddress(final QueryAddress homeAddress) {
            this.homeAddress = homeAddress;
        }
    }

    public static class LongDateBean {
        @JsonXmlField(dateFormat = "long")
        private LocalDate day;
        private String name;

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class RowBean {
        private String name;
        private Long score;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Long getScore() {
            return score;
        }

        public void setScore(final Long score) {
            this.score = score;
        }
    }
}
