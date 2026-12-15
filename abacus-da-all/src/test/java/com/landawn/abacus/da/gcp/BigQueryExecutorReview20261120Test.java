package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryParameterValue;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Review 2026-11-20 regressions for {@link BigQueryExecutor}.
 */
public class BigQueryExecutorReview20261120Test extends BigQueryExecutorTestSupport {

    public static class KeyCustomer {
        private String customerId;
        private String name;

        public String getCustomerId() {
            return customerId;
        }

        public void setCustomerId(final String customerId) {
            this.customerId = customerId;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class KeyColumnCustomer {
        @Column("cust_no")
        private String customerId;
        private String name;

        public String getCustomerId() {
            return customerId;
        }

        public void setCustomerId(final String customerId) {
            this.customerId = customerId;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class KeyInner {
        private String code;

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }
    }

    public static class KeyNested {
        private KeyInner inner;
        private String name;

        public KeyInner getInner() {
            return inner;
        }

        public void setInner(final KeyInner inner) {
            this.inner = inner;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Entity
    public static class KeyMapEntity extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    public static class PlanPeriod {
        private String name;
        private Instant at;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Instant getAt() {
            return at;
        }

        public void setAt(final Instant at) {
            this.at = at;
        }
    }

    public static class PlanHolder {
        private List<PlanPeriod> periods;
        private PlanPeriod[] history;

        public List<PlanPeriod> getPeriods() {
            return periods;
        }

        public void setPeriods(final List<PlanPeriod> periods) {
            this.periods = periods;
        }

        public PlanPeriod[] getHistory() {
            return history;
        }

        public void setHistory(final PlanPeriod[] history) {
            this.history = history;
        }
    }

    private static String updateSql(final NamingPolicy namingPolicy, final Object entity, final String... keyNames) throws Exception {
        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(mock(TableResult.class));

        new BigQueryExecutor(client, namingPolicy).update(entity, new LinkedHashSet<>(Arrays.asList(keyNames)));

        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(client).query(captor.capture());
        final List<String> params = new ArrayList<>();

        for (final QueryParameterValue param : captor.getValue().getPositionalParameters()) {
            params.add(param.getValue());
        }

        return captor.getValue().getQuery() + " " + params;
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

    /**
     * {@code update(entity, primaryKeyNames)} accepts a key by a lenient spelling of its property ({@code customer_id},
     * {@code CUSTOMER_ID}, {@code customerid} for {@code customerId}) or by its column spelling ({@code cust_no}/{@code CUST_NO}
     * for {@code @Column("cust_no")}) and reads the value from the resolved property, but built the WHERE condition from the
     * spelling as given, which the SQL builder emits as written (or re-spells under the naming policy): {@code WHERE customer_id = ?}
     * for a column named {@code cust_no}, {@code WHERE custNo = ?} for {@code CUST_NO} under {@code CAMEL_CASE}, {@code WHERE customerid
     * = ?} for {@code customerid}. Fails on pre-fix code. The condition now names the resolved property, so every spelling gives the
     * statement the property name gives under each naming policy.
     */
    @Test
    public void updateKeyGivenByAnySpellingNamesTheResolvedColumn() {
        final List<Executable> checks = new ArrayList<>();

        for (final NamingPolicy policy : new NamingPolicy[] { NamingPolicy.CAMEL_CASE, NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE }) {
            final String expectedPlain = switch (policy) {
                case CAMEL_CASE -> "UPDATE keyCustomer SET name = ? WHERE customerId = ? [n, C]";
                case SNAKE_CASE -> "UPDATE key_customer SET name = ? WHERE customer_id = ? [n, C]";
                default -> "UPDATE KEY_CUSTOMER SET NAME = ? WHERE CUSTOMER_ID = ? [n, C]";
            };
            final String expectedColumn = switch (policy) {
                case CAMEL_CASE -> "UPDATE keyColumnCustomer SET name = ? WHERE cust_no = ? [n, C]";
                case SNAKE_CASE -> "UPDATE key_column_customer SET name = ? WHERE cust_no = ? [n, C]";
                default -> "UPDATE KEY_COLUMN_CUSTOMER SET NAME = ? WHERE cust_no = ? [n, C]";
            };

            for (final String key : new String[] { "customerId", "customer_id", "CUSTOMER_ID", "customerid" }) {
                checks.add(() -> {
                    final KeyCustomer entity = new KeyCustomer();
                    entity.setCustomerId("C");
                    entity.setName("n");
                    assertEquals(expectedPlain, updateSql(policy, entity, key), policy + " key " + key);
                });
            }

            for (final String key : new String[] { "customerId", "customer_id", "CUSTOMER_ID", "cust_no", "CUST_NO" }) {
                checks.add(() -> {
                    final KeyColumnCustomer entity = new KeyColumnCustomer();
                    entity.setCustomerId("C");
                    entity.setName("n");
                    assertEquals(expectedColumn, updateSql(policy, entity, key), policy + " @Column key " + key);
                });
            }
        }

        assertAll(checks);
    }

    /**
     * Guard (unchanged by the fix): a key that names no property keeps its spelling: a dotted path is read through the path, the
     * key of an {@code @Entity} {@code Map} subclass is its entry, and an unknown name still fails.
     */
    @Test
    public void updateKeyThatNamesNoPropertyKeepsItsSpelling() throws Exception {
        // A dotted key is read through its path and handed to the SQL builder as given (which renders it with its own
        // sub-entity rule): the value bound is the path's value.
        final KeyNested nested = new KeyNested();
        final KeyInner inner = new KeyInner();
        inner.setCode("X");
        nested.setInner(inner);
        nested.setName("nm");
        assertTrue(updateSql(NamingPolicy.SNAKE_CASE, nested, "inner.code").endsWith(".code = ? [nm, X]"));

        final KeyMapEntity mapEntity = new KeyMapEntity();
        mapEntity.put("customer_id", "C");
        mapEntity.put("name", "n");
        assertEquals("UPDATE key_map_entity SET name = ? WHERE customer_id = ? [n, C]", updateSql(NamingPolicy.SNAKE_CASE, mapEntity, "customer_id"));

        final KeyCustomer customer = new KeyCustomer();
        customer.setCustomerId("C");
        customer.setName("n");
        assertThrows(IllegalArgumentException.class, () -> updateSql(NamingPolicy.SNAKE_CASE, customer, "nope"));
    }

    /**
     * {@code queryForSingleValue}/{@code queryForSingleNonNull} of a result without a schema read the first cell without its column
     * type, so a {@code BYTES} cell's base64 text went to {@code byte[]} as text ({@code NumberFormatException}) and a
     * {@code TIMESTAMP} cell's epoch seconds failed to parse as an {@code Instant}, while {@code stream} of the same result decoded
     * them with the schema attached to the row. Fails on pre-fix code. A row without any schema is still read as text, as by
     * {@code stream}.
     */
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

    /**
     * A {@code FieldValueList} row class (it is a {@code List}) took the {@code Collection} row branch, which cannot create one,
     * so every row failed with "Not able to create instance for collection" in {@code toList}, {@code list} and {@code stream}.
     * Fails on pre-fix code. Each row is now returned as the client returned it, as {@code stream(QueryJobConfiguration)} does,
     * with or without a result schema; a row of one {@code STRUCT} (or {@code REPEATED}) column is the row itself, as for a
     * {@code List} row class, while {@code queryForSingleValue(FieldValueList.class, ...)} still returns the first cell's value.
     */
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
            final BigQueryExecutor executor = executorFor(withSchema);
            final BigQueryExecutor schemaLess = executorFor(result(null, row));

            checks.add(() -> assertSame(row, BigQueryExecutor.toList(withSchema, FieldValueList.class).get(0)));
            checks.add(() -> assertSame(row, executor.list(FieldValueList.class, "SELECT * FROM t").get(0)));
            checks.add(() -> assertSame(row, executor.stream(FieldValueList.class, "SELECT * FROM t").first().orElseThrow()));
            checks.add(() -> assertSame(row, executor.stream(FieldValueList.class, QueryJobConfiguration.of("SELECT * FROM t")).first().orElseThrow()));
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

    /**
     * The STRUCT elements of a {@code REPEATED STRUCT} value mapped to a bean element type were each mapped through readBean,
     * which built a new column-to-property plan (one {@code QueryUtil.columnToPropNameMap} lookup plus a property lookup per
     * sub-field) for every element. The plan is now built once per value, so a 5-element {@code List<PlanPeriod>} and a
     * 5-element {@code PlanPeriod[]} take one plan each (pre-fix code: 5 each, so this fails there), with the same mapped elements.
     */
    @Test
    public void repeatedStructBeanElementsShareOnePlanPerValue() throws Exception {
        final FieldList sub = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("at", StandardSQLTypeName.TIMESTAMP));
        final FieldList fields = FieldList.of(verifyRepeatedStruct("periods", sub), verifyRepeatedStruct("history", sub));
        final List<FieldValue> elements = new ArrayList<>();

        for (int i = 0; i < 5; i++) {
            elements.add(fixBqRecord(verifyCell("n" + i), verifyCell(String.valueOf(1_700_000_000L + i))));
        }

        final FieldValue value = FieldValue.of(FieldValue.Attribute.REPEATED, FieldValueList.of(elements));
        final FieldValueList row = FieldValueList.of(List.of(value, value), fields);
        final AtomicInteger periodPlans = new AtomicInteger();
        final PlanHolder holder;

        try (MockedStatic<QueryUtil> ignored = mockStatic(QueryUtil.class, invocation -> {
            if ("columnToPropNameMap".equals(invocation.getMethod().getName()) && invocation.getArgument(0) == PlanPeriod.class) {
                periodPlans.incrementAndGet();
            }

            return invocation.callRealMethod();
        })) {
            holder = BigQueryExecutor.toEntity(fields, row, PlanHolder.class);
        }

        assertEquals(2, periodPlans.get(), "one plan per REPEATED STRUCT value, not one per element");
        assertEquals(5, holder.getPeriods().size());
        assertEquals(5, holder.getHistory().length);

        for (int i = 0; i < 5; i++) {
            assertEquals("n" + i, holder.getPeriods().get(i).getName());
            assertEquals(Instant.ofEpochSecond(1_700_000_000L + i), holder.getPeriods().get(i).getAt());
            assertEquals("n" + i, holder.getHistory()[i].getName());
            assertEquals(Instant.ofEpochSecond(1_700_000_000L + i), holder.getHistory()[i].getAt());
        }

        // Unchanged: an element narrower than the element schema still fails, naming both counts.
        final FieldValueList narrow = FieldValueList.of(List.of(fixBqRepeated(fixBqRecord(verifyCell("n"))), fixBqRepeated()), fields);
        assertEquals("Schema field count (2) does not match row value count (1)",
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, narrow, PlanHolder.class)).getMessage());
    }
}
