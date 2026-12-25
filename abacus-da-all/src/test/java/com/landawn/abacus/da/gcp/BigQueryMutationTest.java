package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldElementType;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryParameterValue;
import com.google.cloud.bigquery.Range;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.NonUpdatable;
import com.landawn.abacus.annotation.ReadOnly;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;

import lombok.Data;

/**
 * DML mutation contracts for {@link BigQueryExecutor} ({@code insert}, {@code update}, {@code delete}, and key-condition resolution).
 */
public class BigQueryMutationTest extends BigQueryExecutorTestSupport {

    private static final long CALENDAR_MILLIS = 1_718_900_000_123L;

    // ---------------------------------------------------------------------------------------------------------------------
    // insert(Object) and insert(Class, Map)
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void insertEntityExecutesPositionalSql() throws Exception {
        final TestEntity entity = new TestEntity();
        entity.setId(1);
        entity.setName("Test");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final TableResult result = executor.insert(entity);

        assertSame(mockTableResult, result);
        final String sql = captureGeneratedSql();
        assertTrue(sql.contains("?"), sql);
        assertFalse(sql.contains(":"), sql);
    }

    @Test
    public void insertWithClassAndPropsExecutesPositionalSql() throws Exception {
        final Map<String, Object> props = new LinkedHashMap<>();
        props.put("id", 1);
        props.put("name", "Test");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final TableResult result = executor.insert(TestEntity.class, props);

        assertSame(mockTableResult, result);
        final String sql = captureGeneratedSql();
        assertTrue(sql.contains("?"), sql);
        assertFalse(sql.contains(":"), sql);
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "SCREAMING_SNAKE_CASE", "CAMEL_CASE" })
    public void insertWithMapSupportsConfiguredNamingPolicies(final NamingPolicy policy) throws Exception {
        final BigQueryExecutor exec = new BigQueryExecutor(mockBigQuery, policy);
        final Map<String, Object> props = new HashMap<>();
        props.put("id", 1);
        props.put("name", "X");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertSame(mockTableResult, exec.insert(TestEntity.class, props));
    }

    @Test
    public void camelAndScreamingInsertsCoverBeanAndEntityMapBranches() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        final BigQueryExecutor camel = new BigQueryExecutor(mockBigQuery, NamingPolicy.CAMEL_CASE);
        final BigQueryExecutor screaming = new BigQueryExecutor(mockBigQuery, NamingPolicy.SCREAMING_SNAKE_CASE);
        final NamedPerson person = new NamedPerson();
        person.setName("Ada");

        assertSame(mockTableResult, camel.insert(person));
        assertSame(mockTableResult, screaming.insert(person));

        final IllegalArgumentException camelEmpty = assertThrows(IllegalArgumentException.class, () -> camel.insert(new NamedPerson()));
        final IllegalArgumentException screamingEmpty = assertThrows(IllegalArgumentException.class, () -> screaming.insert(new NamedPerson()));
        assertEquals("No insertable values remain after removing null/default bean properties", camelEmpty.getMessage());
        assertEquals("No insertable values remain after removing null/default bean properties", screamingEmpty.getMessage());

        final NamedMap row = new NamedMap();
        row.put("name", "Ada");
        assertSame(mockTableResult, camel.insert(row));
        assertSame(mockTableResult, screaming.insert(row));

        final IllegalArgumentException camelEmptyMap = assertThrows(IllegalArgumentException.class, () -> camel.insert(new NamedMap()));
        final IllegalArgumentException screamingEmptyMap = assertThrows(IllegalArgumentException.class, () -> screaming.insert(new NamedMap()));
        assertEquals("entity map must not be empty", camelEmptyMap.getMessage());
        assertEquals("entity map must not be empty", screamingEmptyMap.getMessage());

        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery, times(4)).query(captor.capture());
        assertEquals("INSERT INTO namedPerson (name) VALUES (?)", captor.getAllValues().get(0).getQuery());
        assertEquals("INSERT INTO NAMED_PERSON (NAME) VALUES (?)", captor.getAllValues().get(1).getQuery());
        assertEquals("INSERT INTO namedMap (name) VALUES (?)", captor.getAllValues().get(2).getQuery());
        assertEquals("INSERT INTO NAMED_MAP (NAME) VALUES (?)", captor.getAllValues().get(3).getQuery());
    }

    @Test
    public void insertEntityKeepsZeroValuedIdPropertiesAcrossNamingPolicies() throws Exception {
        final BigQueryExecutor screaming = new BigQueryExecutor(mockBigQuery, NamingPolicy.SCREAMING_SNAKE_CASE);
        final BigQueryExecutor camel = new BigQueryExecutor(mockBigQuery, NamingPolicy.CAMEL_CASE);

        final TestEntity zeroId = new TestEntity();
        zeroId.setName("a");
        final TestEntity onlyZeroId = new TestEntity();
        final TestEntity nonZeroId = new TestEntity();
        nonZeroId.setId(7);
        nonZeroId.setName("b");
        final BoxedIdEntity boxedZero = new BoxedIdEntity();
        boxedZero.setKey(0L);
        boxedZero.setLabel("c");
        final BoxedIdEntity boxedNull = new BoxedIdEntity();
        boxedNull.setLabel("d");
        final ZeroCompositeKeyEntity compositeZero = new ZeroCompositeKeyEntity();
        compositeZero.setValue("e");

        assertAll(() -> {
            final QueryJobConfiguration config = captureInsert(executor, zeroId);
            assertEquals("INSERT INTO test_entity (id, name) VALUES (?, ?)", config.getQuery());
            assertEquals(Arrays.asList("0", "a"), parameterTexts(config));
        }, () -> {
            final QueryJobConfiguration config = captureInsert(screaming, zeroId);
            assertEquals("INSERT INTO TEST_ENTITY (ID, NAME) VALUES (?, ?)", config.getQuery());
            assertEquals(Arrays.asList("0", "a"), parameterTexts(config));
        }, () -> {
            final QueryJobConfiguration config = captureInsert(camel, zeroId);
            assertEquals("INSERT INTO testEntity (id, name) VALUES (?, ?)", config.getQuery());
            assertEquals(Arrays.asList("0", "a"), parameterTexts(config));
        }, () -> {
            final QueryJobConfiguration config = captureInsert(executor, onlyZeroId);
            assertEquals("INSERT INTO test_entity (id) VALUES (?)", config.getQuery());
            assertEquals(Arrays.asList("0"), parameterTexts(config));
        }, () -> {
            final QueryJobConfiguration config = captureInsert(executor, boxedZero);
            assertEquals("INSERT INTO boxed_id_entity (key, label) VALUES (?, ?)", config.getQuery());
            assertEquals(Arrays.asList("0", "c"), parameterTexts(config));
        }, () -> {
            final QueryJobConfiguration config = captureInsert(executor, compositeZero);
            assertEquals("INSERT INTO zero_composite_key_entity (part_a, part_b, value) VALUES (?, ?, ?)", config.getQuery());
            assertEquals(Arrays.asList("0", "0", "e"), parameterTexts(config));
        }, () -> {
            final QueryJobConfiguration config = captureInsert(executor, nonZeroId);
            assertEquals("INSERT INTO test_entity (id, name) VALUES (?, ?)", config.getQuery());
            assertEquals(Arrays.asList("7", "b"), parameterTexts(config));
        }, () -> {
            final QueryJobConfiguration config = captureInsert(executor, boxedNull);
            assertEquals("INSERT INTO boxed_id_entity (label) VALUES (?)", config.getQuery());
            assertEquals(Arrays.asList("d"), parameterTexts(config));
        }, () -> {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.insert(new BoxedIdEntity()));
            assertEquals("No insertable values remain after removing null/default bean properties", ex.getMessage());
        }, () -> assertThrows(IllegalArgumentException.class, () -> executor.insert(new Object())));
    }

    @Test
    public void insertEntityAnnotatedMapSubclassInsertsItsEntries() throws Exception {
        final AnnotatedMapEntity entity = new AnnotatedMapEntity();
        entity.put("code", 1);
        entity.setLabel("ignored");

        assertAll(() -> {
            final QueryJobConfiguration config = captureInsert(executor, entity);
            assertEquals("INSERT INTO annotated_map_entity (code) VALUES (?)", config.getQuery());
            assertEquals(Arrays.asList("1"), parameterTexts(config));
        }, () -> assertThrows(IllegalArgumentException.class, () -> executor.insert(new AnnotatedMapEntity())));
    }

    @Test
    public void bigDecimalBindsAsBigNumericParameter() throws Throwable {
        final PricedEntity priced = new PricedEntity();
        priced.setId(1L);
        priced.setPrice(new BigDecimal("12.50"));

        final QueryJobConfiguration config = captureAction(() -> executor.insert(priced));

        assertTrue(config.getQuery().endsWith(" (id, price) VALUES (?, ?)"), config.getQuery());
        assertEquals(StandardSQLTypeName.BIGNUMERIC, config.getPositionalParameters().get(1).getType());
        assertEquals("12.50", config.getPositionalParameters().get(1).getValue());
        assertEquals(StandardSQLTypeName.BIGNUMERIC, BigQueryExecutor.buildQueryParameterValue(BigDecimal.ONE).get(0).getType());
    }

    @Test
    public void calendarPropertyIsInsertedAsTimestamp() throws Exception {
        final CalendarEvent event = new CalendarEvent();
        event.setId("e2");
        event.setHappenedAt(sampleCalendar());

        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        executor.insert(event);

        final List<QueryParameterValue> params = capturedParameters();
        assertEquals(StandardSQLTypeName.STRING, params.get(0).getType());
        assertEquals(StandardSQLTypeName.TIMESTAMP, params.get(1).getType());
        assertEquals(QueryParameterValue.timestamp(CALENDAR_MILLIS * 1000L).getValue(), params.get(1).getValue());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // update(Object), update(Object, Set), and update(Class, Map, Condition)
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void updateEntityExecutesQuery() throws Exception {
        final TestEntity entity = new TestEntity();
        entity.setId(1);
        entity.setName("UpdatedTest");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final TableResult result = executor.update(entity);

        assertSame(mockTableResult, result);
        verify(mockBigQuery).query(any(QueryJobConfiguration.class));
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "SCREAMING_SNAKE_CASE", "CAMEL_CASE" })
    public void updateEntitySupportsConfiguredNamingPolicies(final NamingPolicy policy) throws Exception {
        final BigQueryExecutor exec = new BigQueryExecutor(mockBigQuery, policy);
        final TestEntity entity = new TestEntity();
        entity.setId(1);
        entity.setName("X");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertSame(mockTableResult, exec.update(entity));
    }

    @Test
    public void updateEntityWithCompositeKeySucceeds() throws Exception {
        final CompositeKeyEntity e = new CompositeKeyEntity();
        e.setIdA("1");
        e.setIdB("2");
        e.setValue("v");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertDoesNotThrow(() -> executor.update(e));
    }

    @Test
    public void updateEntityWithPrimaryKeyNamesExecutesPositionalSql() throws Exception {
        final TestEntity entity = new TestEntity();
        entity.setId(1);
        entity.setName("UpdatedTest");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final TableResult result = executor.update(entity, N.asSet("id"));

        assertSame(mockTableResult, result);
        final String sql = captureGeneratedSql();
        assertTrue(sql.contains("?"), sql);
        assertFalse(sql.contains(":"), sql);
    }

    @Test
    public void updateEntityExcludesNullNonKeyPropertiesFromSetClause() throws Exception {
        final TestEntityWithEmail entity = new TestEntityWithEmail();
        entity.setId(1);
        entity.setName("OnlyName");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        executor.update(entity, N.asSet("id"));

        final String sql = captureGeneratedSql();
        assertTrue(sql.contains("SET name = ? WHERE"), sql);
        assertFalse(sql.contains("email = ?"), sql);
    }

    @Test
    public void updateEntityAllNonKeyPropsNullThrows() {
        final TestEntityWithEmail entity = new TestEntityWithEmail();
        entity.setId(1);

        assertThrows(IllegalArgumentException.class, () -> executor.update(entity, N.asSet("id")));
    }

    @Test
    public void updateWithOnlyNonUpdatableValuesIsRejectedBeforeAnyQuery() throws Exception {
        final CalendarEvent readOnlyOnly = new CalendarEvent();
        readOnlyOnly.setId("e3");
        readOnlyOnly.setComputed("c");

        final CalendarEvent nonUpdatableOnly = new CalendarEvent();
        nonUpdatableOnly.setId("e3");
        nonUpdatableOnly.setCreatedBy("me");

        assertThrows(IllegalArgumentException.class, () -> executor.update(readOnlyOnly));
        assertThrows(IllegalArgumentException.class, () -> executor.update(nonUpdatableOnly));
        verify(mockBigQuery, never()).query(any(QueryJobConfiguration.class));

        final CalendarEvent keyOnly = new CalendarEvent();
        keyOnly.setId("e3");
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> executor.update(keyOnly));
        assertTrue(e.getMessage().contains("No non-null non-key properties"), e.getMessage());
    }

    @Test
    public void updateEntityWithNullKeyValueThrowsDescriptiveIAE() {
        final TestEntityWithStringKey entity = new TestEntityWithStringKey();
        entity.setValue("v");

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.update(entity, N.asSet("id")));
        assertTrue(ex.getMessage().contains("No property value specified in entity for key names"));
    }

    @Test
    public void updateEntityWithKeysRejectsEmptyKeyValueButBindsWhitespaceKeyValue() throws Exception {
        final TestEntityWithStringKey emptyKey = new TestEntityWithStringKey();
        emptyKey.setId("");
        emptyKey.setValue("v");

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.update(emptyKey, N.asSet("id")));
        assertTrue(ex.getMessage().contains("No property value specified in entity for key names"));
        verify(mockBigQuery, times(0)).query(any(QueryJobConfiguration.class));

        final TestEntityWithStringKey whitespaceKey = new TestEntityWithStringKey();
        whitespaceKey.setId(" ");
        whitespaceKey.setValue("v");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        executor.update(whitespaceKey, N.asSet("id"));

        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(captor.capture());
        assertEquals("UPDATE test_entity_with_string_key SET value = ? WHERE id = ?", captor.getValue().getQuery());
        assertEquals(2, captor.getValue().getPositionalParameters().size());
        assertEquals(" ", captor.getValue().getPositionalParameters().get(1).getValue());
    }

    @Test
    public void updateEntityWithoutKeyPropertiesReportsMissingKeyNames() throws Exception {
        final KeylessEntity entity = new KeylessEntity();
        entity.setName("n");

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.update(entity));

        assertTrue(ex.getMessage().contains("No key names defined for entity class: KeylessEntity"), ex.getMessage());
        assertEquals(ex.getMessage(), assertThrows(IllegalArgumentException.class, () -> executor.delete(entity)).getMessage());
        verify(mockBigQuery, times(0)).query(any(QueryJobConfiguration.class));
    }

    @Test
    public void updateRejectsNullEntityAndEmptyInputs() {
        final TestEntity entity = new TestEntity();
        entity.setId(1);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.update((Object) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.update((Object) null, N.asSet("id"))),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.update(entity, N.toSet())),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.update(TestEntity.class, new HashMap<>(), Filters.eq("id", 1))));
    }

    @Test
    public void updateWithClassPropsAndConditionExecutesPositionalSql() throws Exception {
        final Map<String, Object> props = new LinkedHashMap<>();
        props.put("name", "UpdatedTest");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final TableResult result = executor.update(TestEntity.class, props, Filters.eq("id", 1));

        assertSame(mockTableResult, result);
        final String sql = captureGeneratedSql();
        assertTrue(sql.contains("?"), sql);
        assertFalse(sql.contains(":"), sql);
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "SCREAMING_SNAKE_CASE", "CAMEL_CASE" })
    public void updateWithMapSupportsConfiguredNamingPolicies(final NamingPolicy policy) throws Exception {
        final BigQueryExecutor exec = new BigQueryExecutor(mockBigQuery, policy);
        final Map<String, Object> props = new HashMap<>();
        props.put("name", "Y");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertSame(mockTableResult, exec.update(TestEntity.class, props, Filters.eq("id", 1)));
    }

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

    @Test
    public void updateKeyThatNamesNoPropertyKeepsItsSpelling() throws Exception {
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

    @Test
    public void updateExcludesColumnSpelledKeyAndSkipsNonUpdatableGetters() throws Throwable {
        final ColumnKeyedEntity entity = new ColumnKeyedEntity();
        entity.setCustomerId("C-1");
        entity.setName("Alice");

        final QueryJobConfiguration config = captureAction(() -> executor.update(entity, N.asSet("customer_id")));
        assertEquals("UPDATE column_keyed_entity SET name = ? WHERE customer_id = ?", config.getQuery());
        assertEquals(Arrays.asList("Alice", "C-1"), parameterTexts(config));

        final ColumnKeyedEntity onlyKeyNonNull = new ColumnKeyedEntity();
        onlyKeyNonNull.setCustomerId("C-1");
        assertThrows(IllegalArgumentException.class, () -> executor.update(onlyKeyNonNull, N.asSet("customer_id")));
        assertEquals(0, onlyKeyNonNull.explodingReadOnlyCalls);

        final Set<String> nullKeySet = new HashSet<>();
        nullKeySet.add(null);
        assertThrows(IllegalArgumentException.class, () -> executor.update(entity, nullKeySet));
        assertThrows(IllegalArgumentException.class, () -> executor.update(entity, N.asSet("")));

        final ConcurrentKeyedMapEntity mapEntity = new ConcurrentKeyedMapEntity();
        mapEntity.put("id", "1");
        mapEntity.put("name", "Bob");
        assertThrows(IllegalArgumentException.class, () -> executor.update(mapEntity, nullKeySet));
        assertThrows(IllegalArgumentException.class, () -> executor.update(mapEntity, N.asSet("")));

        final RangeEntity rangeEntity = new RangeEntity();
        rangeEntity.setId(1L);
        final FieldElementType dateType = FieldElementType.newBuilder().setType("DATE").build();
        rangeEntity.setPeriod(Range.of("[2024-01-01, 2024-12-31)", dateType));
        final QueryJobConfiguration insertRangeConfig = captureAction(() -> executor.insert(rangeEntity));
        assertEquals(StandardSQLTypeName.RANGE, insertRangeConfig.getPositionalParameters().get(1).getType());
    }

    @Test
    public void calendarPropertyReadFromTimestampIsWrittenBackAsTimestamp() throws Exception {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.STRING), Field.of("happened_at", StandardSQLTypeName.TIMESTAMP));
        final FieldValueList row = FieldValueList.of(Arrays.asList(verifyCell("e1"), verifyCell("1718900000.123456")), fields);
        final CalendarEvent event = BigQueryExecutor.toEntity(fields, row, CalendarEvent.class);

        assertEquals(CALENDAR_MILLIS, event.getHappenedAt().getTimeInMillis());

        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        executor.update(event);

        final List<QueryParameterValue> params = capturedParameters();
        assertEquals(2, params.size());
        assertEquals(StandardSQLTypeName.TIMESTAMP, params.get(0).getType());
        assertEquals(QueryParameterValue.timestamp(CALENDAR_MILLIS * 1000L).getValue(), params.get(0).getValue());
        assertEquals("e1", params.get(1).getValue());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // delete(Object), delete(Class, Object...), and delete(Class, Condition)
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void deleteEntityExecutesQuery() throws Exception {
        final TestEntity entity = new TestEntity();
        entity.setId(1);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final TableResult result = executor.delete(entity);

        assertSame(mockTableResult, result);
        verify(mockBigQuery).query(any(QueryJobConfiguration.class));
    }

    @Test
    public void deleteEntityRejectsNullEntityAndMissingOrEmptyKeyValue() {
        final TestEntityWithStringKey nullKey = new TestEntityWithStringKey();
        nullKey.setId(null);

        final TestEntityWithStringKey emptyKey = new TestEntityWithStringKey();
        emptyKey.setId("");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.delete((Object) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.delete(nullKey)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.delete(emptyKey)));
    }

    @Test
    public void deleteWithClassAndIdsExecutesQuery() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final TableResult result = executor.delete(TestEntity.class, 1);

        assertSame(mockTableResult, result);
        verify(mockBigQuery).query(any(QueryJobConfiguration.class));
    }

    @Test
    public void deleteWithIdsRejectsInvalidArguments() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.delete(TestEntity.class, new Object[0])),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.delete(TestEntity.class, (Object[]) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.delete(TestEntity.class, 1, 2)));
    }

    @Test
    public void deleteWithClassAndConditionExecutesPositionalSql() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final TableResult result = executor.delete(TestEntity.class, Filters.eq("id", 1));

        assertSame(mockTableResult, result);
        final String sql = captureGeneratedSql();
        assertTrue(sql.contains("?"), sql);
        assertFalse(sql.contains(":"), sql);
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "SCREAMING_SNAKE_CASE", "CAMEL_CASE" })
    public void deleteSupportsConfiguredNamingPolicies(final NamingPolicy policy) throws Exception {
        final BigQueryExecutor exec = new BigQueryExecutor(mockBigQuery, policy);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        assertSame(mockTableResult, exec.delete(TestEntity.class, Filters.eq("id", 1)));
    }

    @Test
    public void updateAndDeleteOfAnnotatedMapSubclassUseItsEntries() throws Exception {
        final KeyedMapEntity entity = new KeyedMapEntity();
        entity.setId(5L);
        entity.put("id", 1);
        entity.put("name", "n");
        entity.put("note", null);

        final KeyedMapEntity noKeyEntry = new KeyedMapEntity();
        noKeyEntry.setId(5L);
        noKeyEntry.put("name", "n");

        final KeyedMapEntity nothingToSet = new KeyedMapEntity();
        nothingToSet.put("id", 1);
        nothingToSet.put("name", null);

        final LinkedHashMap<String, Object> plainMap = new LinkedHashMap<>();
        plainMap.put("id", 1);
        plainMap.put("name", "n");

        assertAll(() -> {
            final QueryJobConfiguration config = captureAction(() -> executor.update(entity));
            assertEquals("UPDATE keyed_map SET name = ? WHERE id = ?", config.getQuery());
            assertEquals(Arrays.asList("n", "1"), parameterTexts(config));
        }, () -> {
            final QueryJobConfiguration config = captureAction(() -> executor.update(entity, N.asSet("id")));
            assertEquals("UPDATE keyed_map SET name = ? WHERE id = ?", config.getQuery());
            assertEquals(Arrays.asList("n", "1"), parameterTexts(config));
        }, () -> {
            final QueryJobConfiguration config = captureAction(() -> executor.delete(entity));
            assertEquals("DELETE FROM keyed_map WHERE id = ?", config.getQuery());
            assertEquals(Arrays.asList("1"), parameterTexts(config));
        }, () -> {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.update(noKeyEntry));
            assertEquals("No property value specified in entity for key names: [id]", ex.getMessage());
        }, () -> {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.delete(noKeyEntry));
            assertEquals("No property value specified in entity for key names: [id]", ex.getMessage());
        }, () -> {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.update(nothingToSet));
            assertEquals("No non-null non-key properties to update in the given entity", ex.getMessage());
        }, () -> {
            final KeyedMapEntity toInsert = new KeyedMapEntity();
            toInsert.setId(5L);
            toInsert.put("id", 1);
            toInsert.put("name", "n");
            final QueryJobConfiguration config = captureAction(() -> executor.insert(toInsert));
            assertEquals("INSERT INTO keyed_map (id, name) VALUES (?, ?)", config.getQuery());
            assertEquals(Arrays.asList("1", "n"), parameterTexts(config));
        }, () -> assertThrows(IllegalArgumentException.class, () -> executor.update(plainMap, N.asSet("id"))),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.delete(plainMap)));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Key-to-condition helpers and composite @Column keys across naming policies
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void entityToConditionCompositeKeyAcceptsPresentKeysAndRejectsNullKey() throws Exception {
        final CompositeKeyEntity valid = new CompositeKeyEntity();
        valid.setIdA("1");
        valid.setIdB("2");
        valid.setValue("v");
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        assertDoesNotThrow(() -> executor.delete(valid));

        final CompositeKeyEntity missingSecond = new CompositeKeyEntity();
        missingSecond.setIdA("1");
        missingSecond.setValue("v");
        assertThrows(IllegalArgumentException.class, () -> executor.delete(missingSecond));
    }

    @Test
    public void idsToConditionCompositeAndValidationContracts() throws Exception {
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockTableResult.iterateAll()).thenReturn(new ArrayList<>());

        assertDoesNotThrow(() -> executor.exists(CompositeKeyEntity.class, "1", "2"));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.exists(TestEntity.class, new Object[0])),
                () -> assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.idsToCondition(null, "x")),
                () -> assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.idsToCondition(null, new Object[0])),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.exists(CompositeKeyEntity.class, "1")),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.exists(TestEntity.class, 1, 2, 3)), () -> {
                    final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                            () -> BigQueryExecutor.idsToCondition(KeylessEntity.class, "x"));
                    assertTrue(ex.getMessage().contains("No @Id-annotated or id-named property"));
                });
    }

    @Test
    public void keyBasedMethodsRejectNullTargetClass() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.delete((Class<?>) null, "id1")),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.exists((Class<?>) null, "id1")),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.exists((Class<?>) null, Filters.eq("id", 1))));
    }

    @Test
    public void compositeColumnKeyStatementsUnderEveryNamingPolicy() throws Exception {
        final Order order = new Order();
        order.setOrderId("A1");
        order.setLineNo(0);
        order.setCustomerName("Bob");
        order.setAmount(1.5);
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockTableResult.getValues()).thenReturn(List.of());

        for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final BigQueryExecutor ex = new BigQueryExecutor(mockBigQuery, policy);
            final String line = switch (policy) {
                case SNAKE_CASE -> "line_no";
                case SCREAMING_SNAKE_CASE -> "LINE_NO";
                default -> "lineNo";
            };
            final String customer = switch (policy) {
                case SNAKE_CASE -> "customer_name";
                case SCREAMING_SNAKE_CASE -> "CUSTOMER_NAME";
                default -> "customerName";
            };

            QueryJobConfiguration config = captureRunnable(() -> ex.insert(order));
            assertEquals("INSERT INTO ds.orders (order_no, " + line + ", " + customer + ", amt) VALUES (?, ?, ?, ?)", config.getQuery(), policy.name());
            assertEquals(List.of("STRING:A1", "INT64:0", "STRING:Bob", "FLOAT64:1.5"), typedParams(config));

            config = captureRunnable(() -> ex.update(order));
            assertEquals("UPDATE ds.orders SET " + customer + " = ?, amt = ? WHERE (order_no = ?) AND (" + line + " = ?)", config.getQuery(), policy.name());
            assertEquals(List.of("STRING:Bob", "FLOAT64:1.5", "STRING:A1", "INT64:0"), typedParams(config));

            config = captureRunnable(() -> ex.update(order, Set.of("order_no")));
            assertEquals("UPDATE ds.orders SET " + line + " = ?, " + customer + " = ?, amt = ? WHERE order_no = ?", config.getQuery(), policy.name());

            config = captureRunnable(() -> ex.delete(order));
            assertEquals("DELETE FROM ds.orders WHERE (order_no = ?) AND (" + line + " = ?)", config.getQuery(), policy.name());
            assertEquals(List.of("STRING:A1", "INT64:0"), typedParams(config));

            assertEquals(config.getQuery(), captureRunnable(() -> ex.delete(Order.class, "A1", 0L)).getQuery(), policy.name());

            config = captureRunnable(() -> ex.exists(Order.class, "A1", 0L));
            assertEquals("SELECT order_no AS `orderId`, " + line + " AS `lineNo` FROM ds.orders WHERE (order_no = ?) AND (" + line + " = ?) LIMIT 1",
                    config.getQuery(), policy.name());

            config = captureRunnable(() -> ex.queryForSingleValue(Order.class, Double.class, "amount", Filters.eq("orderId", "A1")));
            assertEquals("SELECT amt AS `amount` FROM ds.orders WHERE order_no = ? LIMIT 1", config.getQuery(), policy.name());
        }
    }

    @Test
    public void updateResolvesKeyNameThroughColumnToPropNameMapWhenBeanInfoLookupMisses() throws Exception {
        final var map = com.landawn.abacus.query.QueryUtil.columnToPropNameMap(SharpFoldCustomer.class);
        final var beanInfo = com.landawn.abacus.parser.ParserUtil.getBeanInfo(SharpFoldCustomer.class);
        assertNull(com.landawn.abacus.da.DottedPaths.property(beanInfo, "STRASSE"));
        assertEquals("code", map.get("STRASSE"));

        final SharpFoldCustomer entity = new SharpFoldCustomer();
        entity.setCode("C-42");
        entity.setName("Ada");

        final QueryJobConfiguration config = captureRunnable(() -> executor.update(entity, Set.of("STRASSE")));
        assertTrue(config.getQuery().contains("SET name = ? WHERE "), config::getQuery);
        assertEquals(List.of("Ada", "C-42"), parameterTexts(config));

        assertThrows(IllegalArgumentException.class, () -> executor.update(entity, Set.of("nonexistent_col")));
    }

    @Test
    public void arrayQueryParameterKeyDistinguishesNullFromPopulatedArray() throws Exception {
        final KeyMapEntity emptyKey = new KeyMapEntity();
        emptyKey.put("tags", QueryParameterValue.newBuilder().setType(StandardSQLTypeName.ARRAY).setArrayType(StandardSQLTypeName.STRING).build());
        emptyKey.put("label", "v1");
        assertThrows(IllegalArgumentException.class, () -> executor.update(emptyKey, Set.of("tags")));

        final KeyMapEntity presentKey = new KeyMapEntity();
        presentKey.put("tags", QueryParameterValue.array(new String[] { "a", "b" }, StandardSQLTypeName.STRING));
        presentKey.put("label", "v2");
        final QueryJobConfiguration config = captureRunnable(() -> executor.update(presentKey, Set.of("tags")));
        assertEquals(2, config.getPositionalParameters().size());
        assertEquals(StandardSQLTypeName.ARRAY, config.getPositionalParameters().get(1).getType());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Helpers & fixture types
    // ---------------------------------------------------------------------------------------------------------------------

    private QueryJobConfiguration captureInsert(final BigQueryExecutor bqExecutor, final Object entity) throws Exception {
        clearInvocations(mockBigQuery);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        bqExecutor.insert(entity);

        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(captor.capture());
        return captor.getValue();
    }

    private QueryJobConfiguration captureAction(final Executable call) throws Throwable {
        clearInvocations(mockBigQuery);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        call.execute();

        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(captor.capture());
        return captor.getValue();
    }

    private QueryJobConfiguration captureRunnable(final Runnable call) throws InterruptedException {
        clearInvocations(mockBigQuery);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        call.run();
        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(captor.capture());
        return captor.getValue();
    }

    private List<QueryParameterValue> capturedParameters() throws Exception {
        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(captor.capture());
        return captor.getValue().getPositionalParameters();
    }

    private static List<String> parameterTexts(final QueryJobConfiguration config) {
        final List<String> texts = new ArrayList<>();
        for (final QueryParameterValue value : config.getPositionalParameters()) {
            texts.add(value.getValue());
        }
        return texts;
    }

    private static List<String> typedParams(final QueryJobConfiguration config) {
        return config.getPositionalParameters().stream().map(p -> p.getType() + ":" + p.getValue()).toList();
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

    private static GregorianCalendar sampleCalendar() {
        final GregorianCalendar calendar = new GregorianCalendar(TimeZone.getTimeZone("America/Los_Angeles"));
        calendar.setTimeInMillis(CALENDAR_MILLIS);
        return calendar;
    }

    public static class CompositeKeyEntity {
        @Id
        private String idA;
        @Id
        private String idB;
        private String value;

        public String getIdA() {
            return idA;
        }

        public void setIdA(final String idA) {
            this.idA = idA;
        }

        public String getIdB() {
            return idB;
        }

        public void setIdB(final String idB) {
            this.idB = idB;
        }

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    public static class KeylessEntity {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class TestEntityWithStringKey {
        private String id;
        private String value;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    public static class TestEntityWithEmail {
        private int id;
        private String name;
        private String email;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getEmail() {
            return email;
        }

        public void setEmail(final String email) {
            this.email = email;
        }
    }

    public static class BoxedIdEntity {
        @Id
        private Long key;
        private String label;

        public Long getKey() {
            return key;
        }

        public void setKey(final Long key) {
            this.key = key;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class ZeroCompositeKeyEntity {
        @Id
        private int partA;
        @Id
        private long partB;
        private String value;

        public int getPartA() {
            return partA;
        }

        public void setPartA(final int partA) {
            this.partA = partA;
        }

        public long getPartB() {
            return partB;
        }

        public void setPartB(final long partB) {
            this.partB = partB;
        }

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    @Entity
    public static class AnnotatedMapEntity extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    @Entity
    @Table("keyed_map")
    public static class KeyedMapEntity extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        @Id
        private Long id;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }
    }

    public static class PricedEntity {
        private long id;
        private BigDecimal price;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public BigDecimal getPrice() {
            return price;
        }

        public void setPrice(final BigDecimal price) {
            this.price = price;
        }
    }

    @Entity
    public static class ColumnKeyedEntity {
        @Id
        @Column("customer_id")
        private String customerId;
        private String name;
        @ReadOnly
        private String derived = "ignore";
        int explodingReadOnlyCalls;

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

        public String getDerived() {
            explodingReadOnlyCalls++;
            throw new IllegalStateException("Read-only getter should not be invoked by prepareUpdate");
        }
    }

    @Entity
    @Table("concurrent_map")
    public static class ConcurrentKeyedMapEntity extends ConcurrentHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    public static class RangeEntity {
        @Id
        private long id;
        private Range period;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public Range getPeriod() {
            return period;
        }

        public void setPeriod(final Range period) {
            this.period = period;
        }
    }

    @Data
    @Table(name = "ds.orders")
    public static class Order {
        @Id
        @Column(name = "order_no")
        private String orderId;
        @Id
        private long lineNo;
        private String customerName;
        @Column(name = "amt")
        private Double amount;
    }

    @Entity
    public static class NamedMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class NamedPerson {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Table("ds.events")
    public static class CalendarEvent {
        @Id
        private String id;
        private Calendar happenedAt;
        @ReadOnly
        private String computed;
        @NonUpdatable
        private String createdBy;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Calendar getHappenedAt() {
            return happenedAt;
        }

        public void setHappenedAt(final Calendar happenedAt) {
            this.happenedAt = happenedAt;
        }

        public String getComputed() {
            return computed;
        }

        public void setComputed(final String computed) {
            this.computed = computed;
        }

        public String getCreatedBy() {
            return createdBy;
        }

        public void setCreatedBy(final String createdBy) {
            this.createdBy = createdBy;
        }
    }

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

    @Table("customers")
    public static class SharpFoldCustomer {
        @com.landawn.abacus.annotation.JsonXmlField(name = "fixed")
        private String straße;
        @Column("straße")
        private String code;
        private String name;

        public String getStraße() {
            return straße;
        }

        public void setStraße(final String straße) {
            this.straße = straße;
        }

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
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
}
