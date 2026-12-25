/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.AbstractCollection;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.OperationType;
import com.landawn.abacus.util.Tuple;

public class CassandraExecutorBaseStatementTest extends CassandraExecutorBaseTestSupport {

    private static final List<NamingPolicy> NAMING_POLICIES = List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE);
    private static final Pattern INSERT_PATTERN = Pattern.compile("INSERT INTO \\S+ \\((.+)\\) VALUES \\((.+)\\)");

    // ---- prepareInsert ----

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesEntityInsertForNamingPolicy(final NamingCase names) {
        final TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        final SP statement = current.exposedPrepareInsert(namingEntity());

        assertEquals("INSERT INTO people (" + names.keyColumn() + ", " + names.valueColumn() + ") VALUES (:accountId, :displayName)", statement.query());
        assertEquals(List.of(1L, "Ada"), statement.parameters());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesMapInsertForNamingPolicy(final NamingCase names) {
        final TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        final Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("accountId", 1L);
        properties.put("displayName", "Ada");
        final SP statement = current.exposedPrepareInsert(NamingEntity.class, properties);

        assertEquals("INSERT INTO people (" + names.keyColumn() + ", " + names.valueColumn() + ") VALUES (:accountId, :displayName)", statement.query());
        assertEquals(List.of(1L, "Ada"), statement.parameters());
    }

    @Test
    public void insertEntityKeepsZeroValuedKeyColumns() {
        final ZeroKeyEntity single = new ZeroKeyEntity();
        single.setName("zero");

        final ZeroCompositeKeyEntity composite = new ZeroCompositeKeyEntity();
        composite.setValue("v");

        final ZeroCompositeKeyEntity partlyZero = new ZeroCompositeKeyEntity();
        partlyZero.setClusteringKey(5L);
        partlyZero.setValue("v");

        final NullableKeyEntity nullKey = new NullableKeyEntity();
        nullKey.setName("n");

        final NullableKeyEntity conventionalZeroId = new NullableKeyEntity();
        conventionalZeroId.setId(0L);
        conventionalZeroId.setName("n");

        final TestCassandraExecutor snake = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final TestCassandraExecutor screaming = new TestCassandraExecutor(NamingPolicy.SCREAMING_SNAKE_CASE);
        final TestCassandraExecutor camel = new TestCassandraExecutor(NamingPolicy.CAMEL_CASE);

        assertAll(() -> assertInsert("INSERT INTO zero_keys (bucket, name) VALUES (:bucket, :name)", List.of(0, "zero"), snake.exposedPrepareInsert(single)),
                () -> assertInsert("INSERT INTO zero_keys (BUCKET, NAME) VALUES (:bucket, :name)", List.of(0, "zero"), screaming.exposedPrepareInsert(single)),
                () -> assertInsert("INSERT INTO zero_keys (bucket, name) VALUES (:bucket, :name)", List.of(0, "zero"), camel.exposedPrepareInsert(single)),
                () -> assertInsert("INSERT INTO zero_pairs (partition_key, clustering_key, value) VALUES (:partitionKey, :clusteringKey, :value)",
                        List.of(0, 0L, "v"), snake.exposedPrepareInsert(composite)),
                () -> assertInsert("INSERT INTO zero_pairs (partition_key, clustering_key, value) VALUES (:partitionKey, :clusteringKey, :value)",
                        List.of(0, 5L, "v"), snake.exposedPrepareInsert(partlyZero)),
                () -> assertInsert("INSERT INTO nullable_keys (id, name) VALUES (:id, :name)", List.of(0L, "n"),
                        snake.exposedPrepareInsert(conventionalZeroId)),
                () -> assertInsert("INSERT INTO nullable_keys (name) VALUES (:name)", List.of("n"), snake.exposedPrepareInsert(nullKey)));
    }

    @Test
    public void insertAndAsyncInsertSendZeroValuedKey() {
        final ZeroKeyEntity entity = new ZeroKeyEntity();
        entity.setName("zero");

        final RecordingExecutor recording = new RecordingExecutor();
        recording.insert(entity);
        recording.recordingAsync().insert(entity);

        assertEquals(List.of("INSERT INTO zero_keys (bucket, name) VALUES (:bucket, :name) [0, zero]",
                "INSERT INTO zero_keys (bucket, name) VALUES (:bucket, :name) [0, zero]"), recording.recorded);
    }

    @Test
    public void insertEntityRejectsNonBeanAndValuelessEntity() {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("bucket", 1);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.insert(new TestEntity())),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareInsert(new TestEntity())),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareInsert(map)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareInsert("bucket")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareInsert(new NullableKeyEntity())).getMessage()
                        .startsWith("No insertable property with a non-null value for: ")));
    }

    @Test
    public void insertEntityMapSubclassWritesItsEntries() {
        final MapRowEntity entity = new MapRowEntity();
        entity.put("bucket", 0);
        entity.put("name", "x");

        final TestCassandraExecutor snake = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final TestCassandraExecutor screaming = new TestCassandraExecutor(NamingPolicy.SCREAMING_SNAKE_CASE);
        final TestCassandraExecutor camel = new TestCassandraExecutor(NamingPolicy.CAMEL_CASE);
        final RecordingExecutor recording = new RecordingExecutor();
        recording.insert(entity);
        recording.recordingAsync().insert(entity);

        assertAll(() -> assertInsert("INSERT INTO insert_map_rows (bucket, name) VALUES (:bucket, :name)", List.of(0, "x"), snake.exposedPrepareInsert(entity)),
                () -> assertInsert("INSERT INTO insert_map_rows (BUCKET, NAME) VALUES (:bucket, :name)", List.of(0, "x"),
                        screaming.exposedPrepareInsert(entity)),
                () -> assertInsert("INSERT INTO insert_map_rows (bucket, name) VALUES (:bucket, :name)", List.of(0, "x"), camel.exposedPrepareInsert(entity)),
                () -> assertEquals(List.of("INSERT INTO insert_map_rows (bucket, name) VALUES (:bucket, :name) [0, x]",
                        "INSERT INTO insert_map_rows (bucket, name) VALUES (:bucket, :name) [0, x]"), recording.recorded),
                () -> assertEquals("entity map must not be empty",
                        assertThrows(IllegalArgumentException.class, () -> snake.exposedPrepareInsert(new MapRowEntity())).getMessage()));
    }

    @Test
    public void failedInsertReleasesInternalBuilder() {
        for (final NamingPolicy policy : NAMING_POLICIES) {
            final TestCassandraExecutor current = new TestCassandraExecutor(policy);
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class, () -> current.exposedPrepareInsert(new TestEntity()));
        }
    }

    // ---- prepareUpdate ----

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesEntityUpdateForNamingPolicy(final NamingCase names) {
        final TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        final SP statement = current.exposedPrepareUpdate(namingEntity(), List.of("displayName"));

        assertEquals("UPDATE people SET " + names.valueColumn() + " = :displayName WHERE " + names.keyColumn() + " = :accountId", statement.query());
        assertEquals(List.of("Ada", 1L), statement.parameters());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesMapUpdateForNamingPolicy(final NamingCase names) {
        final TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        final SP statement = current.exposedPrepareUpdate(NamingEntity.class, Map.of("displayName", "Ada"), Filters.eq("accountId", 1L));

        assertEquals("UPDATE people SET " + names.valueColumn() + " = :displayName WHERE " + names.keyColumn() + " = :accountId", statement.query());
        assertEquals(List.of("Ada", 1L), statement.parameters());
    }

    @Test
    public void updateMapEntitySetsItsEntries() {
        final KeyedMapEntity entity = new KeyedMapEntity();
        entity.setId(7L);
        entity.put("name", "x");
        entity.put("displayName", "Ada");

        final RecordingExecutor recording = new RecordingExecutor() {
            @Override
            protected TestStatement prepareBatchUpdateStatement(final Collection<?> entities, final Collection<String> propNamesToUpdate,
                    final TestBatchType type) {
                for (final Object e : entities) {
                    final SP cp = prepareUpdate(e, propNamesToUpdate);
                    recorded.add("batch " + cp.query() + " " + cp.parameters());
                }

                return new TestStatement();
            }
        };

        recording.update(entity);
        recording.update(entity, List.of("displayName"));
        recording.recordingAsync().update(entity, List.of("name"));
        recording.batchUpdate(List.of(entity), TestBatchType.LOGGED);
        recording.batchUpdate(List.of(entity), List.of("name"), TestBatchType.LOGGED);

        final KeyedMapEntity keyOnly = new KeyedMapEntity();
        keyOnly.setId(1L);

        assertAll(
                () -> assertEquals(List.of("UPDATE update_map_rows SET name = :name, display_name = :displayName WHERE id = :id [x, Ada, 7]",
                        "UPDATE update_map_rows SET display_name = :displayName WHERE id = :id [Ada, 7]",
                        "UPDATE update_map_rows SET name = :name WHERE id = :id [x, 7]",
                        "batch UPDATE update_map_rows SET name = :name, display_name = :displayName WHERE id = :id [x, Ada, 7]",
                        "batch UPDATE update_map_rows SET name = :name WHERE id = :id [x, 7]"), recording.recorded),
                () -> assertEquals("UPDATE update_map_rows SET NAME = :name, DISPLAY_NAME = :displayName WHERE ID = :id",
                        new TestCassandraExecutor(NamingPolicy.SCREAMING_SNAKE_CASE).exposedPrepareUpdate(entity, List.of("name", "displayName")).query()),
                () -> assertEquals("No entry for property: missing in Map entity of class: " + KeyedMapEntity.class.getCanonicalName(),
                        assertThrows(IllegalArgumentException.class, () -> recording.update(entity, List.of("missing"))).getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> recording.update(entity, List.of("id"))),
                () -> assertEquals("No non-key entry to update in Map entity of class: " + KeyedMapEntity.class.getCanonicalName(),
                        assertThrows(IllegalArgumentException.class, () -> recording.update(keyOnly)).getMessage()));
    }

    @Test
    public void mapEntityUpdateHandlesNullHostileMapAndExcludesPrimaryKeyColumnSpellings() {
        final NullHostileUserMap entity = new NullHostileUserMap();
        entity.setUserId("u1");
        entity.put("user_id", "u1");
        entity.put("\"user_id\"", "u1");
        entity.put(" user_id ", "u1");
        entity.put("name", "Ada");

        final List<String> propsWithNull = new ArrayList<>();
        propsWithNull.add(null);
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareUpdate(entity, propsWithNull));

        final Collection<String> defaultProps = CassandraExecutorBase.defaultUpdatePropNamesOf(entity, NamingPolicy.SNAKE_CASE);
        assertEquals(List.of("name"), new ArrayList<>(defaultProps));
        assertNotNull(executor.exposedPrepareUpdate(entity, defaultProps));

        final KeylessMapEntity keylessMap = new KeylessMapEntity();
        keylessMap.put("name", "Grace");
        assertEquals(List.of("name"), new ArrayList<>(CassandraExecutorBase.defaultUpdatePropNamesOf(keylessMap, NamingPolicy.SNAKE_CASE)));
    }

    @Entity(name = "keyless_map_rows")
    public static class KeylessMapEntity extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    public void updateQueryOverloadResolution() {
        final RecordingExecutor recording = new RecordingExecutor();
        final String query = "UPDATE people SET display_name = ? WHERE account_id = ?";

        assertAll(() -> assertTrue(
                assertThrows(IllegalArgumentException.class, () -> recording.update("UPDATE people SET display_name = 'x' WHERE account_id = 1")).getMessage()
                        .startsWith("Not a bean class: java.lang.String")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> recording.update(query, Arrays.asList("x", "1"))).getMessage()
                        .startsWith("Not a bean class: java.lang.String")),
                () -> assertEquals(List.of(), recording.recorded));

        recording.update(query, new Object[] { "x", 1L });
        recording.update(query, "x", 1L);

        assertEquals(List.of(query + " [x, 1]", query + " [x, 1]"), recording.recorded);
    }

    @Test
    public void updateBindsNullPropertyValuesWhileInsertLeavesThemOut() {
        final NamingEntity entity = new NamingEntity();
        entity.setAccountId(1L);

        final RecordingExecutor recording = new RecordingExecutor();
        recording.update(entity);
        recording.update(entity, List.of("displayName"));
        recording.insert(entity);

        assertEquals(Arrays.asList("UPDATE people SET display_name = :displayName WHERE account_id = :accountId [null, 1]",
                "UPDATE people SET display_name = :displayName WHERE account_id = :accountId [null, 1]",
                "INSERT INTO people (account_id) VALUES (:accountId) [1]"), recording.recorded);
    }

    @Test
    public void prepareUpdateRejectsNullConditionMissingKeyAndPrimaryKeyProperty() {
        final Map<String, Object> props = new HashMap<>();
        props.put("name", "x");
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareUpdate(TestEntity.class, props, null));
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareUpdate(TestEntity.class, Map.of("id", 2L), Filters.eq("id", 1L)));

        final TestEntity missingKey = new TestEntity();
        missingKey.setName("u1");
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareUpdate(missingKey, Arrays.asList("name")));

        final TestEntity keyed = new TestEntity();
        keyed.setId(1L);
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareUpdate(keyed, Arrays.asList("id")));
    }

    @Test
    public void keyPropertyInAnySpellingIsRejectedBeforeCqlRuns() {
        final KeyedAccount entity = new KeyedAccount();
        entity.setAccountId(7L);
        entity.setDisplayName("Ada");

        final RecordingExecutor recording = new RecordingExecutor();
        final Map<String, Object> keyedProps = new LinkedHashMap<>();
        keyedProps.put("accountId", 7L);
        keyedProps.put("ACCOUNT_ID", 8L);
        keyedProps.put("displayName", "Ada");

        assertAll(() -> assertKeyRejected("propNamesToUpdate", "account_id", () -> recording.update(entity, List.of("displayName", "account_id"))),
                () -> assertKeyRejected("propNamesToUpdate", "ACCOUNTID", () -> recording.update(entity, List.of("ACCOUNTID"))),
                () -> assertKeyRejected("propNamesToUpdate", "account_id", () -> recording.recordingAsync().update(entity, List.of("account_id"))),
                () -> assertKeyRejected("props", "ACCOUNT_ID",
                        () -> recording.update(KeyedAccount.class, Map.of("ACCOUNT_ID", 1L), Filters.eq("accountId", 7L))),
                () -> assertKeyRejected("propNamesToDelete", "Account_Id", () -> recording.delete(entity, List.of("Account_Id"))),
                () -> assertKeyRejected("propNamesToDelete", "account_id",
                        () -> recording.delete(KeyedAccount.class, List.of("account_id"), Filters.eq("accountId", 7L))),
                () -> assertKeyRejected("props", "ACCOUNT_ID", () -> executor.prepareBatchMapUpdateForTest(KeyedAccount.class, keyedProps)),
                () -> assertEquals(List.of(), recording.recorded));
    }

    @Test
    public void nonKeyPropertiesInAnySpellingAreAccepted() {
        final KeyedAccount entity = new KeyedAccount();
        entity.setAccountId(7L);
        entity.setDisplayName("Ada");
        entity.setAccountIdNote("n");

        final KeyedMapEntity mapEntity = new KeyedMapEntity();
        mapEntity.setId(3L);
        mapEntity.put("name", "x");

        final RecordingExecutor recording = new RecordingExecutor();
        recording.update(entity, List.of("display_name"));
        recording.update(entity, List.of("accountIdNote"));
        recording.update(KeyedAccount.class, Map.of("DISPLAY_NAME", "B"), Filters.eq("accountId", 7L));
        recording.delete(KeyedAccount.class, List.of("home.accountId"), Filters.eq("accountId", 7L));
        recording.update(mapEntity, List.of("name"));
        recording.update(mapEntity);

        assertEquals(
                List.of("UPDATE keyed_accounts SET display_name = :displayName WHERE account_id = :accountId [Ada, 7]",
                        "UPDATE keyed_accounts SET account_id_note = :accountIdNote WHERE account_id = :accountId [n, 7]",
                        "UPDATE keyed_accounts SET display_name = :DISPLAY_NAME WHERE account_id = :accountId [B, 7]",
                        "DELETE home.account_id FROM keyed_accounts WHERE account_id = :accountId [7]",
                        "UPDATE update_map_rows SET name = :name WHERE id = :id [x, 3]", "UPDATE update_map_rows SET name = :name WHERE id = :id [x, 3]"),
                recording.recorded);

        assertEquals("UPDATE keyed_accounts SET DISPLAY_NAME = :displayName WHERE ACCOUNT_ID = :accountId",
                new TestCassandraExecutor(NamingPolicy.SCREAMING_SNAKE_CASE).exposedPrepareUpdate(entity, List.of("displayName")).query());
    }

    @Test
    public void failedUpdateConditionReleasesInternalBuilder() {
        for (final NamingPolicy policy : NAMING_POLICIES) {
            final TestCassandraExecutor current = new TestCassandraExecutor(policy);
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                    () -> current.exposedPrepareUpdate(TestEntity.class, Map.of("name", "value"), Filters.or(Filters.eq("id", 1), Filters.eq("id", 2))));
        }
    }

    @Test
    public void failedUpdateGetterReleasesInternalBuilder() {
        final ThrowingUpdateEntity entity = new ThrowingUpdateEntity();
        entity.setId(1L);
        for (final NamingPolicy policy : NAMING_POLICIES) {
            final TestCassandraExecutor current = new TestCassandraExecutor(policy);
            assertRejectedWithoutBuilderLeak(RuntimeException.class, () -> current.exposedPrepareUpdate(entity, List.of("name")));
        }
    }

    // ---- prepareBatchMapUpdate & canonicalSetOrder ----

    @Test
    public void prepareBatchMapUpdateValidatesPrimaryKeys() {
        final Map<String, Object> valid = new HashMap<>();
        valid.put("id", 7L);
        valid.put("name", "updated");
        final SP statement = executor.prepareBatchMapUpdateForTest(TestEntity.class, valid);
        assertTrue(statement.query().contains("WHERE id = :id"), statement.query());

        assertThrows(IllegalArgumentException.class, () -> executor.prepareBatchMapUpdateForTest(TestEntity.class, Map.of("name", "updated")));
        assertThrows(IllegalArgumentException.class, () -> executor.prepareBatchMapUpdateForTest(TestEntity.class, Map.of("id", 7L)));

        final IllegalArgumentException keyless = assertThrows(IllegalArgumentException.class,
                () -> executor.prepareBatchMapUpdateForTest(SliceNKeylessEntity.class, Map.of("name", "ada")));
        assertEquals("No key names defined for entity class: " + ClassUtil.getCanonicalClassName(SliceNKeylessEntity.class)
                + " (annotate the key properties with @Id or register them via registerKeys)", keyless.getMessage());

        final Map<String, Object> duplicateRow = new IdentityHashMap<>();
        duplicateRow.put("id", 41);
        duplicateRow.put(new String("id"), 42);
        duplicateRow.put("name", "ada");
        final IllegalArgumentException duplicateEx = assertThrows(IllegalArgumentException.class,
                () -> executor.prepareBatchMapUpdateForTest(BlankIdEntity.class, duplicateRow));
        assertEquals("Duplicate property name in batch update row", duplicateEx.getMessage());
        assertEquals(3, duplicateRow.size());

        final Map<String, Object> blankRow = new LinkedHashMap<>();
        blankRow.put("id", "");
        blankRow.put("name", "ada");
        final IllegalArgumentException blankEx = assertThrows(IllegalArgumentException.class,
                () -> executor.prepareBatchMapUpdateForTest(BlankIdEntity.class, blankRow));
        assertEquals("No property value specified for key name: id", blankEx.getMessage());
    }

    @Test
    public void batchMapRowsWithSameKeysShareOneCqlText() {
        final SP first = executor.prepareBatchMapUpdateForTest(CanonicalOrderEntity.class, row("mid", "m1", "id", 1L, "alpha", "a1", "zeta", "z1"));
        final SP second = executor.prepareBatchMapUpdateForTest(CanonicalOrderEntity.class, row("alpha", "a2", "zeta", "z2", "id", 2L, "mid", "m2"));
        final SP third = executor.prepareBatchMapUpdateForTest(CanonicalOrderEntity.class, row("id", 3L, "zeta", "z3", "mid", "m3", "alpha", "a3"));

        assertEquals("UPDATE canonical_order_entity SET zeta = :zeta, alpha = :alpha, mid = :mid WHERE id = :id", first.query());
        assertEquals(first.query(), second.query());
        assertEquals(first.query(), third.query());
        assertEquals(List.of("z1", "a1", "m1", 1L), first.parameters());
        assertEquals(List.of("z2", "a2", "m2", 2L), second.parameters());
        assertEquals(List.of("z3", "a3", "m3", 3L), third.parameters());

        assertEquals("UPDATE canonical_order_entity SET zeta = :zeta, mid = :mid WHERE id = :id",
                executor.prepareBatchMapUpdateForTest(CanonicalOrderEntity.class, row("mid", "m", "zeta", "z", "id", 4L)).query());
        assertEquals("UPDATE canonical_order_entity SET alpha = :alpha WHERE id = :id",
                executor.prepareBatchMapUpdateForTest(CanonicalOrderEntity.class, row("alpha", "a", "id", 5L)).query());

        final Map<String, Object> props = row("mid", "m", "id", 6L, "alpha", "a");
        executor.prepareBatchMapUpdateForTest(CanonicalOrderEntity.class, props);
        assertEquals(List.of("mid", "id", "alpha"), new ArrayList<>(props.keySet()));
    }

    @Test
    public void canonicalSetOrderMatchesReferenceOrderAcrossAllShapes() throws Throwable {
        final BeanInfo beanInfo = ParserUtil.getBeanInfo(WideEntity.class);
        final List<String> propNames = new ArrayList<>();

        for (final PropInfo propInfo : beanInfo.propInfoList) {
            if (!"id".equals(propInfo.name)) {
                propNames.add(propInfo.name);
            }
        }

        assertEquals(8, propNames.size());

        assertEquals(propNames, new ArrayList<>(canonicalSetOrder(WideEntity.class, rowOf(propNames)).keySet()));
        final List<String> reversed = new ArrayList<>(propNames);
        Collections.reverse(reversed);
        assertNotEquals(propNames, reversed);
        assertEquals(propNames, new ArrayList<>(canonicalSetOrder(WideEntity.class, rowOf(reversed)).keySet()));
        assertOrderUnchanged(WideEntity.class, propNames);
        assertOrderUnchanged(WideEntity.class, reversed);

        final List<String> aliases = List.of("zzz", "MID", "first_nm", "url", "ALPHA", "is_active", "Zeta", "count", "first_name", "beta");
        assertTrue(beanInfo.getPropInfo("MID") != null && beanInfo.getPropInfo("ALPHA") != null, "case variants resolve to properties");
        assertOrderUnchanged(WideEntity.class, aliases);

        final List<String> unknown = new ArrayList<>(List.of("zzz", "beta", "unknown_b", "Unknown", "unknown_a", "zeta", "_x"));
        assertOrderUnchanged(WideEntity.class, unknown);
        assertEquals(List.of("zeta", "beta", "Unknown", "_x", "unknown_a", "unknown_b", "zzz"),
                new ArrayList<>(canonicalSetOrder(WideEntity.class, rowOf(unknown)).keySet()));
        unknown.add(2, null);
        assertOrderUnchanged(WideEntity.class, unknown);
        assertOrderUnchanged(WideEntity.class, new ArrayList<>(Arrays.asList(null, "mid")));
        assertOrderUnchanged(WideEntity.class, new ArrayList<>(Arrays.asList("unknown", null)));

        final List<String> duplicates = List.of("mid", "alpha", "MID", "ALPHA", "Alpha", "first_nm", "firstName", "FIRSTNAME", "Mid", "zeta");
        assertOrderUnchanged(WideEntity.class, duplicates);
        final List<String> duplicateOrder = new ArrayList<>(canonicalSetOrder(WideEntity.class, rowOf(duplicates)).keySet());
        assertEquals(List.of("zeta", "ALPHA", "Alpha", "alpha"), duplicateOrder.subList(0, 4));

        assertEquals(List.of("zzz"), new ArrayList<>(canonicalSetOrder(WideEntity.class, rowOf(List.of("zzz"))).keySet()));
        assertTrue(canonicalSetOrder(WideEntity.class, new LinkedHashMap<>()).isEmpty());

        final List<String> mixed = new ArrayList<>(
                List.of("beta", "ALPHA", "alpha", "zzz", "first_nm", "URL", "active", "count", "mid", "aaa", "Zeta", "zeta", "firstName"));
        final Random random = new Random(20261121L);

        for (int i = 0; i < 200; i++) {
            Collections.shuffle(mixed, random);
            assertOrderUnchanged(WideEntity.class, mixed);
        }

        assertEquals(List.of("alpha", "mid", "zeta"),
                new ArrayList<>(canonicalSetOrder(OtherOrderEntity.class, rowOf(List.of("zeta", "mid", "alpha"))).keySet()));
        assertEquals(List.of("zeta", "alpha", "mid"), new ArrayList<>(canonicalSetOrder(WideEntity.class, rowOf(List.of("mid", "alpha", "zeta"))).keySet()));
        assertOrderUnchanged(OtherOrderEntity.class, List.of("zeta", "MID", "mid", "x", "alpha"));
    }

    @Test
    public void batchMapUpdateRowsRenderSameCqlInEveryOrder() {
        final List<String> names = List.of("zeta", "alpha", "firstName", "mid", "count", "URL", "active", "beta");
        final List<String> reversed = new ArrayList<>(names);
        Collections.reverse(reversed);

        final Map<String, Object> inOrder = rowOf(names);
        inOrder.put("id", 1L);
        final Map<String, Object> inReverse = new LinkedHashMap<>();
        inReverse.put("id", 2L);
        inReverse.putAll(rowOf(reversed));

        final SP first = executor.prepareBatchMapUpdateForTest(WideEntity.class, inOrder);
        final SP second = executor.prepareBatchMapUpdateForTest(WideEntity.class, inReverse);

        assertEquals(first.query(), second.query());
        assertEquals(List.of("v:zeta", "v:alpha", "v:firstName", "v:mid", "v:count", "v:URL", "v:active", "v:beta", 1L), first.parameters());
        assertEquals(List.of("v:zeta", "v:alpha", "v:firstName", "v:mid", "v:count", "v:URL", "v:active", "v:beta", 2L), second.parameters());
        assertTrue(
                first.query().indexOf("zeta") < first.query().indexOf("alpha") && first.query().indexOf("alpha") < first.query().indexOf("first_nm")
                        && first.query().indexOf("first_nm") < first.query().indexOf("mid") && first.query().indexOf("active") < first.query().indexOf("beta"),
                first.query());
    }

    // ---- prepareDelete ----

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesRowDeleteForNamingPolicy(final NamingCase names) {
        final TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        final SP statement = current.exposedPrepareDelete(NamingEntity.class, null, Filters.eq("accountId", 1L));

        assertEquals("DELETE FROM people WHERE " + names.keyColumn() + " = :accountId", statement.query());
        assertEquals(List.of(1L), statement.parameters());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesColumnDeleteForNamingPolicy(final NamingCase names) {
        final TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        final SP statement = current.exposedPrepareDelete(NamingEntity.class, List.of("displayName"), Filters.eq("accountId", 1L));

        assertEquals("DELETE " + names.valueColumn() + " FROM people WHERE " + names.keyColumn() + " = :accountId", statement.query());
        assertEquals(List.of(1L), statement.parameters());
    }

    @Test
    public void prepareDeleteRejectsEmptyColumnListPrimaryKeyAndNullCondition() {
        for (final List<String> empty : List.of(new ArrayList<String>(), List.<String> of())) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> executor.exposedPrepareDelete(TestEntity.class, empty, Filters.eq("id", 1L)));
            assertTrue(e.getMessage().contains("propNamesToDelete"), e.getMessage());
        }

        final SP row = executor.exposedPrepareDelete(TestEntity.class, null, Filters.eq("id", 1L));
        assertEquals("DELETE FROM test_entity WHERE id = :id", row.query());

        final SP column = executor.exposedPrepareDelete(TestEntity.class, List.of("name"), Filters.eq("id", 1L));
        assertEquals("DELETE name FROM test_entity WHERE id = :id", column.query());

        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareDelete(TestEntity.class, List.of("id"), Filters.eq("id", 1L)));
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareDelete(TestEntity.class, null, null));
    }

    @Test
    public void deleteFacadesRejectEmptyColumnList() {
        final RecordingExecutor recording = new RecordingExecutor();

        assertThrows(IllegalArgumentException.class, () -> recording.delete(TestEntity.class, new ArrayList<>(), Filters.eq("id", 1L)));
        assertThrows(IllegalArgumentException.class, () -> recording.recordingAsync().delete(TestEntity.class, new ArrayList<>(), Filters.eq("id", 1L)));
        assertTrue(recording.recorded.isEmpty(), recording.recorded.toString());
    }

    @Test
    @SuppressWarnings("deprecation")
    void compositeIdsPreserveRegisteredKeyOrder() {
        try {
            CassandraExecutorBase.registerKeys(OrderedCompositeKeyEntity.class, List.of("partitionKey", "clusteringKey"));

            final Condition condition = TestCassandraExecutor.exposedIdsToCondition(OrderedCompositeKeyEntity.class, "partition-1", "cluster-1");
            final SP statement = executor.exposedPrepareDelete(OrderedCompositeKeyEntity.class, null, condition);

            assertEquals("DELETE FROM ordered_composite_keys WHERE partition_key = :partitionKey AND clustering_key = :clusteringKey", statement.query());
            assertEquals(List.of("partition-1", "cluster-1"), statement.parameters());
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(OrderedCompositeKeyEntity.class);
        }
    }

    @Test
    void batchEntityConditionPreservesInputKeyOrderAndRejectsNullEntity() {
        final BatchKeyEntity first = new BatchKeyEntity();
        first.setId(11L);
        final BatchKeyEntity second = new BatchKeyEntity();
        second.setId(12L);

        final Condition condition = TestCassandraExecutor.exposedEntityToConditionCollection(BatchKeyEntity.class, Arrays.asList(first, second));
        final SP statement = executor.exposedPrepareDelete(BatchKeyEntity.class, null, condition);

        assertEquals("DELETE FROM batch_keys WHERE id IN (:id1, :id2)", statement.query());
        assertEquals(List.of(11L, 12L), statement.parameters());

        assertThrows(IllegalArgumentException.class,
                () -> TestCassandraExecutor.exposedEntityToConditionCollection(BatchKeyEntity.class, Arrays.asList(first, null)));
    }

    @Test
    public void failedDeleteConditionReleasesInternalBuilder() {
        for (final NamingPolicy policy : NAMING_POLICIES) {
            final TestCassandraExecutor current = new TestCassandraExecutor(policy);
            for (final Collection<String> properties : Arrays.asList(null, List.of("name"))) {
                assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                        () -> current.exposedPrepareDelete(TestEntity.class, properties, Filters.or(Filters.eq("id", 1), Filters.eq("id", 2))));
            }
        }
    }

    // ---- prepareQuery ----

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesAllPropertyQueryForNamingPolicy(final NamingCase names) {
        final TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        final SP statement = current.exposedPrepareQuery(NamingEntity.class, null, Filters.eq("accountId", 1L), 0);

        assertEquals("SELECT " + names.projection() + " FROM people WHERE " + names.keyColumn() + " = :accountId", statement.query());
        assertEquals(List.of(1L), statement.parameters());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesSelectedPropertyQueryAndLimitForNamingPolicy(final NamingCase names) {
        final TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        final SP statement = current.exposedPrepareQuery(NamingEntity.class, List.of("accountId", "displayName"), Filters.eq("accountId", 1L), 5);

        assertEquals("SELECT " + names.projection() + " FROM people WHERE " + names.keyColumn() + " = :accountId LIMIT 5", statement.query());
        assertEquals(List.of(1L), statement.parameters());
    }

    @Test
    public void prepareQueryNullConditionAndThreeArgsOverload() {
        final SP noCond = executor.exposedPrepareQuery(TestEntity.class, null, null, 0);
        assertNotNull(noCond);
        assertTrue(noCond.query().toUpperCase().contains("SELECT"));

        final SP threeArgs = executor.exposedPrepareQueryThreeArgs(TestEntity.class, null, Filters.eq("id", 1L));
        assertNotNull(threeArgs);
        assertTrue(threeArgs.query().toUpperCase().contains("SELECT"));
    }

    @Test
    public void subEntityPropertiesAreLeftOutUnlessAnnotatedAsColumn() {
        final SubEntityAddress address = new SubEntityAddress();
        address.setStreet("Main");
        final SubEntityPerson person = new SubEntityPerson();
        person.setId(1L);
        person.setName("n");
        person.setHome(address);
        person.setWork(address);
        person.setHistory(List.of(address));

        final RecordingExecutor recording = new RecordingExecutor();
        recording.insert(person);
        recording.update(person);
        recording.list(SubEntityPerson.class, (Condition) null);
        recording.findFirst(SubEntityPerson.class, Filters.eq("name", "n"));

        assertEquals(List.of("INSERT INTO sub_entity_people (id, name, work) VALUES (:id, :name, :work) [1, n, Addr(Main)]",
                "UPDATE sub_entity_people SET name = :name, work = :work WHERE id = :id [n, Addr(Main), 1]",
                "SELECT id AS \"id\", name AS \"name\", work AS \"work\" FROM sub_entity_people []",
                "SELECT id AS \"id\", name AS \"name\", work AS \"work\" FROM sub_entity_people WHERE name = :name LIMIT 1 [n]"), recording.recorded);
    }

    @Test
    public void failedQueryReleasesInternalBuilder() {
        for (final NamingPolicy policy : NAMING_POLICIES) {
            final TestCassandraExecutor current = new TestCassandraExecutor(policy);
            for (final Collection<String> properties : Arrays.asList(null, List.of("name"))) {
                assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                        () -> current.exposedPrepareQuery(TestEntity.class, properties, Filters.or(Filters.eq("id", 1), Filters.eq("id", 2)), 1));
            }
        }
    }

    @Test
    public void failedTableMappingReleasesInternalBuilder() {
        for (final NamingPolicy policy : NAMING_POLICIES) {
            final TestCassandraExecutor current = new TestCassandraExecutor(policy);
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class, () -> current.exposedPrepareInsert(BadTableEntity.class, Map.of("name", "value")));
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class, () -> current.exposedPrepareQuery(BadTableEntity.class, List.of("name"), null, 0));
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                    () -> current.exposedPrepareDelete(BadTableEntity.class, List.of("name"), Filters.eq("id", 1)));
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                    () -> current.exposedPrepareUpdate(BadTableEntity.class, Map.of("name", "value"), Filters.eq("id", 1)));
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                    () -> current.exposedPrepareDelete(BadTableEntity.class, null, Filters.eq("id", 1)));
        }
    }

    // ---- Registered key column naming across every statement ----

    @Test
    @SuppressWarnings("deprecation")
    public void keyOfGetterSpelledDifferentlyFromFieldNamesPropertyColumn() {
        for (final String spelling : List.of("userID", "userId", "userid", "getUserId")) {
            assertKeyColumnInEveryStatement(mismatchedColumnRow(), spelling, "userID", "userID", "k", "uid", "userID", "userId", "user_id");
        }

        final MismatchedGetterRow noColumn = new MismatchedGetterRow();
        noColumn.setUserId("k");
        noColumn.setLabel("L");

        for (final String spelling : List.of("userID", "userId")) {
            assertKeyColumnInEveryStatement(noColumn, spelling, "userID", "userID", "k", null, "userID", "userId", "user_id");
        }

        final UrlFieldRow urlField = new UrlFieldRow();
        urlField.setURL("k");
        urlField.setLabel("L");

        for (final String spelling : List.of("Url", "url", "URL")) {
            assertKeyColumnInEveryStatement(urlField, spelling, "Url", "Url", "k", "link", "Url", "url", "URL");
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void keyOfEveryOtherPropertyShapeNamesPropertyColumn() {
        final PlainRow plain = new PlainRow();
        plain.setUserId("k");
        plain.setLabel("L");

        for (final String spelling : List.of("userId", "userid", "getUserId")) {
            assertKeyColumnInEveryStatement(plain, spelling, "userId", "userId", "k", "uid", "userId", "userid", "user_id");
        }

        final AcronymColumnRow acronym = new AcronymColumnRow();
        acronym.setURL("k");
        acronym.setLabel("L");

        for (final String spelling : List.of("URL", "url")) {
            assertKeyColumnInEveryStatement(acronym, spelling, "URL", "URL", "k", "link", "URL", "url");
        }

        final PrefixedRow prefixed = new PrefixedRow();
        prefixed.isActive = "k";
        prefixed.setActive("other");
        prefixed.setLabel("L");
        assertKeyColumnInEveryStatement(prefixed, "isActive", "isActive", "isActive", "k", "act_flag", "isActive");
        assertKeyColumnInEveryStatement(prefixed, "active", "active", "active", "other", null, "active");

        final SiblingRow sibling = new SiblingRow();
        sibling.userId = "k";
        sibling.setUserId(7);
        sibling.setLabel("L");
        assertKeyColumnInEveryStatement(sibling, "userID", "userID", "userID", 7, "gtr", "userID");
        assertKeyColumnInEveryStatement(sibling, "userId", "userId", "userId", "k", "fld", "userId");

        final AliasedRow aliased = new AliasedRow();
        aliased.code = "k";
        aliased.label = "L";

        for (final String spelling : List.of("code", "theCode")) {
            assertKeyColumnInEveryStatement(aliased, spelling, "code", "code", "k", "cd", "code", "theCode");
        }

        assertKeyColumnInEveryStatement(new RecordRow("k", "L"), "recId", "recId", "recId", "k", "rid", "recId", "rec_id");

        final MapKeyRow mapRow = new MapKeyRow();
        mapRow.put("label", "L");
        mapRow.setURL("k");
        assertKeyColumnInEveryStatement(mapRow, "URL", "url", "URL", "k", null, "URL", "url");

        final MismatchedIdRow annotated = new MismatchedIdRow();
        annotated.setUserId("k");
        annotated.setLabel("L");
        assertKeyColumnInEveryStatement(annotated, null, "userID", "userID", "k", "uid", "userID", "userId", "user_id");
    }

    @Test
    @SuppressWarnings("deprecation")
    public void compositeKeyNamesEachPropertyColumnInRegistrationOrder() {
        try {
            CassandraExecutorBase.registerKeys(CompositeRow.class, List.of("userId", "tenant_id"));
            assertEquals(List.of("userID", "tenantId"), CassandraExecutorBase.getKeyNames(CompositeRow.class));

            final CompositeRow entity = new CompositeRow();
            entity.setUserId("u1");
            entity.setTenantId("t1");
            entity.setLabel("L");

            final Condition byEntity = CassandraExecutorBase.entityToCondition(entity);
            assertEquals(Filters.and(Filters.eq("userID", "u1"), Filters.eq("tenantId", "t1")), byEntity);
            assertEquals(byEntity, CassandraExecutorBase.idsToCondition(CompositeRow.class, "u1", "t1"));
            assertEquals(byEntity, CassandraExecutorBase.idsToCondition(CompositeRow.class, Map.of("tenant_id", "t1", "userId", "u1")));
            assertEquals(byEntity, CassandraExecutorBase.idsToCondition(CompositeRow.class, Map.of("tid", "t1", "uid", "u1")));

            for (final NamingPolicy namingPolicy : NAMING_POLICIES) {
                final TestCassandraExecutor current = new TestCassandraExecutor(namingPolicy);

                final SP select = current.exposedPrepareQuery(CompositeRow.class, null, byEntity, 1);
                assertEquals(List.of("uid", "tid"), whereColumns(select.query()), select.query());
                assertEquals(List.of("u1", "t1"), select.parameters());

                final SP update = current.exposedPrepareUpdate(entity, CassandraExecutorBase.defaultUpdatePropNames(CompositeRow.class));
                assertEquals(List.of("uid", "tid"), whereColumns(update.query()), update.query());
                assertEquals(List.of("L", "u1", "t1"), update.parameters());

                final Map<String, Object> row = new LinkedHashMap<>();
                row.put("tenantId", "t2");
                row.put("label", "L2");
                row.put("userId", "u2");

                final SP batchRow = current.prepareBatchMapUpdate(CompositeRow.class, row);
                assertEquals(List.of("uid", "tid"), whereColumns(batchRow.query()), batchRow.query());
                assertEquals(List.of("L2", "u2", "t2"), batchRow.parameters());
            }
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(CompositeRow.class);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void publicKeyMethodsRunStatementsNamingPropertyColumn() {
        try {
            CassandraExecutorBase.registerKeys(MismatchedColumnRow.class, List.of("userId"));

            final RecordingExecutor recording = new RecordingExecutor();
            final MismatchedColumnRow entity = mismatchedColumnRow();

            recording.exists(MismatchedColumnRow.class, "k");
            recording.update(entity);
            recording.delete(entity);
            recording.delete(MismatchedColumnRow.class, "k");
            recording.delete(MismatchedColumnRow.class, List.of("label"), "k");

            assertEquals(List.of("SELECT uid AS \"userID\" FROM mismatched_column_row WHERE uid = :userID LIMIT 1 [k]",
                    "UPDATE mismatched_column_row SET label = :label WHERE uid = :userID [L, k]", "DELETE FROM mismatched_column_row WHERE uid = :userID [k]",
                    "DELETE FROM mismatched_column_row WHERE uid = :userID [k]", "DELETE label FROM mismatched_column_row WHERE uid = :userID [k]"),
                    recording.recorded);
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(MismatchedColumnRow.class);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void registerKeysStoresPropertyNamesOfAcronymGettersOverSameSpellingFields() {
        try {
            for (final List<String> spelling : List.of(List.of("URL", "ID"), List.of("url", "id"), List.of("Url", "Id"))) {
                CassandraExecutorBase.registerKeys(AcronymKeyRow.class, spelling);

                final List<String> keyNames = CassandraExecutorBase.getKeyNames(AcronymKeyRow.class);
                assertEquals(List.of("URL", "ID"), keyNames, spelling::toString);
                assertEquals(Set.of("URL", "ID"), CassandraExecutorBase.getKeyNameSet(AcronymKeyRow.class), spelling::toString);
                assertSame(keyNames, CassandraExecutorBase.canonicalKeyPropNames(AcronymKeyRow.class), spelling::toString);
                assertSame(CassandraExecutorBase.getKeyNameSet(AcronymKeyRow.class), CassandraExecutorBase.canonicalKeyPropNameSet(AcronymKeyRow.class));
            }

            final AcronymKeyRow row = new AcronymKeyRow();
            row.setURL("u1");
            row.setID("i1");
            row.setLabel("l1");

            assertEquals(Filters.and(Filters.eq("URL", "u1"), Filters.eq("ID", "i1")), CassandraExecutorBase.entityToCondition(row));
            assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNames(AcronymKeyRow.class)));

            final SP update = executor.prepareUpdate(row, CassandraExecutorBase.defaultUpdatePropNames(AcronymKeyRow.class));
            assertEquals("UPDATE acronym_key_row SET label = :label WHERE url = :URL AND id = :ID", update.query());
            assertEquals(List.of("l1", "u1", "i1"), update.parameters());

            for (final List<String> rowKeys : List.of(List.of("URL", "ID"), List.of("url", "id"))) {
                final Map<String, Object> props = new LinkedHashMap<>();
                props.put(rowKeys.get(0), "u2");
                props.put(rowKeys.get(1), "i2");
                props.put("label", "l2");

                final SP batchRow = executor.prepareBatchMapUpdate(AcronymKeyRow.class, props);
                assertEquals("UPDATE acronym_key_row SET label = :label WHERE url = :URL AND id = :ID", batchRow.query(), rowKeys::toString);
                assertEquals(List.of("l2", "u2", "i2"), batchRow.parameters(), rowKeys::toString);
            }

            assertThrows(IllegalArgumentException.class, () -> executor.prepareUpdate(AcronymKeyRow.class, Map.of("URL", "x"), Filters.eq("label", "q")));
            assertThrows(IllegalArgumentException.class, () -> executor.prepareUpdate(AcronymKeyRow.class, Map.of("id", "x"), Filters.eq("label", "q")));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(AcronymKeyRow.class);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void keyNameOfAnotherSpellingThanPropertyIsThatKeyInEveryStatement() throws Exception {
        try {
            assertEquals("userId", Beans.getPropNameByMethod(MismatchedGetterRow.class.getMethod("getUserId")));
            assertEquals("userID", ParserUtil.getBeanInfo(MismatchedGetterRow.class).getPropInfo("userId").name);

            for (final String keyName : List.of("userId", "UserId", "user_id")) {
                seedKeys(MismatchedGetterRow.class, keyName);

                final List<String> keyNames = CassandraExecutorBase.getKeyNames(MismatchedGetterRow.class);
                final List<String> canonical = CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterRow.class);
                assertEquals(List.of(keyName), keyNames);
                assertEquals(List.of(keyName, "userID"), canonical);
                assertNotSame(keyNames, canonical);
                assertSame(canonical, CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterRow.class));
                assertEquals(Set.of(keyName, "userID"), CassandraExecutorBase.canonicalKeyPropNameSet(MismatchedGetterRow.class));
                assertKeyIsOneKeyInEveryStatement(keyName);
            }

            CassandraExecutorBase.registerKeys(MismatchedGetterRow.class, List.of("userId"));
            assertEquals(List.of("userID"), CassandraExecutorBase.getKeyNames(MismatchedGetterRow.class));
            assertSame(CassandraExecutorBase.getKeyNames(MismatchedGetterRow.class), CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterRow.class));
            assertKeyIsOneKeyInEveryStatement("userID");
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(MismatchedGetterRow.class);
        }
    }

    // ---- Column quoting, case-folding, physical column checks & CQL builder assignments ----

    @Test
    void aQuotedColumnMatchingAnotherJavaNameKeepsItsPhysicalAndMarkerMeanings() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final QuotedSibling row = new QuotedSibling("key", "display");
        assertEquals("SELECT \"firstName\" AS \"code\", first_name FROM items WHERE \"firstName\" = :code",
                current.exposedPrepareQuery(QuotedSibling.class, null, Filters.eq("code", "key"), 0).query());
        assertEquals("SELECT first_name FROM items", CqlBuilder.Dsl.PSC.select("firstName").from(QuotedSibling.class).build().query());
        assertEquals("SELECT first_name AS \"chosen\" FROM items",
                CqlBuilder.Dsl.PSC.select(Map.of("firstName", "chosen")).from(QuotedSibling.class).build().query());
        final SP insert = current.exposedPrepareInsert(row);
        assertEquals("INSERT INTO items (\"firstName\", first_name) VALUES (:code, :firstName)", insert.query());
        assertEquals(List.of("key", "display"), insert.parameters());
        assertEquals("SELECT \"firstName\" AS \"code\", FIRST_NAME FROM items", CqlBuilder.Dsl.PAC.selectFrom(QuotedSibling.class).build().query());
        assertEquals("SELECT \"firstName\" AS \"code\", firstName FROM items", CqlBuilder.Dsl.PLC.selectFrom(QuotedSibling.class).build().query());
    }

    @Test
    void aRenamedFieldCannotHideTheKeyAtItsImplicitStorageName() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final Implicit expected = new Implicit("key", "value");
        final List<String> names = List.of("user_id", "other");
        final List<String> data = List.of("key", "value");
        final Implicit decoded = CassandraExecutorBase.readEntity(data, Implicit.class, 2, names::get, (property, row, index) -> row.get(index));
        assertEquals(expected, decoded);
        assertEquals(data, List.of(CassandraExecutorBase.namedParameterValues(expected, 2, false, names::get)));
        assertEquals(List.of("value", "key"), List.of(CassandraExecutorBase.namedParameterValues(expected, 2, true, List.of("user_id", "userId")::get)));
        assertEquals("SELECT user_id AS \"userId\", other FROM items WHERE user_id = :userId",
                current.exposedPrepareQuery(Implicit.class, null, Filters.eq("userId", "key"), 0).query());
    }

    @Test
    void unquotedCamelCaseColumnsFoldToLowercaseWithoutChangingNamedMarkerBindings() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.CAMEL_CASE);
        final ImplicitCamel expected = new ImplicitCamel("key", "value");
        final List<String> columns = List.of("userid", "other");
        final List<String> data = List.of("key", "value");
        assertEquals(expected, CassandraExecutorBase.readEntity(data, ImplicitCamel.class, 2, columns::get, (property, row, index) -> row.get(index)));
        assertEquals(data, List.of(CassandraExecutorBase.namedParameterValues(expected, 2, false, columns::get)));
        assertEquals(List.of("value", "key"), List.of(CassandraExecutorBase.namedParameterValues(expected, 2, true, List.of("userid", "userId")::get)));
        assertEquals("SELECT userId AS \"userId\", other FROM items WHERE userId = :userId",
                current.exposedPrepareQuery(ImplicitCamel.class, null, Filters.eq("userId", "key"), 0).query());
        final SP insert = current.exposedPrepareInsert(expected);
        assertEquals("INSERT INTO items (userId, other) VALUES (:userId, :userid)", insert.query());
        assertEquals(data, insert.parameters());
    }

    @Test
    void quotingCannotTurnAPrimaryKeyIntoAnAssignment() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final var key = Filters.eq("id", "old");
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(Ordinary.class, Map.of("\"id\"", "new"), key));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareDelete(Ordinary.class, List.of("\"id\""), key));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(QuotedKey.class, Map.of("id", "new"), Filters.eq("user", "old")));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareDelete(QuotedKey.class, List.of("ID"), Filters.eq("user", "old")));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(Swapped.class, Map.of("LABEL", 8), Filters.eq("id", 7)));

        assertTrue(current.exposedPrepareUpdate(Ordinary.class, Map.of("\"ID\"", "new"), key).query().startsWith("UPDATE items SET \"ID\" = "));
    }

    @Test
    void differentSpellingsCannotAssignTheSameStorageColumnTwice() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final var key = Filters.eq("id", "old");
        final Map<String, Object> props = Map.of("displayName", "a", "\"display_name\"", "b");
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareInsert(Ordinary.class, props));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(Ordinary.class, props, key));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareDelete(Ordinary.class, List.of("displayName", "display_name"), key));
        assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.PSC.insert(List.of("displayName", "display_name")).into(Ordinary.class).build());
        assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.PSC.update(Folded.class).set(Map.of("id", 8L, "label", "new")).where(key).build());
    }

    @Test
    void repeatedGeneratedAssignmentsSharePhysicalColumnChecks() {
        final CqlBuilder.Dsl psc = CqlBuilder.Dsl.PSC;
        final CqlBuilder update = psc.update(Ordinary.class).set("displayName", "first");
        assertThrows(IllegalArgumentException.class, () -> update.set("display_name"));
        assertThrows(IllegalArgumentException.class, () -> update.set(Map.of("\"display_name\"", "last")));
        assertThrows(IllegalArgumentException.class, () -> update.set(new Ordinary("id", "last")));
        final SP statement = update.set("\"DISPLAY_NAME\"", "different").where(Filters.eq("id", "key")).build();
        assertEquals("UPDATE items SET display_name = ?, \"DISPLAY_NAME\" = ? WHERE id = ?", statement.query());
        assertEquals(List.of("first", "different", "key"), statement.parameters());
    }

    @Test
    void aFailedSetDoesNotReserveAnyOfItsAssignments() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update("items").set("firstName");
        assertThrows(IllegalArgumentException.class, () -> update.set(List.of("lastName", "first_name")));
        assertThrows(IllegalArgumentException.class, () -> update.set(List.of("lastName", "invalid -- comment")));
        update.set("lastName").set("nickName");
        assertThrows(IllegalArgumentException.class, () -> update.set((Object) "nick_name", null));
        assertEquals("UPDATE items SET first_name = ?, last_name = ?, nick_name = ?", update.build().query());
    }

    @Test
    void aGetterCannotModifyItsOwnSetListDuringRendering() {
        final var update = CqlBuilder.Dsl.PSC.update("items").set("firstName", "first");
        final var bean = new ReentrantBean();
        bean.onRead = () -> update.set("added", "nested");
        assertThrows(IllegalStateException.class, () -> update.set(bean));
        final SP result = update.set("added", "recovered").build();
        assertEquals("UPDATE items SET first_name = ?, added = ?", result.query());
        assertEquals(List.of("first", "recovered"), result.parameters());
    }

    @ParameterizedTest
    @ValueSource(strings = { "\u00a0", "\u2007", "\u202f", "\u2003", "\u3000", " \t\u00a0" })
    void columnChecksUseTheSamePaddingRulesAsTheRenderer(final String pad) {
        final var dsl = CqlBuilder.Dsl.PSC;
        final String id = pad + "id" + pad;
        final CqlBuilder update = dsl.update(Account.class).set("label", "first");
        assertThrows(IllegalArgumentException.class, () -> update.set(id, 8));
        assertThrows(IllegalArgumentException.class, () -> update.set(pad + "label" + pad, "second"));
        final SP result = update.where(Filters.eq("id", 7)).build();
        assertEquals("UPDATE items SET full_name = ? WHERE user_id = ?", result.query());
        assertEquals(List.of("first", 7), result.parameters());
        assertThrows(IllegalArgumentException.class, () -> dsl.delete(id).from(Account.class).build());
        assertThrows(IllegalArgumentException.class, () -> dsl.insert(List.of(id, "\"user_id\"")).into(Account.class).build());
        assertEquals("SELECT label FROM items", dsl.select(id).from(Swapped.class).build().query());

        final String quoted = "\"" + pad + "id" + pad + "\"";
        assertEquals("UPDATE items SET " + quoted + " = ?", dsl.update(Ordinary.class).set(quoted).build().query());
    }

    @ParameterizedTest
    @ValueSource(classes = { String.class, Object.class, Map.class })
    void nonBeanTargetsUseOnlyTheNamingPolicy(final Class<?> type) {
        final var dsl = CqlBuilder.Dsl.PSC;
        final CqlBuilder update = dsl.update("t", type).set("columnName", 42);
        assertThrows(IllegalArgumentException.class, () -> update.set("\"column_name\""));
        final SP result = update.set("otherName").where(Filters.eq("userId", 7)).build();
        assertEquals("UPDATE t SET column_name = ?, other_name = ? WHERE user_id = ?", result.query());
        assertEquals(List.of(42, 7), result.parameters());
        assertEquals("UPDATE t SET column_name = ?, other_name = ?", dsl.update("t", type).set(List.of("columnName", "otherName")).build().query());
    }

    @Test
    void nestedCallsDuringSnapshottingAlsoLeaveTheBuilderUntouched() {
        final var update = CqlBuilder.Dsl.PSC.update(Account.class).set("note", 9);
        final Map<String, Object> values = new AbstractMap<>() {
            @Override
            public Set<Entry<String, Object>> entrySet() {
                update.usingTimestamp(123);
                return Set.of(Map.entry("label", "lost"));
            }
        };
        final Set<String> exclusions = new TreeSet<>((left, right) -> {
            if (!left.equals(right)) {
                update.build();
            }
            return left.compareTo(right);
        });
        exclusions.add("note");

        assertThrows(IllegalStateException.class, () -> update.set(values));
        assertThrows(IllegalStateException.class, () -> update.set(Account.class, exclusions));
        assertThrows(IllegalStateException.class, () -> update.set(Map.of("label", "lost"), exclusions));
        final SP result = update.usingTimestamp(456).set("label", "ok").build();
        assertEquals("UPDATE items USING TIMESTAMP 456000 SET note = ?, full_name = ?", result.query());
        assertEquals(List.of(9, "ok"), result.parameters());
    }

    @Test
    void singleAssignmentsStillUseCollectionHooksOnCustomBuilders() {
        class CustomBuilder extends CqlBuilder {
            boolean usedColumns;
            boolean usedMap;

            CustomBuilder() {
                super(null);
                _tableName = "items";
                _op = OperationType.UPDATE;
            }

            @Override
            public CqlBuilder set(final Collection<String> names) {
                usedColumns = true;
                return super.set(names);
            }

            @Override
            public CqlBuilder set(final Map<String, Object> values) {
                usedMap = true;
                return super.set(values);
            }
        }

        final CustomBuilder builder = new CustomBuilder();
        final SP result = builder.set("columnName").set("otherName", 42).build();
        assertTrue(builder.usedColumns);
        assertTrue(builder.usedMap);
        assertEquals("UPDATE items SET column_name = ?, other_name = ?", result.query());
        assertEquals(List.of(42), result.parameters());
    }

    @Test
    void invalidOrExcludedMapEntriesAreCheckedBeforeAnyBinding() {
        final var dsl = CqlBuilder.Dsl.PSC;
        final Map<String, Object> malformed = new AbstractMap<>() {
            @Override
            public Set<Entry<String, Object>> entrySet() {
                return Collections.singleton(null);
            }
        };

        final var update = dsl.update(Account.class);
        assertThrows(IllegalArgumentException.class, () -> update.set(malformed));
        assertThrows(IllegalArgumentException.class, () -> dsl.insert(malformed));
        final Map<String, Object> row = new LinkedHashMap<>();
        row.put("note", null);
        row.put("label", "display");
        row.put(" ", "skip");
        final SP result = update.set(row, Set.of(" ")).build();
        assertEquals("UPDATE items SET note = ?, full_name = ?", result.query());
        assertEquals(Arrays.asList(null, "display"), result.parameters());
        assertEquals(3, row.size());
    }

    @Test
    void takingAColumnSnapshotCannotLoseEqualButDistinctKeys() {
        final var dsl = CqlBuilder.Dsl.PSC;
        final Map<String, Object> values = new IdentityHashMap<>();
        values.put(new String("label"), null);
        values.put(new String("label"), "value");
        values.put("note", 2);
        final var update = dsl.update(Account.class);
        assertThrows(IllegalArgumentException.class, () -> update.set(values, Set.of("note")));
        assertThrows(IllegalArgumentException.class, () -> update.set(values));
        assertThrows(IllegalArgumentException.class, () -> update.set((Object) values));
        assertThrows(IllegalArgumentException.class, () -> dsl.insert(values).into(Account.class).build());
        assertThrows(IllegalArgumentException.class, () -> dsl.insert((Object) values).into(Account.class).build());
        assertThrows(IllegalArgumentException.class, () -> dsl.batchInsert(List.of(values)).into(Account.class).build());
        final Map<String, String> aliases = new IdentityHashMap<>();
        aliases.put(new String("label"), "a");
        aliases.put(new String("label"), "b");
        assertThrows(IllegalArgumentException.class, () -> dsl.select(aliases).from(Account.class).build());
        assertEquals(3, values.size());
        assertEquals(2, aliases.size());
        final SP result = update.set("label", "kept").build();
        assertEquals("UPDATE items SET full_name = ?", result.query());
        assertEquals(List.of("kept"), result.parameters());
    }

    @Test
    void assignmentValidationAndRenderingShareOneTraversalOfTheSource() {
        final Collection<String> columns = new AbstractCollection<>() {
            private boolean consumed;

            @Override
            public int size() {
                return 1;
            }

            @Override
            public Iterator<String> iterator() {
                assertFalse(consumed, "The second view could contain different columns");
                consumed = true;
                return List.of("label").iterator();
            }
        };

        final Map<String, Object> values = new AbstractMap<>() {
            private boolean consumed;

            @Override
            public Set<Entry<String, Object>> entrySet() {
                assertFalse(consumed, "Read the keys and values from the same snapshot");
                consumed = true;
                return Set.of(Map.entry("extraField", 42));
            }
        };

        final SP result = CqlBuilder.Dsl.PSC.update(Account.class).set(columns).set(values).where(Filters.eq("id", 1)).build();
        assertEquals("UPDATE items SET full_name = ?, extra_field = ? WHERE user_id = ?", result.query());
        assertEquals(List.of(42, 1), result.parameters());
    }

    @ParameterizedTest
    @ValueSource(strings = { "ttl", "timestamp", "where", "if", "append", "build" })
    void aGetterCannotRewriteTheStatementOutsideItsAssignment(final String operation) {
        final var update = CqlBuilder.Dsl.NSC.update(Account.class).set("label", "first");
        final ReentrantBean bean = new ReentrantBean();
        bean.onRead = () -> {
            switch (operation) {
                case "ttl" -> update.usingTTL(42);
                case "timestamp" -> update.usingTimestamp(420L);
                case "where" -> update.where(Filters.eq("id", 2));
                case "if" -> update.where(Filters.eq("id", 2)).ifExists();
                case "append" -> update.append("note = ?");
                case "build" -> update.build();
                default -> throw new AssertionError(operation);
            }
            throw new IllegalArgumentException("The nested call should have failed");
        };

        assertThrows(IllegalStateException.class, () -> update.set(bean));
        final SP result = update.usingTTL(8).set("note", "ok").where(Filters.eq("id", 7)).ifExists().build();
        assertEquals("UPDATE items USING TTL 8 SET full_name = :label, note = :note WHERE user_id = :id IF EXISTS", result.query());
        assertEquals(List.of("first", "ok", 7), result.parameters());
    }

    @Test
    void explicitAssignmentsCannotClaimKeysOfABeanIntroducedLater() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update("items").set("\"id\"");
        assertThrows(IllegalArgumentException.class, () -> update.set(Ordinary.class));
        assertEquals("UPDATE items SET \"id\" = ?, label = ?", update.set("label").build().query());
    }

    @Test
    void aDifferentSetClassCannotAssignTheOriginalTableKey() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update(Account.class).usingTTL(60);
        assertThrows(IllegalArgumentException.class, () -> update.set(Attempt.class));
        assertThrows(IllegalArgumentException.class, () -> update.set(new Attempt(7, "failed")));
        final SP result = update.where(Filters.eq("id", 3L)).build();
        assertEquals("UPDATE items USING TTL 60 SET full_name = ? WHERE user_id = ?", result.query());
        assertEquals(List.of(3L), result.parameters());
    }

    @Test
    void aDifferentSetBeanMapsItsValuesWithoutChangingLaterAssignmentsOrPredicates() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update("archive", Account.class).set(new Patch(7, "memo"));
        assertThrows(IllegalArgumentException.class, () -> update.set("user_id", 2));
        assertThrows(IllegalArgumentException.class, () -> update.set("details", "repeated"));
        assertThrows(IllegalArgumentException.class, () -> update.set(Map.of("sectionId", 8)));
        final SP result = update.set(new QuotedPatch(4)).set("label", "name").where(Filters.eq("id", 3L)).build();
        assertEquals("UPDATE archive SET details = ?, \"USER_ID\" = ?, full_name = ? WHERE user_id = ?", result.query());
        assertEquals(List.of("memo", 4, "name", 3L), result.parameters());
    }

    @Test
    void theFirstSuccessfulSetBeanEstablishesTheMappingForAnUntypedUpdate() {
        final CqlBuilder update = CqlBuilder.Dsl.NSC.update("items").set(new Account(3, "name"));
        assertThrows(IllegalArgumentException.class, () -> update.set(Attempt.class));
        update.set(Patch.class);
        assertThrows(IllegalArgumentException.class, () -> update.set("id"));
        assertThrows(IllegalArgumentException.class, () -> update.set("\"section_id\""));
        final SP result = update.where(Filters.eq("id", 3L)).build();
        assertEquals("UPDATE items SET full_name = :label, details = :label_2 WHERE user_id = :id", result.query());
        assertEquals(List.of("name", 3L), result.parameters());
    }

    @Test
    void aFailedSetCannotReserveAnotherKeyOrReplaceTheTableMapping() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update(Account.class).set("details", "memo");
        assertThrows(IllegalArgumentException.class, () -> update.set(new Patch(1, "repeated")));
        final SP result = update.set("sectionId", 2).where(Filters.eq("id", 3L)).build();
        assertEquals("UPDATE items SET details = ?, section_id = ? WHERE user_id = ?", result.query());
        assertEquals(List.of("memo", 2, 3L), result.parameters());
    }

    @Test
    void keywordSpellingsUseTheNameTheParentBuilderActuallyRenders() {
        final CqlBuilder.Dsl plc = CqlBuilder.Dsl.PLC;
        final CqlBuilder update = plc.update("items").set("CURRENT_TIMESTAMP", 1);
        assertThrows(IllegalArgumentException.class, () -> update.set("\"current_timestamp\""));
        assertEquals("UPDATE items SET CURRENT_TIMESTAMP = ?, currentTimestamp = ?", update.set("currentTimestamp", 2).build().query());
        final List<String> repeated = List.of("CURRENT_TIMESTAMP", "\"current_timestamp\"");
        assertThrows(IllegalArgumentException.class, () -> plc.insert(repeated).into("items").build());
        assertThrows(IllegalArgumentException.class, () -> plc.delete(repeated).from("items").build());
    }

    @Test
    void keyChecksSurviveMultipleMappingsAndAParentRenderingFailure() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update(Account.class).set(new Patch(1, "memo"));
        assertThrows(IllegalArgumentException.class, () -> update.set(new BrokenPatch(2, "invalid")));
        final SP result = update.set("regionId", 2).set("label", "Alice").where(Filters.eq("id", 3L)).build();
        assertEquals("UPDATE items SET details = ?, region_id = ?, full_name = ? WHERE user_id = ?", result.query());
        assertEquals(List.of("memo", 2, "Alice", 3L), result.parameters());

        final CqlBuilder multi = CqlBuilder.Dsl.PSC.update(Account.class).set(Patch.class).set(SecondPatch.class);
        for (final String key : List.of("section_id", "region_id", "user_id")) {
            assertThrows(IllegalArgumentException.class, () -> multi.set(key), key);
        }
        assertEquals("UPDATE items SET details = ?, summary = ? WHERE user_id = ?", multi.where(Filters.eq("id", 3L)).build().query());
    }

    @Test
    void afterWhereTheBuilderReportsClauseOrderBeforeCheckingDuplicateOrKeyNames() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update(Account.class).set("label", "name").where(Filters.eq("id", 7));
        assertThrows(IllegalStateException.class, () -> update.set(Map.of("label", "new")));
        assertThrows(IllegalStateException.class, () -> update.set(List.of("user_id")));
        assertThrows(IllegalStateException.class, () -> update.set(Account.class));
        assertThrows(IllegalStateException.class, () -> update.set(new Attempt(9, "late")));
        final SP result = update.build();
        assertEquals("UPDATE items SET full_name = ? WHERE user_id = ?", result.query());
        assertEquals(List.of("name", 7), result.parameters());
    }

    @Test
    void implicitAndExplicitMutationsCannotAddressAKeyThroughAnotherProperty() {
        final CqlBuilder.Dsl psc = CqlBuilder.Dsl.PSC;
        final Folded row = new Folded(9L, "value", "memo");
        assertThrows(IllegalArgumentException.class, () -> psc.update(Folded.class).build());
        assertThrows(IllegalArgumentException.class, () -> psc.update("items").set(Folded.class).build());
        assertThrows(IllegalArgumentException.class, () -> psc.update("items").set(row).build());
        assertThrows(IllegalArgumentException.class, () -> psc.update(Folded.class).set("label", "value").build());
        assertThrows(IllegalArgumentException.class, () -> psc.update(Folded.class).set(Map.of("label", "value", "note", "memo"), Set.of("note")).build());
        assertThrows(IllegalArgumentException.class, () -> psc.delete(Folded.class).from("items").build());
        assertThrows(IllegalArgumentException.class, () -> psc.delete("label").from(Folded.class).build());

        assertEquals("UPDATE items SET note = ?", psc.update(Folded.class).set("note").build().query());
        assertEquals("UPDATE items SET note = ?", psc.update("items").set(row, Set.of("label")).build().query());
        assertEquals("UPDATE items SET upc = ?, note = ?", psc.update(Quoted.class).build().query());
        assertEquals("DELETE upc, note FROM items", psc.delete(Quoted.class).from("items").build().query());
    }

    @Test
    void aColumnMayOnlyBeAssignedOnceEvenWithoutEntityMetadata() {
        final CqlBuilder.Dsl psc = CqlBuilder.Dsl.PSC;
        assertThrows(IllegalArgumentException.class, () -> psc.insert(List.of("displayName", "\"display_name\"")).into("items").build());
        assertThrows(IllegalArgumentException.class, () -> psc.delete(List.of("displayName", "\"display_name\"")).from("items").build());
        assertThrows(IllegalArgumentException.class, () -> psc.update("items").set(Map.of("displayName", "a", "\"display_name\"", "b")).build());
        assertEquals("UPDATE items SET display_name = ?, \"Display_Name\" = ?",
                psc.update("items").set(List.of("displayName", "\"Display_Name\"")).build().query());
    }

    @Test
    void generatedSelectsAvoidAliasesThatShadowAStorageColumn() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final var key = Filters.eq("id", 9L);
        assertEquals("SELECT label, id, note AS \"note\" FROM items WHERE label = :id", current.exposedPrepareQuery(Swapped.class, null, key, 0).query());
        assertEquals("SELECT id FROM items WHERE label = :id", current.exposedPrepareQuery(Swapped.class, List.of("label"), key, 0).query());
        assertEquals("SELECT label AS \"chosen\" FROM items", CqlBuilder.Dsl.PSC.select(Map.of("id", "chosen")).from(Swapped.class).build().query());

        final Swapped row = new Swapped(9L, "value", "memo");
        final SP insert = current.exposedPrepareInsert(row);
        assertEquals("INSERT INTO items (label, id, note) VALUES (:id, :label, :note)", insert.query());
        assertEquals(List.of(9L, "value", "memo"), insert.parameters());
        final SP update = current.exposedPrepareUpdate(row, List.of("label"));
        assertEquals("UPDATE items SET id = :label WHERE label = :id", update.query());
        assertEquals(List.of("value", 9L), update.parameters());
    }

    @Test
    void unquotedNamesAreFoldedWhenCheckingForPrimaryKeyAssignments() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final Folded row = new Folded(9L, "value", "memo");
        final var key = Filters.eq("id", 9L);
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareInsert(row));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(row, List.of("label")));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(Folded.class, Map.of("label", "value"), key));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareDelete(Folded.class, List.of("label"), key));
        assertEquals("UPDATE items SET note = :note WHERE UPC = :id", current.exposedPrepareUpdate(row, List.of("note")).query());

        final Quoted distinct = new Quoted(9L, "value", "memo");
        assertEquals("INSERT INTO items (\"UPC\", upc, note) VALUES (:id, :label, :note)", current.exposedPrepareInsert(distinct).query());
        assertEquals("UPDATE items SET upc = :label WHERE \"UPC\" = :id", current.exposedPrepareUpdate(distinct, List.of("label")).query());
    }

    // ---- parseCql ----

    @Test
    public void parseCqlPassThroughAndWithMapper() {
        final ParsedCql direct = executor.exposedParseCql("SELECT * FROM t WHERE id = ?");
        assertNotNull(direct);
        assertEquals(1, direct.parameterCount());

        final CqlMapper mapper = new CqlMapper();
        mapper.add("findById", "SELECT * FROM t WHERE id = ?", new HashMap<>());
        final TestCassandraExecutor mapExec = new TestCassandraExecutor(mapper, NamingPolicy.SNAKE_CASE);

        final ParsedCql fallback = mapExec.exposedParseCql("SELECT * FROM t WHERE id = ?");
        assertNotNull(fallback);
        assertEquals(1, fallback.parameterCount());

        final ParsedCql fromMapper = mapExec.exposedParseCql("findById");
        assertNotNull(fromMapper);
        assertEquals(1, fromMapper.parameterCount());
    }

    // ---- Helpers & fixtures ----

    private static java.util.stream.Stream<NamingCase> namingPolicies() {
        return java.util.stream.Stream.of(
                new NamingCase(NamingPolicy.SNAKE_CASE, "account_id", "display_name", "account_id AS \"accountId\", display_name AS \"displayName\""),
                new NamingCase(NamingPolicy.SCREAMING_SNAKE_CASE, "ACCOUNT_ID", "DISPLAY_NAME", "ACCOUNT_ID AS \"accountId\", DISPLAY_NAME AS \"displayName\""),
                new NamingCase(NamingPolicy.CAMEL_CASE, "accountId", "displayName", "accountId AS \"accountId\", displayName AS \"displayName\""));
    }

    private static NamingEntity namingEntity() {
        final NamingEntity entity = new NamingEntity();
        entity.setAccountId(1L);
        entity.setDisplayName("Ada");
        return entity;
    }

    private static void assertInsert(final String expectedQuery, final List<Object> expectedParameters, final SP statement) {
        assertEquals(expectedQuery, statement.query());
        assertEquals(expectedParameters, statement.parameters());
    }

    private static void assertKeyRejected(final String argumentName, final String propName, final Executable action) {
        assertEquals("'" + argumentName + "' must not contain primary-key property: " + propName,
                assertThrows(IllegalArgumentException.class, action).getMessage());
    }

    private static Map<String, Object> row(final Object... keyValues) {
        final Map<String, Object> row = new LinkedHashMap<>();

        for (int i = 0; i < keyValues.length; i += 2) {
            row.put((String) keyValues[i], keyValues[i + 1]);
        }

        return row;
    }

    private static Map<String, Object> rowOf(final List<String> names) {
        final Map<String, Object> row = new LinkedHashMap<>();

        for (final String name : names) {
            row.put(name, "v:" + name);
        }

        return row;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> canonicalSetOrder(final Class<?> targetClass, final Map<String, Object> updateProps) throws Throwable {
        final Method method = CassandraExecutorBase.class.getDeclaredMethod("canonicalSetOrder", Class.class, Map.class, BeanInfo.class);
        method.setAccessible(true);

        try {
            final BeanInfo beanInfo = ParserUtil.getBeanInfo(targetClass);
            return (Map<String, Object>) method.invoke(null, targetClass, updateProps, beanInfo);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static List<String> referenceOrder(final Class<?> targetClass, final Map<String, Object> updateProps) {
        final BeanInfo beanInfo = ParserUtil.getBeanInfo(targetClass);
        final List<String> names = new ArrayList<>(updateProps.keySet());
        final Map<String, Integer> ranks = new HashMap<>();

        for (final String name : names) {
            final PropInfo propInfo = name == null ? null : beanInfo.getPropInfo(name);
            final int index = propInfo == null ? -1 : beanInfo.propInfoList.indexOf(propInfo);

            ranks.put(name, index < 0 ? Integer.MAX_VALUE : index);
        }

        names.sort((a, b) -> {
            final int c = Integer.compare(ranks.get(a), ranks.get(b));
            return c != 0 ? c : N.compare(a, b);
        });

        return names;
    }

    private static void assertOrderUnchanged(final Class<?> targetClass, final List<String> names) throws Throwable {
        final Map<String, Object> row = rowOf(names);
        final Map<String, Object> copy = new LinkedHashMap<>(row);
        final Map<String, Object> result = canonicalSetOrder(targetClass, row);

        assertEquals(referenceOrder(targetClass, copy), new ArrayList<>(result.keySet()), String.valueOf(names));
        assertEquals(copy, result, String.valueOf(names));
    }

    private static void seedKeys(final Class<?> entityClass, final String... keyNames) {
        CassandraExecutorBase.entityKeyNamesMap.put(entityClass, Tuple.of(ImmutableList.copyOf(List.of(keyNames)), ImmutableSet.copyOf(List.of(keyNames))));
    }

    private static String insertColumn(final TestCassandraExecutor current, final Object entity, final String markerName) {
        final String cql = current.exposedPrepareInsert(entity).query();
        final Matcher matcher = INSERT_PATTERN.matcher(cql);
        assertTrue(matcher.matches(), cql);

        final List<String> columns = Arrays.asList(matcher.group(1).split(", "));
        final List<String> markers = Arrays.asList(matcher.group(2).split(", "));
        final int index = markers.indexOf(":" + markerName);
        assertTrue(index >= 0 && columns.size() == markers.size(), cql);

        return columns.get(index);
    }

    private static String selectColumn(final TestCassandraExecutor current, final Class<?> entityClass, final String propName) {
        final String cql = current.exposedPrepareQuery(entityClass, null, null, 0).query();
        final Matcher matcher = Pattern.compile("(?:SELECT |, )(\\S+) AS \"" + Pattern.quote(propName) + "\"").matcher(cql);
        assertTrue(matcher.find(), cql);

        return matcher.group(1);
    }

    private static List<String> whereColumns(final String cql) {
        final int where = cql.indexOf(" WHERE ");
        assertTrue(where >= 0, cql);

        final List<String> columns = new ArrayList<>();

        for (final String relation : cql.substring(where + 7).replaceFirst(" LIMIT \\d+$", "").split(" AND ")) {
            columns.add(relation.substring(0, relation.indexOf(' ')));
        }

        return columns;
    }

    private static Map<String, Object> keyRow(final String keyName, final Object keyValue) {
        final Map<String, Object> row = new LinkedHashMap<>();
        row.put("label", "L");
        row.put(keyName, keyValue);

        return row;
    }

    @SuppressWarnings("deprecation")
    private static void assertKeyColumnInEveryStatement(final Object entity, final String spelling, final String keyProp, final String markerName,
            final Object keyValue, final String expectedColumn, final String... rowKeySpellings) {
        final Class<?> cls = entity.getClass();

        try {
            if (spelling != null) {
                CassandraExecutorBase.registerKeys(cls, List.of(spelling));
            }

            assertEquals(List.of(keyProp), CassandraExecutorBase.getKeyNames(cls), () -> cls.getSimpleName() + " registered as " + spelling);
            assertEquals(Set.of(keyProp), CassandraExecutorBase.getKeyNameSet(cls));
            assertSame(CassandraExecutorBase.getKeyNames(cls), CassandraExecutorBase.canonicalKeyPropNames(cls));
            assertTrue(ParserUtil.getBeanInfo(cls).propNameList.contains(keyProp), () -> ParserUtil.getBeanInfo(cls).propNameList.toString());

            for (final NamingPolicy namingPolicy : NAMING_POLICIES) {
                final TestCassandraExecutor current = new TestCassandraExecutor(namingPolicy);
                final String label = cls.getSimpleName() + " registered as " + spelling + " under " + namingPolicy;
                final String column = insertColumn(current, entity, markerName);

                if (expectedColumn != null) {
                    assertEquals(expectedColumn, column, label);
                }

                if (!(entity instanceof Map)) {
                    assertEquals(column, selectColumn(current, cls, keyProp), label);
                }

                final Condition byEntity = CassandraExecutorBase.entityToCondition(entity);
                final Condition byId = CassandraExecutorBase.idsToCondition(cls, keyValue);
                assertEquals(Filters.eq(keyProp, keyValue), byEntity, label);
                assertEquals(byEntity, byId, label);

                for (final Condition condition : List.of(byEntity, byId)) {
                    final SP select = current.exposedPrepareQuery(cls, null, condition, 1);
                    assertEquals(List.of(column), whereColumns(select.query()), () -> label + ": " + select.query());
                    assertEquals(List.of(keyValue), select.parameters(), label);

                    final SP exists = current.exposedPrepareQuery(cls, CassandraExecutorBase.getKeyNames(cls), condition, 1);
                    assertTrue(exists.query().startsWith("SELECT " + column + " "), () -> label + ": " + exists.query());
                    assertEquals(List.of(column), whereColumns(exists.query()), () -> label + ": " + exists.query());

                    final SP delete = current.exposedPrepareDelete(cls, null, condition);
                    assertEquals(List.of(column), whereColumns(delete.query()), () -> label + ": " + delete.query());
                    assertEquals(List.of(keyValue), delete.parameters(), label);
                }

                final SP in = current.exposedPrepareQuery(cls, null, CassandraExecutorBase.entityToCondition(cls, List.of(entity)), 0);
                assertEquals(List.of(column), whereColumns(in.query()), () -> label + ": " + in.query());
                assertEquals(List.of(keyValue), in.parameters(), label);

                final SP update = current.exposedPrepareUpdate(entity, CassandraExecutorBase.defaultUpdatePropNamesOf(entity, NamingPolicy.SNAKE_CASE));
                assertEquals(List.of(column), whereColumns(update.query()), () -> label + ": " + update.query());
                assertFalse(update.query().substring(0, update.query().indexOf(" WHERE ")).contains(" " + column + " = "), update.query());
                assertEquals(keyValue, update.parameters().get(update.parameters().size() - 1), label);

                for (final String rowKey : rowKeySpellings) {
                    final SP batchRow = current.prepareBatchMapUpdate(cls, keyRow(rowKey, keyValue));
                    assertEquals(List.of(column), whereColumns(batchRow.query()), () -> label + ", row key " + rowKey + ": " + batchRow.query());
                    assertFalse(batchRow.query().substring(0, batchRow.query().indexOf(" WHERE ")).contains(" " + column + " = "), batchRow.query());
                    assertEquals(List.of("L", keyValue), batchRow.parameters(), label + ", row key " + rowKey);

                    assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(cls, Map.of(rowKey, "x"), Filters.eq("label", "q")),
                            label + ", row key " + rowKey);
                }

                assertThrows(IllegalArgumentException.class, () -> current.prepareBatchMapUpdate(cls, Map.of("label", "L")), label);
            }
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(cls);
        }
    }

    private static MismatchedColumnRow mismatchedColumnRow() {
        final MismatchedColumnRow row = new MismatchedColumnRow();
        row.setUserId("k");
        row.setLabel("L");
        return row;
    }

    private void assertKeyIsOneKeyInEveryStatement(final String keyName) {
        final MismatchedGetterRow row = new MismatchedGetterRow();
        row.setUserId("u1");
        row.setLabel("l1");

        assertEquals(Filters.eq(keyName, "u1"), CassandraExecutorBase.entityToCondition(row), keyName);
        assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNames(MismatchedGetterRow.class)), keyName);

        final SP update = executor.prepareUpdate(row, CassandraExecutorBase.defaultUpdatePropNames(MismatchedGetterRow.class));
        assertTrue(update.query().startsWith("UPDATE mismatched_getter_row SET label = :label WHERE user_id = "), update.query());
        assertEquals(List.of("l1", "u1"), update.parameters(), keyName);

        for (final String spelling : List.of("userID", "userId", "user_id", keyName)) {
            assertThrows(IllegalArgumentException.class,
                    () -> executor.prepareUpdate(MismatchedGetterRow.class, Map.of(spelling, "x"), Filters.eq("label", "q")), keyName + "/" + spelling);
            assertThrows(IllegalArgumentException.class, () -> executor.prepareUpdate(row, List.of(spelling)), keyName + "/" + spelling);

            final Map<String, Object> props = new LinkedHashMap<>();
            props.put(spelling, "u2");
            props.put("label", "l2");

            final SP batchRow = executor.prepareBatchMapUpdate(MismatchedGetterRow.class, props);
            assertTrue(batchRow.query().startsWith("UPDATE mismatched_getter_row SET label = :label WHERE user_id = "), batchRow.query());
            assertEquals(List.of("l2", "u2"), batchRow.parameters(), keyName + "/" + spelling);
        }

        final Map<String, Object> noKeyRow = Map.of("label", "l3");
        assertThrows(IllegalArgumentException.class, () -> executor.prepareBatchMapUpdate(MismatchedGetterRow.class, noKeyRow), keyName);
    }

    private record NamingCase(NamingPolicy policy, String keyColumn, String valueColumn, String projection) {
        @Override
        public String toString() {
            return policy.name();
        }
    }

    @Table("people")
    public static class NamingEntity {
        @Id
        private Long accountId;
        private String displayName;

        public Long getAccountId() {
            return accountId;
        }

        public void setAccountId(final Long accountId) {
            this.accountId = accountId;
        }

        public String getDisplayName() {
            return displayName;
        }

        public void setDisplayName(final String displayName) {
            this.displayName = displayName;
        }
    }

    @Table(name = "items")
    public record Swapped(@Id @Column(name = "label") Long id, @Column(name = "id") String label, String note) {
    }

    @Table(name = "items")
    public record Folded(@Id @Column(name = "UPC") Long id, @Column(name = "upc") String label, String note) {
    }

    @Table(name = "items")
    public record Quoted(@Id @Column(name = "\"UPC\"") Long id, @Column(name = "upc") String label, String note) {
    }

    @Table(name = "items")
    public record Implicit(@Id String userId, @Column(name = "other") String user_id) {
    }

    @Table(name = "items")
    public record ImplicitCamel(@Id String userId, @Column(name = "other") String userid) {
    }

    @Table(name = "items")
    public record Ordinary(@Id String id, String displayName) {
    }

    @Table(name = "items")
    public record QuotedKey(@Id @Column(name = "\"id\"") String user, String displayName) {
    }

    @Table(name = "items")
    public record QuotedSibling(@Id @Column(name = "\"firstName\"") String code, String firstName) {
    }

    @Table(name = "items")
    public record Account(@Id @Column(name = "user_id") long id, @Column(name = "full_name") String label) {
    }

    public record Attempt(@Column(name = "USER_ID") long alternate, String preview) {
    }

    public record Patch(@Id @Column(name = "section_id") int section, @Column(name = "details") String label) {
    }

    public record QuotedPatch(@Column(name = "\"USER_ID\"") int version) {
    }

    public record SecondPatch(@Id @Column(name = "region_id") int region, @Column(name = "summary") String label) {
    }

    public record BrokenPatch(@Id @Column(name = "region_id") int region, @Column(name = "bad$$") String description) {
    }

    public static class ReentrantBean {
        private Runnable onRead;

        public String getName() {
            onRead.run();
            return "outer";
        }

        public void setName(final String name) {
            // The CQL builder inspects this bean's readable properties only.
        }
    }

    @Table("zero_keys")
    public static class ZeroKeyEntity {
        @Id
        private int bucket;
        private String name;

        public int getBucket() {
            return bucket;
        }

        public void setBucket(final int bucket) {
            this.bucket = bucket;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Table("zero_pairs")
    public static class ZeroCompositeKeyEntity {
        @Id
        private int partitionKey;
        @Id
        private long clusteringKey;
        private String value;

        public int getPartitionKey() {
            return partitionKey;
        }

        public void setPartitionKey(final int partitionKey) {
            this.partitionKey = partitionKey;
        }

        public long getClusteringKey() {
            return clusteringKey;
        }

        public void setClusteringKey(final long clusteringKey) {
            this.clusteringKey = clusteringKey;
        }

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    @Table("nullable_keys")
    public static class NullableKeyEntity {
        private Long id;
        private String name;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Entity
    @Table("insert_map_rows")
    public static class MapRowEntity extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    @Entity
    @Table("update_map_rows")
    public static class KeyedMapEntity extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public Long getId() {
            return (Long) get("id");
        }

        public void setId(final Long id) {
            put("id", id);
        }
    }

    @Entity
    @Table("users")
    public static final class NullHostileUserMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        @Id
        @Column("user_id")
        private String userId;

        @Override
        public boolean containsKey(final Object key) {
            if (key == null) {
                throw new NullPointerException("null key");
            }
            return super.containsKey(key);
        }

        @Override
        public Object get(final Object key) {
            if (key == null) {
                throw new NullPointerException("null key");
            }
            return super.get(key);
        }

        @Override
        public Object put(final String key, final Object value) {
            if (key == null || value == null) {
                throw new NullPointerException("null key or value");
            }
            return super.put(key, value);
        }

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }
    }

    @Table("keyed_accounts")
    public static class KeyedAccount {
        @Id
        private Long accountId;
        private String displayName;
        private String accountIdNote;
        @Column
        private AccountHome home;

        public Long getAccountId() {
            return accountId;
        }

        public void setAccountId(final Long accountId) {
            this.accountId = accountId;
        }

        public String getDisplayName() {
            return displayName;
        }

        public void setDisplayName(final String displayName) {
            this.displayName = displayName;
        }

        public String getAccountIdNote() {
            return accountIdNote;
        }

        public void setAccountIdNote(final String accountIdNote) {
            this.accountIdNote = accountIdNote;
        }

        public AccountHome getHome() {
            return home;
        }

        public void setHome(final AccountHome home) {
            this.home = home;
        }
    }

    public static class AccountHome {
        private Long accountId;

        public Long getAccountId() {
            return accountId;
        }

        public void setAccountId(final Long accountId) {
            this.accountId = accountId;
        }
    }

    public static class BlankIdEntity {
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

    public static class CanonicalOrderEntity {
        @Id
        private Long id;
        private String zeta;
        private String alpha;
        private String mid;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getZeta() {
            return zeta;
        }

        public void setZeta(final String zeta) {
            this.zeta = zeta;
        }

        public String getAlpha() {
            return alpha;
        }

        public void setAlpha(final String alpha) {
            this.alpha = alpha;
        }

        public String getMid() {
            return mid;
        }

        public void setMid(final String mid) {
            this.mid = mid;
        }
    }

    public static class WideEntity {
        @Id
        private Long id;
        private String zeta;
        private String alpha;
        @Column("first_nm")
        private String firstName;
        private String mid;
        private int count;
        private String URL; //NOSONAR
        private boolean active;
        private String beta;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getZeta() {
            return zeta;
        }

        public void setZeta(final String zeta) {
            this.zeta = zeta;
        }

        public String getAlpha() {
            return alpha;
        }

        public void setAlpha(final String alpha) {
            this.alpha = alpha;
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public String getMid() {
            return mid;
        }

        public void setMid(final String mid) {
            this.mid = mid;
        }

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }

        public String getURL() {
            return URL;
        }

        public void setURL(final String url) {
            URL = url;
        }

        public boolean isActive() {
            return active;
        }

        public void setActive(final boolean active) {
            this.active = active;
        }

        public String getBeta() {
            return beta;
        }

        public void setBeta(final String beta) {
            this.beta = beta;
        }
    }

    public static class OtherOrderEntity {
        @Id
        private Long id;
        private String alpha;
        private String mid;
        private String zeta;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getAlpha() {
            return alpha;
        }

        public void setAlpha(final String alpha) {
            this.alpha = alpha;
        }

        public String getMid() {
            return mid;
        }

        public void setMid(final String mid) {
            this.mid = mid;
        }

        public String getZeta() {
            return zeta;
        }

        public void setZeta(final String zeta) {
            this.zeta = zeta;
        }
    }

    @Table("ordered_composite_keys")
    public static class OrderedCompositeKeyEntity {
        private String partitionKey;
        private String clusteringKey;

        public String getPartitionKey() {
            return partitionKey;
        }

        public void setPartitionKey(final String partitionKey) {
            this.partitionKey = partitionKey;
        }

        public String getClusteringKey() {
            return clusteringKey;
        }

        public void setClusteringKey(final String clusteringKey) {
            this.clusteringKey = clusteringKey;
        }
    }

    @Table("batch_keys")
    public static class BatchKeyEntity {
        @Id
        private Long id;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }
    }

    public static class SubEntityAddress {
        private String street;

        public String getStreet() {
            return street;
        }

        public void setStreet(final String street) {
            this.street = street;
        }

        @Override
        public String toString() {
            return "Addr(" + street + ")";
        }
    }

    @Table("sub_entity_people")
    public static class SubEntityPerson {
        @Id
        private Long id;
        private String name;
        private SubEntityAddress home;
        @Column
        private SubEntityAddress work;
        private List<SubEntityAddress> history;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public SubEntityAddress getHome() {
            return home;
        }

        public void setHome(final SubEntityAddress home) {
            this.home = home;
        }

        public SubEntityAddress getWork() {
            return work;
        }

        public void setWork(final SubEntityAddress work) {
            this.work = work;
        }

        public List<SubEntityAddress> getHistory() {
            return history;
        }

        public void setHistory(final List<SubEntityAddress> history) {
            this.history = history;
        }
    }

    public static class PlainRow {
        @Column("uid")
        private String userId;
        private String label;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class AcronymColumnRow {
        @Column("link")
        private String URL; //NOSONAR
        private String label;

        public String getURL() {
            return URL;
        }

        public void setURL(final String url) {
            URL = url;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class AcronymKeyRow {
        private String URL; //NOSONAR
        private String ID; //NOSONAR
        private String label;

        public String getURL() {
            return URL;
        }

        public void setURL(final String url) {
            URL = url;
        }

        public String getID() {
            return ID;
        }

        public void setID(final String id) {
            ID = id;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class MismatchedColumnRow {
        @Column("uid")
        private String userID; //NOSONAR
        private String label;

        public String getUserId() {
            return userID;
        }

        public void setUserId(final String userId) {
            userID = userId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class MismatchedGetterRow {
        private String userID; //NOSONAR
        private String label;

        public String getUserId() {
            return userID;
        }

        public void setUserId(final String userId) {
            userID = userId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class MismatchedIdRow {
        @Id
        @Column("uid")
        private String userID; //NOSONAR
        private String label;

        public String getUserId() {
            return userID;
        }

        public void setUserId(final String userId) {
            userID = userId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class UrlFieldRow {
        @Column("link")
        private String Url; //NOSONAR
        private String label;

        public String getURL() {
            return Url;
        }

        public void setURL(final String url) {
            Url = url;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class PrefixedRow {
        private String active;
        @Column("act_flag")
        public String isActive; //NOSONAR
        private String label;

        public String getActive() {
            return active;
        }

        public void setActive(final String active) {
            this.active = active;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class SiblingRow {
        @Column("fld")
        public String userId; //NOSONAR
        @Column("gtr")
        private Integer userID; //NOSONAR
        private String label;

        public Integer getUserId() {
            return userID;
        }

        public void setUserId(final Integer userId) {
            userID = userId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class AliasedRow {
        @JsonXmlField(name = "theCode")
        @Column("cd")
        public String code; //NOSONAR
        public String label; //NOSONAR
    }

    public record RecordRow(@Column("rid") String recId, String label) {
    }

    @Entity
    @Table("map_key_rows")
    public static class MapKeyRow extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public String getURL() {
            return (String) get("URL");
        }

        public void setURL(final String url) {
            put("URL", url);
        }
    }

    public static class CompositeRow {
        @Column("tid")
        private String tenantId;
        @Column("uid")
        private String userID; //NOSONAR
        private String label;

        public String getTenantId() {
            return tenantId;
        }

        public void setTenantId(final String tenantId) {
            this.tenantId = tenantId;
        }

        public String getUserId() {
            return userID;
        }

        public void setUserId(final String userId) {
            userID = userId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }
}
