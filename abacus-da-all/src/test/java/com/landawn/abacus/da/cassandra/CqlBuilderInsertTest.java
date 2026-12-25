/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.ACCB;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.LCCB;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NAC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NLC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NSB;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PAC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PLC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSB;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.SCCB;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.AbstractCollection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.ReadOnly;
import com.landawn.abacus.annotation.Transient;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.entity.Account;
import com.landawn.abacus.da.entity.Users;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.SqlExpression;
import com.landawn.abacus.util.N;

public class CqlBuilderInsertTest extends TestBase {

    // ---- DSL dialect matrix: insert(...), insertInto(...), batchInsert(...) ----

    @ParameterizedTest(name = "{0}")
    @MethodSource("allDsls")
    public void insertColumnOverloadsRespectDialectNamingAndMarkers(final String name, final CqlBuilder.Dsl dsl, final String firstCol, final String lastCol,
            final String createdCol, final String firstVal, final String lastVal) {
        final String single = dsl.insert("firstName").into("account").build().query();
        assertTrue(single.startsWith("INSERT INTO account (" + firstCol + ") VALUES ("), name + ": " + single);

        final String array = dsl.insert("firstName", "lastName").into("account").build().query();
        assertEquals("INSERT INTO account (" + firstCol + ", " + lastCol + ") VALUES (" + firstVal + ", " + lastVal + ")", array, name);

        final String collection = dsl.insert(N.asList("firstName", "lastName")).into("account").build().query();
        assertEquals(array, collection, name);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("allDsls")
    public void insertClassAndInsertIntoOverloadsRespectDialectAndExclusions(final String name, final CqlBuilder.Dsl dsl, final String firstCol,
            final String lastCol, final String createdCol, final String firstVal, final String lastVal) {
        final String byClass = dsl.insert(Account.class).into("account").build().query();
        assertTrue(byClass.startsWith("INSERT INTO account") && byClass.contains(firstCol), name + ": " + byClass);

        final String byClassExcluded = dsl.insert(Account.class, N.asSet("firstName")).into("account").build().query();
        assertFalse(byClassExcluded.contains(firstCol), name + ": " + byClassExcluded);

        final String insertInto = dsl.insertInto(Users.class).build().query();
        assertTrue(insertInto.startsWith("INSERT INTO simplex.users"), name + ": " + insertInto);

        final String insertIntoExcluded = dsl.insertInto(Users.class, N.asSet("createdTime")).build().query();
        assertTrue(insertIntoExcluded.startsWith("INSERT INTO simplex.users"), name + ": " + insertIntoExcluded);
        assertFalse(insertIntoExcluded.contains(createdCol), name + ": " + insertIntoExcluded);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("allDsls")
    public void insertEntityMapAndBatchOverloadsRespectDialect(final String name, final CqlBuilder.Dsl dsl, final String firstCol, final String lastCol,
            final String createdCol, final String firstVal, final String lastVal) {
        final Account account = new Account();
        account.setFirstName("John");
        account.setLastName("Doe");

        final String byEntity = dsl.insert(account).into("account").build().query();
        assertTrue(byEntity.startsWith("INSERT INTO account") && byEntity.contains(firstCol), name + ": " + byEntity);

        final String byEntityExcluded = dsl.insert(account, N.asSet("lastName")).into("account").build().query();
        assertTrue(byEntityExcluded.contains(firstCol), name + ": " + byEntityExcluded);
        assertFalse(byEntityExcluded.contains(lastCol), name + ": " + byEntityExcluded);

        final String byMap = dsl.insert(N.asMap("firstName", "John")).into("account").build().query();
        assertTrue(byMap.startsWith("INSERT INTO account (" + firstCol + ")"), name + ": " + byMap);

        final String batch = dsl.batchInsert(N.asList(N.asMap("firstName", "a"), N.asMap("firstName", "b"))).into("account").build().query();
        assertTrue(batch.startsWith("BEGIN BATCH INSERT INTO account (" + firstCol + ")"), name + ": " + batch);
        assertTrue(batch.endsWith("APPLY BATCH"), name + ": " + batch);
    }

    // ---- Single-row INSERT, entity/map/exclusion rules & into(...) ----

    @Test
    public void insertVarargsCopiesCallerArrayAndRepeatedBuildsPreserveState() {
        final String[] insertColumns = { "firstName", "lastName" };
        final CqlBuilder insert = PSC.insert(insertColumns);
        insertColumns[0] = "email";
        assertEquals("INSERT INTO account (first_name, last_name) VALUES (?, ?)", insert.into("account").build().query());

        for (int i = 0; i < 3; i++) {
            final SP sp = SCCB.insert("gui", "firstName", "lastName", "lastUpdateTime", "createTime").into("account").build();
            assertEquals("INSERT INTO account (gui, first_name, last_name, last_update_time, create_time) VALUES (?, ?, ?, ?, ?)", sp.query());
            assertTrue(sp.parameters().isEmpty());

            final SP select = NSC.select("gui", "firstName", "lastName", "lastUpdateTime", "createTime").from("account").where(Filters.eq("id", 1)).build();
            assertEquals("SELECT gui, first_name AS \"firstName\", last_name AS \"lastName\", "
                    + "last_update_time AS \"lastUpdateTime\", create_time AS \"createTime\" FROM account WHERE id = :id", select.query());
            assertEquals(List.of(1), select.parameters());
        }
    }

    @Test
    public void insertObjectHandlesColumnNamesMapsAndRejectsInvalidInputs() {
        final Object column = "firstName";
        final Object map = N.asMap("firstName", "a", "lastName", null);
        assertEquals("INSERT INTO account (first_name) VALUES (?)", PSC.insert(column).into("account").build().query());

        final SP sp = PSC.insert(map).into("account").build();
        assertEquals("INSERT INTO account (first_name, last_name) VALUES (?, ?)", sp.query());
        assertEquals(Arrays.asList("a", null), sp.parameters());
        assertEquals("INSERT INTO account (last_name) VALUES (?)", PSC.insert(map, N.asSet("firstName")).into("account").build().query());

        for (final String blank : List.of("", " ", "\u00A0", "\u0001")) {
            assertThrows(IllegalArgumentException.class, () -> PSC.insert((Object) blank));
            assertThrows(IllegalArgumentException.class, () -> PSC.insert((Object) N.asMap(blank, 1)));
            assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(List.of(N.asMap("a", 1), N.asMap(blank, 1))));
        }

        for (final Object invalid : List.of(Map.of(), Map.of(1, 2), Collections.singletonMap(null, 2), 5, List.of("a"), new Object())) {
            assertThrows(IllegalArgumentException.class, () -> PSC.insert(invalid), invalid::toString);
            assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(List.of(invalid)), invalid::toString);
        }

        assertThrows(IllegalArgumentException.class, () -> PSC.insert(map, N.asSet("firstName", "lastName")));
    }

    @Test
    public void insertRejectsEmptyInsertablePropertiesAndAllNullBeans() {
        final Set<String> all = Set.of("id", "firstName", "email");
        final IllegalArgumentException insert = assertThrows(IllegalArgumentException.class, () -> PSC.insert(AllExcludedEntity.class, all));
        final IllegalArgumentException insertInto = assertThrows(IllegalArgumentException.class, () -> PSC.insertInto(AllExcludedEntity.class, all));
        assertEquals("No insertable property remains after exclusions for: " + AllExcludedEntity.class.getName(), insert.getMessage());
        assertEquals(insert.getMessage(), insertInto.getMessage());

        assertEquals("INSERT INTO t (first_name) VALUES (?)", PSC.insert(AllExcludedEntity.class, Set.of("id", "email")).into("t").build().query());
        assertEquals("INSERT INTO all_excluded_entity (id, first_name, email) VALUES (?, ?, ?)", PSC.insertInto(AllExcludedEntity.class).build().query());

        final String noInsertable = "No insertable property for: " + OnlyNonInsertableEntity.class.getName();
        assertAll(() -> assertEquals(noInsertable, assertThrows(IllegalArgumentException.class, () -> PSC.insert(OnlyNonInsertableEntity.class)).getMessage()),
                () -> assertEquals(noInsertable,
                        assertThrows(IllegalArgumentException.class, () -> PSC.insertInto(OnlyNonInsertableEntity.class)).getMessage()),
                () -> assertEquals(noInsertable,
                        assertThrows(IllegalArgumentException.class, () -> PSC.insert(OnlyNonInsertableEntity.class, Set.of())).getMessage()),
                () -> assertEquals("No insertable property remains after exclusions for: " + OnlyNonInsertableEntity.class.getName(),
                        assertThrows(IllegalArgumentException.class, () -> PSC.insertInto(OnlyNonInsertableEntity.class, Set.of("a"))).getMessage()));

        final AllExcludedEntity withId = new AllExcludedEntity();
        withId.setId("1");
        final OnlyNonInsertableEntity nonInsertable = new OnlyNonInsertableEntity();
        nonInsertable.setA("x");
        nonInsertable.setB("y");

        assertAll(
                () -> assertEquals("No insertable property with a non-null value remains after exclusions for: " + AllExcludedEntity.class.getName(),
                        assertThrows(IllegalArgumentException.class, () -> PSC.insert(withId, all)).getMessage()),
                () -> assertEquals("No insertable property with a non-null value for: " + AllExcludedEntity.class.getName(),
                        assertThrows(IllegalArgumentException.class, () -> PSC.insert(new AllExcludedEntity())).getMessage()),
                () -> assertEquals("No insertable property with a non-null value for: " + OnlyNonInsertableEntity.class.getName(),
                        assertThrows(IllegalArgumentException.class, () -> PSC.insert(nonInsertable)).getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(withId, Set.of("id"))),
                () -> assertEquals("INSERT INTO t (id) VALUES (?)", PSC.insert(withId).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (id) VALUES (?)", PSC.insert(withId, Set.of("email")).into("t").build().query()));
    }

    @Test
    public void entityInsertsPreserveZeroPrimaryKeysAndDropNullColumns() {
        final ZeroKeyUser zero = new ZeroKeyUser();
        zero.setName("n");
        final ZeroKeyUser five = new ZeroKeyUser();
        five.setId(5);
        five.setName("m");
        final ConventionalKeyUser conventional = new ConventionalKeyUser();
        conventional.setName("n");
        final CompositeKeyUser compositeZero = new CompositeKeyUser();
        compositeZero.setB(0);
        compositeZero.setName("n");
        final CompositeKeyUser compositeNull = new CompositeKeyUser();
        compositeNull.setName("n");

        assertAll(() -> {
            final SP sp = PSC.insert(zero).into("t").build();
            assertEquals("INSERT INTO t (id, name) VALUES (?, ?)", sp.query());
            assertEquals(N.asList(0L, "n"), sp.parameters());
        }, () -> assertEquals("INSERT INTO t (id, name) VALUES (:id, :name)", NSC.insert(zero).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (ID, NAME) VALUES (?, ?)", PAC.insert(zero).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (id, name) VALUES (0, 'n')", SCCB.insert(zero).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (id, name) VALUES (?, ?)", PSC.insert(zero, N.asSet("email")).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (name) VALUES (?)", PSC.insert(zero, N.asSet("id")).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (id, name) VALUES (?, ?)", PSC.insert(conventional).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (a, b, name) VALUES (?, ?, ?)", PSC.insert(compositeZero).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (a, name) VALUES (?, ?)", PSC.insert(compositeNull).into("t").build().query()),
                () -> assertEquals("INSERT INTO zero_key_user (id, name) VALUES (?, ?)", PSC.insert(zero).into(ZeroKeyUser.class).build().query()), () -> {
                    final SP sp = PSC.batchInsert(N.asList(zero, zero)).into("t").build();
                    assertEquals("BEGIN BATCH INSERT INTO t (id, name) VALUES (?, ?); INSERT INTO t (id, name) VALUES (?, ?); APPLY BATCH", sp.query());
                    assertEquals(N.asList(0L, "n", 0L, "n"), sp.parameters());
                },
                () -> assertEquals(
                        "BEGIN BATCH INSERT INTO t (id, name) VALUES (:id_0, :name_0); INSERT INTO t (id, name) VALUES (:id_1, :name_1); APPLY BATCH",
                        NSC.batchInsert(N.asList(zero, five)).into("t").build().query()),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (a, b, name) VALUES (?, ?, ?); APPLY BATCH",
                        PSC.batchInsert(N.asList(compositeZero)).into("t").build().query()),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (a, name) VALUES (?, ?); INSERT INTO t (a, name) VALUES (?, ?); APPLY BATCH",
                        PSC.batchInsert(N.asList(compositeNull, null, compositeNull)).into("t").build().query()),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (id, name) VALUES (?, ?); APPLY BATCH",
                        PSC.batchInsert(N.asList(five)).into("t").build().query()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(N.asList(zero, conventional))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(N.asList((Object) null, null))));
    }

    @Test
    public void insertFromAndRepeatedIntoRejectInvalidState() {
        final IllegalStateException e1 = assertThrows(IllegalStateException.class, () -> PSC.insert("firstName").from("account"));
        assertTrue(e1.getMessage().contains("INSERT") && !e1.getMessage().contains("ADD"), e1.getMessage());

        final IllegalStateException e2 = assertThrows(IllegalStateException.class, () -> PSC.insert("firstName").from(Account.class));
        assertTrue(e2.getMessage().contains("INSERT") && !e2.getMessage().contains("ADD"), e2.getMessage());

        final CqlBuilder single = PSC.insert("value").into("items", null);
        assertThrows(IllegalStateException.class, () -> single.into("other_items"));
        assertEquals("INSERT INTO items (value) VALUES (?)", single.build().query());

        final CqlBuilder batch = PSC.batchInsert(List.of(Map.of("value", 1), Map.of("value", 2))).into("items");
        assertThrows(IllegalStateException.class, () -> batch.into("other_items"));
        assertEquals("BEGIN BATCH INSERT INTO items (value) VALUES (?); INSERT INTO items (value) VALUES (?); APPLY BATCH", batch.build().query());
    }

    // ---- Batch INSERT rendering, validation, clauses & scalability ----

    @Test
    public void batchInsertUsesCqlBatchSyntaxForAllIntoOverloads() {
        final String expected = "BEGIN BATCH INSERT INTO account (first_name, last_name) VALUES (?, ?); "
                + "INSERT INTO account (first_name, last_name) VALUES (?, ?); APPLY BATCH";
        final List<Map<String, Object>> rows = N.asList(N.asMap("firstName", "a", "lastName", "b"), N.asMap("firstName", "c", "lastName", "d"));

        final SP byName = PSC.batchInsert(rows).into("account").build();
        assertEquals(expected, byName.query());
        assertEquals(N.asList("a", "b", "c", "d"), byName.parameters());

        final SP byClass = PSC.batchInsert(rows).into(Account.class).build();
        assertEquals(expected, byClass.query());
        assertEquals(N.asList("a", "b", "c", "d"), byClass.parameters());

        final SP byNameAndClass = PSC.batchInsert(rows).into("account", Account.class).build();
        assertEquals(expected, byNameAndClass.query());
        assertEquals(N.asList("a", "b", "c", "d"), byNameAndClass.parameters());

        assertEquals("INSERT INTO account (first_name) VALUES (?)", PSC.insert("firstName").into(Account.class).build().query());
        assertEquals("INSERT INTO account_archive (first_name) VALUES (?)", PSC.insert("firstName").into("account_archive", Account.class).build().query());
    }

    @Test
    public void inlineLiteralsFormatAllNumericTypesAndBatchInsertValidatesSubEntities() {
        final Map<String, Object> nums = new LinkedHashMap<>();
        nums.put("i", 1);
        nums.put("l", 2L);
        nums.put("s", (short) 3);
        nums.put("b", (byte) 4);
        nums.put("bi", java.math.BigInteger.valueOf(5));
        nums.put("bd", new java.math.BigDecimal("6.5"));
        nums.put("f", 7.5f);
        nums.put("d", 8.5d);
        nums.put("ai", new java.util.concurrent.atomic.AtomicInteger(9));
        final String cql = SCCB.insert(nums).into("nums").build().query();
        assertTrue(cql.contains("VALUES (1, 2, 3, 4, 5, 6.5, 7.5, 8.5, 9)"), cql);

        // Batch insert with sub-entity property and dotted sub-entity path on BatchSubParent (home is a sub-entity)
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(List.of(Map.of("home", "x"))).into(BatchSubParent.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(List.of(Map.of("home.street", "x"))).into(BatchSubParent.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.batchInsert(List.of(Map.of("firstName", "a"), Map.of("lastName", "b"))).into(Account.class)),
                () -> assertEquals(
                        "BEGIN BATCH INSERT INTO batch_sub_parent (name, work_col, unknown_col, name.sub, .home) VALUES (?, ?, ?, ?, ?); APPLY BATCH",
                        PSC.batchInsert(List.of(orderedBatchRow("name", "a", "work", "w", "unknownCol", "u", "name.sub", "s", ".home", "h")))
                                .into(BatchSubParent.class)
                                .build()
                                .query()));
    }

    private static Map<String, Object> orderedBatchRow(final Object... kv) {
        final Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put((String) kv[i], kv[i + 1]);
        }
        return m;
    }

    public static class BatchSubChild {
        private String street;

        public String getStreet() {
            return street;
        }

        public void setStreet(final String street) {
            this.street = street;
        }
    }

    public static class BatchSubParent {
        private String name;
        private BatchSubChild home;
        @Column("work_col")
        private BatchSubChild work;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public BatchSubChild getHome() {
            return home;
        }

        public void setHome(final BatchSubChild home) {
            this.home = home;
        }

        public BatchSubChild getWork() {
            return work;
        }

        public void setWork(final BatchSubChild work) {
            this.work = work;
        }
    }

    @Test
    public void batchInsertRendersColumnListAndEntityMappingAcrossRowsAndDialects() {
        final List<Map<String, Object>> rows = List.of(keywordRow(1, "a", 10), keywordRow(2, "b'c", 20), keywordRow(3, "d", 30));

        final SP psc = PSC.batchInsert(rows).into("t").build();
        final String nsc = NSC.batchInsert(rows).into("ks.order").build().query();
        final String pac = PAC.batchInsert(rows).into("t").build().query();
        final String psb = PSB.batchInsert(rows).into("t").build().query();
        final String sccb = SCCB.batchInsert(rows).into("t").build().query();

        assertAll(
                () -> assertEquals("BEGIN BATCH INSERT INTO t (\"desc\", user_name, \"order\") VALUES (?, ?, ?);"
                        + " INSERT INTO t (\"desc\", user_name, \"order\") VALUES (?, ?, ?);"
                        + " INSERT INTO t (\"desc\", user_name, \"order\") VALUES (?, ?, ?); APPLY BATCH", psc.query()),
                () -> assertEquals(List.of(1, "a", 10, 2, "b'c", 20, 3, "d", 30), psc.parameters()),
                () -> assertEquals("BEGIN BATCH INSERT INTO ks.\"order\" (\"desc\", user_name, \"order\") VALUES (:desc_0, :userName_0, :order_0);"
                        + " INSERT INTO ks.\"order\" (\"desc\", user_name, \"order\") VALUES (:desc_1, :userName_1, :order_1);"
                        + " INSERT INTO ks.\"order\" (\"desc\", user_name, \"order\") VALUES (:desc_2, :userName_2, :order_2); APPLY BATCH", nsc),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (\"desc\", USER_NAME, \"order\") VALUES (?, ?, ?);"
                        + " INSERT INTO t (\"desc\", USER_NAME, \"order\") VALUES (?, ?, ?);"
                        + " INSERT INTO t (\"desc\", USER_NAME, \"order\") VALUES (?, ?, ?); APPLY BATCH", pac),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (\"desc\", userName, \"order\") VALUES (?, ?, ?);"
                        + " INSERT INTO t (\"desc\", userName, \"order\") VALUES (?, ?, ?);"
                        + " INSERT INTO t (\"desc\", userName, \"order\") VALUES (?, ?, ?); APPLY BATCH", psb),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (\"desc\", user_name, \"order\") VALUES (1, 'a', 10);"
                        + " INSERT INTO t (\"desc\", user_name, \"order\") VALUES (2, 'b''c', 20);"
                        + " INSERT INTO t (\"desc\", user_name, \"order\") VALUES (3, 'd', 30); APPLY BATCH", sccb));

        final List<MappedRow> entityRows = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            final MappedRow row = new MappedRow();
            row.setId(i);
            row.setOrderNo("o" + i);
            row.setUserName("u" + i);
            entityRows.add(row);
        }

        final SP mapped = PSC.batchInsert(entityRows).into(MappedRow.class).build();
        assertAll(
                () -> assertEquals("BEGIN BATCH INSERT INTO mapped_row (id, \"order\", user_name) VALUES (?, ?, ?);"
                        + " INSERT INTO mapped_row (id, \"order\", user_name) VALUES (?, ?, ?);"
                        + " INSERT INTO mapped_row (id, \"order\", user_name) VALUES (?, ?, ?); APPLY BATCH", mapped.query()),
                () -> assertEquals(List.of(1L, "o1", "u1", 2L, "o2", "u2", 3L, "o3", "u3"), mapped.parameters()));
    }

    @Test
    public void batchInsertValidatesRowsReadsOnceAndRollsBackRenderFailures() {
        final SP skippedNulls = PSC.batchInsert(Arrays.asList(null, N.asMap("a", 1, "b", null), null, N.asMap("b", 3, "a", 2))).into("t").build();
        assertEquals("BEGIN BATCH INSERT INTO t (a, b) VALUES (?, ?); INSERT INTO t (a, b) VALUES (?, ?); APPLY BATCH", skippedNulls.query());
        assertEquals(Arrays.asList(1, null, 2, 3), skippedNulls.parameters());

        final Iterator<?> singlePass = List.of(Map.of("a", 1), Map.of("a", 2)).iterator();
        final SP once = PSC.batchInsert(new AbstractCollection<>() {
            @Override
            @SuppressWarnings("unchecked")
            public Iterator<Object> iterator() {
                return (Iterator<Object>) singlePass;
            }

            @Override
            public int size() {
                return 2;
            }
        }).into("t").build();
        assertEquals(List.of(1, 2), once.parameters());

        assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(List.of(Map.of())).into("items"));
        assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(Arrays.asList(null, null)));
        assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(List.of(Map.of("a", 1), Map.of("b", 1))));
        assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(List.of(Map.of("a", 1), Map.of("a", 1, "b", 1))));
        assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(List.of(Map.of("a", 1), new Users())));
        assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(List.of(new Users(), Map.of("a", 1))));
        assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(Collections.singletonList(new Object())).into("items"));
        assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(Arrays.asList(new NullableValue(), new NullableValue())).into("items"));

        final CqlBuilder unsafeColumn = PSC.batchInsert(N.asList(N.asMap("a", 1, "b--c", 2)));
        assertThrows(IllegalArgumentException.class, () -> unsafeColumn.into("t"));
        assertThrows(IllegalArgumentException.class, () -> unsafeColumn.into("t"));
        assertThrows(IllegalStateException.class, unsafeColumn::build);

        @SuppressWarnings("deprecation")
        final CqlBuilder unrenderableLiteral = SCCB.batchInsert(N.asList(N.asMap("a", 1, "b", Instant.MAX)));
        assertThrows(IllegalArgumentException.class, () -> unrenderableLiteral.into("t"));
        assertThrows(IllegalArgumentException.class, () -> unrenderableLiteral.into("t"));
        assertThrows(IllegalStateException.class, unrenderableLiteral::build);
    }

    @Test
    public void batchInsertAppliesPerRowClausesAndIgnoresSemicolonsInQuotes() {
        final Map<String, Object> row0 = new LinkedHashMap<>();
        row0.put("a", 1);
        row0.put("b", 2);
        final Map<String, Object> row1 = new LinkedHashMap<>();
        row1.put("b", 3);
        row1.put("a", 4);

        final SP named = NSC.batchInsert(List.of(row0, row1)).into("t").usingTTL(3).ifNotExists().build();
        assertEquals("BEGIN BATCH INSERT INTO t (a, b) VALUES (:a_0, :b_0) IF NOT EXISTS USING TTL 3;"
                + " INSERT INTO t (a, b) VALUES (:a_1, :b_1) IF NOT EXISTS USING TTL 3; APPLY BATCH", named.query());
        assertEquals(List.of(1, 2, 4, 3), named.parameters());

        assertEquals(
                "BEGIN BATCH INSERT INTO items (value) VALUES (?) USING TIMESTAMP 123; INSERT INTO items (value) VALUES (?) USING TIMESTAMP 123; APPLY BATCH",
                PSC.batchInsert(Arrays.asList(N.asMap("value", 1), N.asMap("value", 2))).into("items").usingTimestampMicros(123L).build().query());

        assertEquals(
                "BEGIN BATCH INSERT INTO \"order\" (\"myCol\") VALUES (?) USING TTL 60; INSERT INTO \"order\" (\"myCol\") VALUES (?) USING TTL 60; APPLY BATCH",
                PSC.batchInsert(Arrays.asList(N.asMap("\"myCol\"", 1), N.asMap("\"myCol\"", 2))).into("order").usingTTL(60).build().query());
        assertEquals("BEGIN BATCH INSERT INTO items (\"a$$b$$c\") VALUES (?) USING TTL 60; APPLY BATCH",
                PSC.batchInsert(Collections.singletonList(N.asMap("\"a$$b$$c\"", 1))).into("items").usingTTL(60).build().query());
        assertEquals("BEGIN BATCH INSERT INTO items (\"a//\nb\") VALUES (?) USING TTL 60; APPLY BATCH",
                PSC.batchInsert(Collections.singletonList(N.asMap("\"a//\nb\"", 1))).into("items").usingTTL(60).build().query());
        assertThrows(IllegalArgumentException.class,
                () -> PSC.batchInsert(Arrays.asList(N.asMap("it's", 1), N.asMap("it's", 2))).into("items").usingTTL(60).build());

        assertEquals(
                "BEGIN BATCH INSERT INTO t (a) VALUES ('x;y') IF NOT EXISTS USING TTL 5; INSERT INTO t (a) VALUES ('it''s; USING')"
                        + " IF NOT EXISTS USING TTL 5; APPLY BATCH",
                SCCB.batchInsert(List.of(Map.of("a", "x;y"), Map.of("a", "it's; USING"))).into("t").usingTTL(5).ifNotExists().build().query());
        assertEquals("BEGIN BATCH INSERT INTO files (path) VALUES ($$a;b$$) IF NOT EXISTS USING TTL 60; APPLY BATCH",
                SCCB.batchInsert(List.of(Map.of("path", SqlExpression.of("$$a;b$$")))).into("files").usingTTL(60).ifNotExists().build().query());
        assertEquals(
                "BEGIN BATCH INSERT INTO files (path) VALUES ('C:\\') IF NOT EXISTS USING TTL 60;"
                        + " INSERT INTO files (path) VALUES ('D:\\') IF NOT EXISTS USING TTL 60; APPLY BATCH",
                SCCB.batchInsert(List.of(Map.of("path", "C:\\"), Map.of("path", "D:\\"))).into("files").usingTTL(60).ifNotExists().build().query());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void largeBatchKeepsEveryRowAndBindingWhenAddingConditionalTtl(final boolean ttlFirst) {
        final int rowCount = 2_000;
        final List<Map<String, Object>> rows = new ArrayList<>(rowCount);
        final List<Object> expectedParameters = new ArrayList<>(rowCount * 2);

        for (int i = 0; i < rowCount; i++) {
            final Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", i);
            row.put("value", "row " + i + "; USING ignored");
            rows.add(row);
            expectedParameters.addAll(row.values());
        }

        final CqlBuilder builder = PSC.batchInsert(rows).into("items");
        if (ttlFirst) {
            builder.usingTTL(60).ifNotExists();
        } else {
            builder.ifNotExists().usingTTL(60);
        }

        assertThrows(IllegalStateException.class, () -> builder.usingTTL(120));
        final SP result = builder.build();
        final String statement = "INSERT INTO items (id, value) VALUES (?, ?) IF NOT EXISTS USING TTL 60; ";
        assertEquals("BEGIN BATCH " + statement.repeat(rowCount) + "APPLY BATCH", result.query());
        assertEquals(expectedParameters, result.parameters());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void combiningBatchOptionsPreservesNamedBindingsAndOptionOrder(final boolean ttlFirst) {
        final List<Map<String, Object>> rows = List.of(Map.of("id", 11), Map.of("id", 22), Map.of("id", 33));
        final SP original = NSC.batchInsert(rows).into("items").build();
        final CqlBuilder builder = NSC.batchInsert(rows).into("items");

        if (ttlFirst) {
            builder.usingTTL(60).usingTimestampMicros(123);
        } else {
            builder.usingTimestampMicros(123).usingTTL(60);
        }

        final SP result = builder.build();
        final String clause = ttlFirst ? " USING TTL 60 AND TIMESTAMP 123" : " USING TIMESTAMP 123 AND TTL 60";
        assertEquals(original.query().replace(";", clause + ";"), result.query());
        assertEquals(original.parameters(), result.parameters());
        assertEquals(ParsedCql.parse(original.query()).namedParameters(), ParsedCql.parse(result.query()).namedParameters());
    }

    // ---- USING TTL, USING TIMESTAMP & IF NOT EXISTS ordering ----

    @Test
    public void usingTtlAndTimestampUnitsAndSqlTimestampMicroseconds() {
        assertEquals("INSERT INTO users (id) VALUES (?) USING TTL 3600", PSC.insert("id").into("users").usingTTL(3600).build().query());
        assertEquals("INSERT INTO users (id) VALUES (?) USING TTL 7200", PSC.insert("id").into("users").usingTTL("7200").build().query());
        assertEquals("INSERT INTO users (id) VALUES (?) USING TIMESTAMP 5000", PSC.insert("id").into("users").usingTimestamp(new Date(5L)).build().query());
        assertEquals("INSERT INTO users (id) VALUES (?) USING TIMESTAMP 123000", PSC.insert("id").into("users").usingTimestamp(123L).build().query());
        assertEquals("INSERT INTO users (id) VALUES (?) USING TIMESTAMP 123456", PSC.insert("id").into("users").usingTimestampMicros(123456L).build().query());
        assertEquals("INSERT INTO users (id) VALUES (?) USING TIMESTAMP 42", PSC.insert("id").into("users").usingTimestamp("42").build().query());

        for (final long micros : new long[] { 1_234_567L, -1L, -1_234_567L, Long.MIN_VALUE, Long.MAX_VALUE }) {
            final Instant instant = Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1000 + 999);
            final Date timestamp = Timestamp.from(instant);
            assertEquals(PSC.insert("id").into("users").usingTimestampMicros(micros).build().query(),
                    PSC.insert("id").into("users").usingTimestamp(timestamp).build().query());
        }

        final CqlBuilder insert = PSC.insert("id").into("users");
        final Timestamp tooLate = Timestamp.from(Instant.ofEpochMilli(Long.MAX_VALUE / 1000).plusNanos(808_000));
        final Timestamp tooEarly = Timestamp.from(Instant.ofEpochMilli(Math.floorDiv(Long.MIN_VALUE, 1000L)).plusNanos(191_999));
        assertThrows(ArithmeticException.class, () -> insert.usingTimestamp(tooLate));
        assertThrows(ArithmeticException.class, () -> insert.usingTimestamp(tooEarly));
        assertEquals("INSERT INTO users (id) VALUES (?) USING TIMESTAMP 123", insert.usingTimestampMicros(123).build().query());
    }

    @Test
    public void insertIfNotExistsPrecedesUsingAndIgnoresKeywordsInsideLiterals() {
        final String expected = "INSERT INTO account (id, first_name) VALUES (?, ?) IF NOT EXISTS USING TTL 3600";
        assertEquals(expected, PSC.insert("id", "firstName").into("account").ifNotExists().usingTTL(3600).build().query());
        assertEquals(expected, PSC.insert("id", "firstName").into("account").usingTTL(3600).ifNotExists().build().query());

        assertEquals("INSERT INTO events (note) VALUES ('text USING marker WHERE marker') IF NOT EXISTS USING TTL 60",
                SCCB.insert(N.asMap("note", "text USING marker WHERE marker")).into("events").usingTTL(60).ifNotExists().build().query());
        assertEquals("INSERT INTO files (path) VALUES ('C:\\') IF NOT EXISTS USING TTL 60",
                SCCB.insert(Map.of("path", "C:\\")).into("files").usingTTL(60).ifNotExists().build().query());
    }

    @Test
    public void usingTimestampCannotBeCombinedWithLightweightTransactionIfClauses() {
        assertThrows(IllegalStateException.class, () -> PSC.insert("id", "name").into("account").usingTimestampMicros(1).ifNotExists());
        assertThrows(IllegalStateException.class, () -> PSC.insert("id", "name").into("account").ifNotExists().usingTimestampMicros(1));

        assertThrows(IllegalStateException.class,
                () -> PSC.update("account").set("name").where(Filters.eq("id", 1)).usingTimestampMicros(1).onlyIf(Filters.eq("name", "old")));
        assertThrows(IllegalStateException.class, () -> PSC.update("account").set("name").where(Filters.eq("id", 1)).ifExists().usingTimestampMicros(1));

        assertThrows(IllegalStateException.class, () -> PSC.deleteFrom("account").where(Filters.eq("id", 1)).usingTimestampMicros(1).ifExists());
        assertThrows(IllegalStateException.class, () -> PSC.deleteFrom("account").where(Filters.eq("id", 1)).onlyIf("name = 'old'").usingTimestampMicros(1));

        assertEquals("INSERT INTO account (id, name) VALUES (?, ?) IF NOT EXISTS USING TTL 60",
                PSC.insert("id", "name").into("account").ifNotExists().usingTTL(60).build().query());
    }

    // ---- Helpers & fixtures ----

    static Stream<Arguments> allDsls() {
        return Stream.of(Arguments.of("NSB", NSB, "firstName", "lastName", "createdTime", ":firstName", ":lastName"),
                Arguments.of("NSC", NSC, "first_name", "last_name", "created_time", ":firstName", ":lastName"),
                Arguments.of("NAC", NAC, "FIRST_NAME", "LAST_NAME", "CREATED_TIME", ":firstName", ":lastName"),
                Arguments.of("NLC", NLC, "firstName", "lastName", "createdTime", ":firstName", ":lastName"),
                Arguments.of("PSB", PSB, "firstName", "lastName", "createdTime", "?", "?"),
                Arguments.of("PSC", PSC, "first_name", "last_name", "created_time", "?", "?"),
                Arguments.of("PAC", PAC, "FIRST_NAME", "LAST_NAME", "CREATED_TIME", "?", "?"),
                Arguments.of("PLC", PLC, "firstName", "lastName", "createdTime", "?", "?"),
                Arguments.of("SCCB", SCCB, "first_name", "last_name", "created_time", "?", "?"),
                Arguments.of("ACCB", ACCB, "FIRST_NAME", "LAST_NAME", "CREATED_TIME", "?", "?"),
                Arguments.of("LCCB", LCCB, "firstName", "lastName", "createdTime", "?", "?"));
    }

    private static Map<String, Object> keywordRow(final Object desc, final Object userName, final Object order) {
        final Map<String, Object> row = new LinkedHashMap<>();
        row.put("desc", desc);
        row.put("userName", userName);
        row.put("order", order);
        return row;
    }

    public static class AllExcludedEntity {
        @Id
        private String id;
        private String firstName;
        private String email;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public String getEmail() {
            return email;
        }

        public void setEmail(final String email) {
            this.email = email;
        }
    }

    public static class OnlyNonInsertableEntity {
        @ReadOnly
        private String a;
        @Transient
        private String b;

        public String getA() {
            return a;
        }

        public void setA(final String a) {
            this.a = a;
        }

        public String getB() {
            return b;
        }

        public void setB(final String b) {
            this.b = b;
        }
    }

    public static class NullableValue {
        private String value;

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    public static class ZeroKeyUser {
        @Id
        private long id;
        private String name;
        private String email;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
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

    public static class ConventionalKeyUser {
        private long id;
        private String name;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class CompositeKeyUser {
        @Id
        private int a;
        @Id
        private Integer b;
        private String name;

        public int getA() {
            return a;
        }

        public void setA(final int a) {
            this.a = a;
        }

        public Integer getB() {
            return b;
        }

        public void setB(final Integer b) {
            this.b = b;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class MappedRow {
        @Id
        private long id;
        @Column("order")
        private String orderNo;
        private String userName;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getOrderNo() {
            return orderNo;
        }

        public void setOrderNo(final String orderNo) {
            this.orderNo = orderNo;
        }

        public String getUserName() {
            return userName;
        }

        public void setUserName(final String userName) {
            this.userName = userName;
        }
    }
}
