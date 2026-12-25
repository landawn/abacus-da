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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.entity.Account;
import com.landawn.abacus.da.entity.Users;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.Tuple;

public class CqlBuilderUpdateTest extends TestBase {

    private static final Set<String> ALL_ACCOUNT_PROPS_BUT_NAMES = N.asSet("gui", "emailAddress", "middleName", "birthDate", "status", "lastUpdateTime",
            "createTime", "contact", "devices");

    // ---- DSL dialect matrix: update(...) ----

    @ParameterizedTest(name = "{0}")
    @MethodSource("allDsls")
    public void updateOverloadsRespectDialectNamingAndValues(final String name, final CqlBuilder.Dsl dsl, final boolean rawSql, final String firstCol,
            final String idCol, final String firstRhs, final String idRhs) {
        final String byTable = rawSql ? dsl.update("account").set("firstName = 'X'").where(Filters.eq("id", 1)).build().query()
                : dsl.update("account").set("firstName").where(Filters.eq("id", 1)).build().query();
        assertEquals("UPDATE account SET " + firstCol + " = " + firstRhs + " WHERE " + idCol + " = " + idRhs, byTable, name);

        final String byTableAndClass = rawSql ? dsl.update("account", Account.class).set("firstName = 'X'").build().query()
                : dsl.update("account", Account.class).set("firstName").build().query();
        assertEquals("UPDATE account SET " + firstCol + " = " + firstRhs, byTableAndClass, name);

        final String byClass = rawSql ? dsl.update(Account.class).set(N.asMap("firstName", "X")).where(Filters.eq("id", 1)).build().query()
                : dsl.update(Account.class).set("firstName").where(Filters.eq("id", 1)).build().query();
        assertTrue(byClass.startsWith("UPDATE ") && byClass.contains("SET " + firstCol + " = " + firstRhs), name + ": " + byClass);

        final String byClassExcluded = rawSql ? dsl.update(Account.class, N.asSet("id")).set(N.asMap("firstName", "X")).build().query()
                : dsl.update(Account.class, N.asSet("id", "createTime")).where(Filters.eq("id", 1)).build().query();
        assertTrue(byClassExcluded.startsWith("UPDATE ") && !byClassExcluded.contains("SET " + idCol + " ="), name + ": " + byClassExcluded);
    }

    // ---- set(...) overloads, key exclusion, validation & rollback ----

    @Test
    public void setEntityAndClassExcludePrimaryKeyColumns() {
        final Account account = new Account();
        account.setId(7);
        account.setFirstName("f");

        final SP entitySp = NSC.update("account").set(account).where(Filters.eq("id", account.getId())).build();
        assertTrue(entitySp.query().startsWith("UPDATE account SET gui = :gui, "), entitySp.query());
        assertFalse(entitySp.query().contains("SET id = :id"), entitySp.query());
        assertTrue(entitySp.query().contains("first_name = :firstName"), entitySp.query());
        assertTrue(entitySp.query().endsWith(" WHERE id = :id"), entitySp.query());
        assertFalse(entitySp.parameters().contains(7L) && entitySp.parameters().indexOf(7L) < entitySp.parameters().size() - 1,
                entitySp.parameters().toString());
        assertEquals(7L, entitySp.parameters().get(entitySp.parameters().size() - 1));

        final String excluded = PSC.update("account").set(account, N.asSet("gui", "createTime")).where(Filters.eq("id", 7)).build().query();
        assertFalse(excluded.contains("gui = ?"), excluded);
        assertFalse(excluded.contains("create_time = ?"), excluded);
        assertFalse(excluded.contains("SET id = ?"), excluded);
        assertTrue(excluded.contains("first_name = ?"), excluded);

        final String byClass = PSC.update("account").set(Account.class).where(Filters.eq("id", 7)).build().query();
        assertTrue(byClass.startsWith("UPDATE account SET gui = ?, "), byClass);
        assertFalse(byClass.contains("SET id = ?"), byClass);

        final String byClassExcluded = PSC.update("account").set(Account.class, N.asSet("gui")).where(Filters.eq("id", 7)).build().query();
        assertTrue(byClassExcluded.startsWith("UPDATE account SET email_address = ?, "), byClassExcluded);

        final String users = PSC.update("simplex.users").set(Users.class).where(Filters.eq("id", 1)).build().query();
        assertTrue(users.startsWith("UPDATE simplex.users SET name = ?, "), users);
        assertFalse(users.contains("SET id = ?"), users);

        assertEquals("UPDATE account SET first_name = ? WHERE id = ?",
                PSC.update("account").set((Object) "firstName").where(Filters.eq("id", 7)).build().query());
        assertEquals("UPDATE account SET id = ? WHERE id = ?", PSC.update("account").set(N.asMap("id", 1)).where(Filters.eq("id", 7)).build().query());
    }

    @Test
    public void setChecksBuilderStateBeforeEntityArgumentsAndLeavesBuilderUsableOnRejection() {
        final Account account = new Account();
        account.setFirstName("f");
        final CqlBuilder closed = PSC.update("account").set("firstName");
        closed.build();

        assertThrows(IllegalStateException.class, () -> closed.set((Class<?>) null));
        assertThrows(IllegalStateException.class, () -> closed.set(Integer.class));
        assertThrows(IllegalStateException.class, () -> closed.set(3));
        assertThrows(IllegalStateException.class, () -> PSC.select("id").from("account").set(account));
        assertThrows(IllegalStateException.class, () -> PSC.select("id").from("account").set(Account.class));
        assertThrows(IllegalStateException.class, () -> PSC.select("id").from("account").set(Integer.class));
        assertThrows(IllegalStateException.class, () -> PSC.select("id").from("account").set(3));

        final CqlBuilder update = PSC.update("items");
        assertEquals("'entityClass' cannot be null", assertThrows(IllegalArgumentException.class, () -> update.set((Class<?>) null, Set.of())).getMessage());
        assertEquals("Not a bean class: java.lang.String - CharSequence implementations are never treated as beans",
                assertThrows(IllegalArgumentException.class, () -> update.set(String.class, Set.of())).getMessage());
        assertThrows(IllegalArgumentException.class, () -> update.set((Object) null, null));
        assertThrows(IllegalArgumentException.class, () -> update.set(List.of("value"), null));
        assertThrows(IllegalArgumentException.class, () -> update.set(new String[] { "value" }, null));
        assertThrows(IllegalArgumentException.class, () -> update.set(BigDecimal.ONE, null));
        assertThrows(IllegalArgumentException.class, () -> update.set(3));
        assertEquals("UPDATE items SET value = ?", update.set(SimpleValue.class, Set.of()).build().query());
    }

    @Test
    public void setMapTracksAssignmentsAndExclusionsAtomically() {
        final CqlBuilder builder = PSC.update("items");
        assertThrows(IllegalArgumentException.class, () -> builder.set(Map.of(), Set.of()));
        builder.set(Map.of("firstName", "Ada"), Set.of());
        assertThrows(IllegalArgumentException.class, () -> builder.set("first_name"));
        final SP statement = builder.where(Filters.eq("id", 1)).build();
        assertEquals("UPDATE items SET first_name = ? WHERE id = ?", statement.query());
        assertEquals(List.of("Ada", 1), statement.parameters());

        final Set<String> excludedOne = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        excludedOne.add("FIRSTNAME");
        assertEquals("UPDATE items SET last_name = ? WHERE key = ?",
                PSC.update("items").set(N.asMap("firstName", "a", "lastName", "b"), excludedOne).where(Filters.eq("key", 1)).build().query());

        final Set<String> excludedTwo = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        excludedTwo.add("FIRSTNAME");
        excludedTwo.add("LASTNAME");
        assertEquals("UPDATE items SET status = ? WHERE key = ?",
                PSC.update("items").set(N.asMap("firstName", "a", "lastName", "b", "status", 3), excludedTwo).where(Filters.eq("key", 1)).build().query());

        final CqlBuilder mapped = PSC.update(MappedCost.class);
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> mapped.set(List.of("displayName", "cost")));
        assertTrue(failure.getMessage().contains("dollar-quoted string"), failure.getMessage());
        assertEquals("UPDATE mapped_cost SET display_name = ?", mapped.set("displayName").build().query());
    }

    @Test
    public void setExpressionValuesAreRenderedVerbatim() {
        final String cql = PSC.update(com.landawn.abacus.da.Account.class)
                .set(N.asMap("firstName", Filters.expr("first_name + 'abc'")))
                .where(Filters.eq("firstName", Filters.expr("first_name + 'abc'")))
                .build()
                .query();

        assertEquals("UPDATE account SET first_name = first_name + 'abc' WHERE first_name = first_name + 'abc'", cql);
    }

    @Test
    public void registeredAcronymKeyIsExcludedFromSetClassAndSetBean() {
        CassandraExecutorBase.entityKeyNamesMap.put(AcronymKeyEntity.class, Tuple.of(ImmutableList.of("url"), ImmutableSet.of("url")));

        try {
            assertEquals(List.of("url", "URL"), CassandraExecutorBase.canonicalKeyPropNames(AcronymKeyEntity.class));
            assertEquals("UPDATE acronym_key_entity SET label = ? WHERE url = ?",
                    PSC.update(AcronymKeyEntity.class).set(AcronymKeyEntity.class).where(Filters.eq("url", "u")).build().query());

            final AcronymKeyEntity entity = new AcronymKeyEntity();
            entity.setURL("u");
            entity.setLabel("l");
            final SP sp = PSC.update(AcronymKeyEntity.class).set(entity).where(Filters.eq("url", "u")).build();
            assertEquals("UPDATE acronym_key_entity SET label = ? WHERE url = ?", sp.query());
            assertEquals(List.of("l", "u"), sp.parameters());
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(AcronymKeyEntity.class);
        }
    }

    // ---- update(Class) implicit SET list & USING placement ----

    @Test
    public void updateEntityClassExcludesPrimaryKeysFromImplicitSetList() {
        final SP sp = PSC.update(Account.class).where(Filters.eq("id", 1)).build();
        final String cql = sp.query();

        assertTrue(cql.startsWith("UPDATE account SET "), cql);
        final String setClause = cql.substring(cql.indexOf(" SET ") + " SET ".length(), cql.indexOf(" WHERE "));
        assertFalse(setClause.contains("id = ?"), cql);
        assertTrue(setClause.startsWith("gui = ?, "), cql);
        assertTrue(setClause.contains("first_name = ?"), cql);
        assertTrue(cql.endsWith(" WHERE id = ?"), cql);
        assertEquals(N.asList(1), sp.parameters());

        final String ttlCql = NSC.update(Account.class).usingTTL(60).where(Filters.eq("id", 1)).build().query();
        assertTrue(ttlCql.startsWith("UPDATE account USING TTL 60 SET gui = :gui, "), ttlCql);
        assertFalse(ttlCql.contains("id = :id,"), ttlCql);
        assertTrue(ttlCql.endsWith(" WHERE id = :id"), ttlCql);

        final String excluded = PSC.update(Account.class, N.asSet("gui", "createTime")).where(Filters.eq("id", 1)).build().query();
        assertFalse(excluded.contains("gui = ?"), excluded);
        assertFalse(excluded.contains("create_time = ?"), excluded);
        assertFalse(excluded.contains("SET id = ?"), excluded);
        assertTrue(excluded.contains("first_name = ?"), excluded);

        final String users = PSC.update(Users.class).where(Filters.eq("id", 1)).build().query();
        assertTrue(users.startsWith("UPDATE simplex.users SET name = ?, "), users);
        assertFalse(users.contains("SET id = ?"), users);

        assertEquals("UPDATE account SET first_name = ? WHERE id = ?", PSC.update(Account.class).set("firstName").where(Filters.eq("id", 1)).build().query());
    }

    @Test
    public void usingClausesAreInsertedBeforeSetAndCombinedRegardlessOfCallOrder() {
        assertAll(
                () -> assertEquals("UPDATE account USING TTL 60 AND TIMESTAMP 42 SET first_name = ? WHERE id = ?",
                        PSC.update("account").set("firstName").where(Filters.eq("id", 1)).usingTTL(60).usingTimestamp("42").build().query()),
                () -> assertEquals("UPDATE items USING TTL 60 AND TIMESTAMP 123 SET value = ? WHERE key = ?",
                        PSC.update("items").set("value").where(Filters.eq("key", 1)).usingTTL(60).usingTimestampMicros(123L).build().query()),
                () -> assertEquals("UPDATE account USING TTL 5 AND TIMESTAMP 8000 SET first_name = ? WHERE id = ?",
                        PSC.update(Account.class).set("firstName").usingTTL(5).where(Filters.eq("id", 1)).usingTimestamp(8).build().query()),
                () -> assertEquals("UPDATE t USING TTL 5 SET a = ? WHERE id = ? IF EXISTS",
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).ifExists().usingTTL(5).build().query()),
                () -> assertEquals("UPDATE simple_value USING TTL 60 SET value = ?", PSC.update(SimpleValue.class).usingTTL(60).build().query()));
    }

    @Test
    public void updateEntityClassUsingBeforeWherePreservesImplicitSetList() {
        for (final SP sp : List.of(PSC.update(Account.class).usingTTL(3600).where(Filters.eq("id", 1)).build(),
                PSC.update(Account.class).usingTimestamp("123").where(Filters.eq("id", 1)).build())) {
            final String cql = sp.query();
            final int setIdx = cql.indexOf(" SET ");
            final int whereIdx = cql.indexOf(" WHERE ");
            assertTrue(setIdx > 0 && whereIdx > setIdx, cql);
            final String setClause = cql.substring(setIdx + " SET ".length(), whereIdx);
            assertFalse(setClause.trim().isEmpty(), cql);
            assertTrue(setClause.contains("first_name = ?"), cql);
            assertEquals(setClause.split(", ").length + 1, Strings.countMatches(cql, '?'), cql);
            assertEquals(N.asList(1), sp.parameters());
        }

        assertEquals("UPDATE account USING TTL 5 SET first_name = ?, last_name = ? WHERE id = ?",
                PSC.update(Account.class, ALL_ACCOUNT_PROPS_BUT_NAMES).usingTTL(5).where(Filters.eq("id", 1)).build().query());

        SP sp = PSC.update(Account.class, ALL_ACCOUNT_PROPS_BUT_NAMES).usingTTL(5).where(Filters.eq("id", 1)).onlyIf(Filters.eq("firstName", "x")).build();
        assertEquals("UPDATE account USING TTL 5 SET first_name = ?, last_name = ? WHERE id = ? IF first_name = ?", sp.query());
        assertEquals(N.asList(1, "x"), sp.parameters());

        assertEquals("UPDATE account USING TTL 5 SET first_name = ?, last_name = ? WHERE id = ? IF EXISTS",
                PSC.update(Account.class, ALL_ACCOUNT_PROPS_BUT_NAMES).usingTTL(5).where(Filters.eq("id", 1)).ifExists().build().query());
        assertEquals("UPDATE account USING TTL 5 SET first_name = ?, last_name = ? WHERE id = 1",
                PSC.update(Account.class, ALL_ACCOUNT_PROPS_BUT_NAMES).usingTTL(5).append(" WHERE id = 1").build().query());
        assertEquals("UPDATE account USING TTL 5 AND TIMESTAMP 7000 SET first_name = ?, last_name = ?",
                PSC.update(Account.class, ALL_ACCOUNT_PROPS_BUT_NAMES).usingTTL(5).usingTimestamp(7L).build().query());
        assertEquals("UPDATE account USING TIMESTAMP 7000 SET first_name = ?, last_name = ? WHERE id = 1",
                SCCB.update(Account.class, ALL_ACCOUNT_PROPS_BUT_NAMES).usingTimestamp(7L).where(Filters.eq("id", 1)).build().query());

        sp = NSC.update(Account.class, ALL_ACCOUNT_PROPS_BUT_NAMES).usingTTL(5).where(Filters.and(Filters.eq("firstName", "a"), Filters.eq("id", 1))).build();
        assertEquals("UPDATE account USING TTL 5 SET first_name = :firstName, last_name = :lastName WHERE first_name = :firstName_2 AND id = :id", sp.query());
        assertEquals(N.asList("a", 1), sp.parameters());

        assertThrows(IllegalStateException.class, () -> PSC.update("account", Account.class).usingTTL(5));
        assertThrows(IllegalStateException.class, () -> PSC.update(Account.class, N.asSet("gui", "emailAddress", "firstName", "middleName", "lastName",
                "birthDate", "status", "lastUpdateTime", "createTime", "contact", "devices")).usingTimestamp(7L));
    }

    @Test
    public void updateEntityClassUsingBeforeExplicitSetReplacesImplicitSetList() {
        final Date date = new Date(7L);
        final Set<String> allButFirstName = N.asSet("gui", "emailAddress", "middleName", "lastName", "birthDate", "status", "lastUpdateTime", "createTime",
                "contact", "devices");
        final Account account = new Account();
        account.setFirstName("f");

        assertAll(
                () -> assertEquals("UPDATE account USING TTL 5 SET first_name = ? WHERE id = ?",
                        PSC.update(Account.class).usingTTL(5).set("firstName").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE account USING TTL 5 SET first_name = ? WHERE id = ?",
                        PSC.update(Account.class).usingTTL("5").set("firstName").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE account USING TIMESTAMP 7000 SET first_name = ? WHERE id = ?",
                        PSC.update(Account.class).usingTimestamp(date).set("firstName").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE account USING TIMESTAMP 7 SET first_name = ? WHERE id = ?",
                        PSC.update(Account.class).usingTimestampMicros(7L).set("firstName").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE account USING TIMESTAMP 7 AND TTL 5 SET first_name = ? WHERE id = ?",
                        PSC.update(Account.class).usingTimestampMicros(7L).usingTTL("5").set("firstName").where(Filters.eq("id", 1)).build().query()),
                () -> {
                    final SP sp = PSC.update(Account.class)
                            .usingTTL(5)
                            .usingTimestamp(7L)
                            .set(N.asMap("firstName", (Object) "f"))
                            .where(Filters.eq("id", 1))
                            .build();
                    assertEquals("UPDATE account USING TTL 5 AND TIMESTAMP 7000 SET first_name = ? WHERE id = ?", sp.query());
                    assertEquals(N.asList("f", 1), sp.parameters());
                }, () -> {
                    final String beanCql = PSC.update(Account.class).usingTTL(5).set(account).where(Filters.eq("id", 1)).build().query();
                    assertTrue(beanCql.startsWith("UPDATE account USING TTL 5 SET gui = ?, "), beanCql);
                    assertEquals(1, Strings.countMatches(beanCql, "first_name = ?"), beanCql);
                }, () -> {
                    final SP sp = NSC.update(Account.class, allButFirstName).usingTTL("5").set(account, allButFirstName).where(Filters.eq("id", 1)).build();
                    assertEquals("UPDATE account USING TTL 5 SET first_name = :firstName WHERE id = :id", sp.query());
                    assertEquals(N.asList("f", 1), sp.parameters());
                }, () -> {
                    final SP sp = PSC.update(Account.class).usingTTL(5).set(N.asList("firstName", "lastName")).where(Filters.eq("id", 1)).build();
                    assertEquals("UPDATE account USING TTL 5 SET first_name = ?, last_name = ? WHERE id = ?", sp.query());
                    assertEquals(N.asList(1), sp.parameters());
                }, () -> {
                    final SP sp = PSC.update(Account.class).usingTTL(5).set("firstName", "v").where(Filters.eq("id", 1)).build();
                    assertEquals("UPDATE account USING TTL 5 SET first_name = ? WHERE id = ?", sp.query());
                    assertEquals(N.asList("v", 1), sp.parameters());
                },
                () -> assertEquals("UPDATE account USING TTL 5 SET first_name = ?, last_name = ? WHERE id = ?",
                        PSC.update(Account.class).usingTTL(5).set(Account.class, ALL_ACCOUNT_PROPS_BUT_NAMES).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE account USING TIMESTAMP 7000 SET first_name = ?, last_name = ? WHERE id = ?",
                        PSC.update(Account.class).usingTimestamp(7L).set("firstName").set("lastName").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE account USING TTL 5 SET first_name = 'v' WHERE id = 1",
                        SCCB.update(Account.class).usingTTL(5).set("firstName", "v").where(Filters.eq("id", 1)).build().query()),
                () -> {
                    final SP sp = NSC.update(Account.class)
                            .usingTTL(5)
                            .set(N.asList("firstName"))
                            .where(Filters.and(Filters.eq("firstName", "a"), Filters.eq("id", 1)))
                            .build();
                    assertEquals("UPDATE account USING TTL 5 SET first_name = :firstName WHERE first_name = :firstName_2 AND id = :id", sp.query());
                    assertEquals(N.asList("a", 1), sp.parameters());
                },
                () -> assertEquals("UPDATE ACCOUNT USING TTL 5 SET FIRST_NAME = :firstName WHERE FIRST_NAME = :firstName_2 AND ID = :id",
                        NAC.update(Account.class)
                                .usingTTL(5)
                                .set(N.asList("firstName"))
                                .where(Filters.and(Filters.eq("firstName", "a"), Filters.eq("id", 1)))
                                .build()
                                .query()),
                () -> assertEquals("UPDATE account USING TIMESTAMP 7000 SET first_name = ? WHERE id = ?",
                        PSC.update(Account.class, allButFirstName).usingTimestamp(date).where(Filters.eq("id", 1)).build().query()),
                () -> {
                    final CqlBuilder builder = PSC.update(Account.class, ALL_ACCOUNT_PROPS_BUT_NAMES).usingTTL(5);
                    assertThrows(IllegalArgumentException.class, () -> builder.set(N.asList("firstName", "bad -- x")));
                    assertEquals("UPDATE account USING TTL 5 SET first_name = ?, last_name = ? WHERE id = ?",
                            builder.where(Filters.eq("id", 1)).build().query());
                },
                () -> assertEquals("UPDATE simple_value SET value = ? WHERE id = ?",
                        PSC.update(SimpleValue.class, Set.of("other")).where(Filters.eq("id", 1)).build().query()),
                () -> assertThrows(IllegalStateException.class, () -> PSC.update("account").usingTTL(5)));
    }

    @Test
    public void updateTableWithBeanVsMapEntityUsingBeforeSetAsymmetry() {
        assertAll(() -> assertThrows(IllegalStateException.class, () -> PSC.update("account", Account.class).usingTTL(10)),
                () -> assertThrows(IllegalStateException.class, () -> PSC.update("account").usingTTL(10)),
                () -> assertEquals("UPDATE account USING TTL 10 SET first_name = ? WHERE id = ?",
                        PSC.update("account", Account.class).set("firstName").usingTTL(10).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE map_rows USING TTL 10 SET a = ? WHERE id = ?",
                        PSC.update("map_rows", MapRow.class).usingTTL(10).set("a").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE map_row USING TTL 10 SET a = ? WHERE id = ?",
                        PSC.update(MapRow.class).usingTTL(10).set("a").where(Filters.eq("id", 1)).build().query()),
                () -> assertTrue(assertThrows(IllegalStateException.class, () -> PSC.update("map_rows", MapRow.class).usingTTL(10).build()).getMessage()
                        .contains("set() must be called")),
                () -> assertTrue(assertThrows(IllegalStateException.class, () -> PSC.update(MapRow.class).where(Filters.eq("id", 1))).getMessage()
                        .contains("set() must be called")));
    }

    // ---- Conditional UPDATE (onlyIf / ifExists) ----

    @Test
    public void onlyIfAndJunctionRendersWithoutParentheses() {
        assertEquals("UPDATE account SET first_name = ? WHERE id = ? IF last_name = ? AND id < ?",
                PSC.update("account")
                        .set("firstName")
                        .where(Filters.eq("id", 1))
                        .onlyIf(Filters.and(Filters.eq("lastName", "x"), Filters.lt("id", 3)))
                        .build()
                        .query());
        assertEquals("UPDATE users SET status = ? WHERE id = ? IF status = 'inactive'",
                PSC.update("users").set("status").where(Filters.eq("id", 123)).onlyIf("status = 'inactive'").build().query());
        assertEquals("UPDATE users SET last_login = ? WHERE id = ? IF EXISTS",
                PSC.update("users").set("lastLogin").where(Filters.eq("id", 123)).ifExists().build().query());
    }

    @Test
    public void setOverloadsCoverNullsInvalidStatesKeylessClassMapEntityClassAndSubclass() {
        final SimpleValue simple = new SimpleValue();
        simple.setValue("v");

        // Keyless class with null/empty AND non-empty excludedPropNames (withIdPropNames L2752 all 4 branches)
        assertEquals("UPDATE simple_value SET value = ?", PSC.update(SimpleValue.class).build().query());
        assertEquals("UPDATE simple_value SET value = ?", PSC.update(SimpleValue.class, Set.of("other")).build().query());
        assertEquals("UPDATE simple_value SET value = ?", PSC.update("simple_value").set(SimpleValue.class, null).build().query());
        assertEquals("UPDATE simple_value SET value = ?", PSC.update("simple_value").set(SimpleValue.class, Set.of("other")).build().query());
        assertEquals("UPDATE simple_value SET value = ?", PSC.update("simple_value").set(simple, null).build().query());
        assertEquals("UPDATE simple_value SET value = ?", PSC.update("simple_value").set(simple, Set.of()).build().query());
        assertEquals("UPDATE simple_value SET value = ?", PSC.update("simple_value").set(simple, Set.of("other")).build().query());

        // L4626: onlyIf with != null (allowed in IF) and where with != null (rejected in WHERE)
        assertEquals("UPDATE items SET value = ? WHERE id = ? IF deleted_at != ?",
                PSC.update("items").set("value").where(Filters.eq("id", 1)).onlyIf(Filters.ne("deletedAt", null)).build().query());
        assertThrows(IllegalArgumentException.class, () -> PSC.update("items").set("value").where(Filters.ne("id", null)));

        // L1402 & L2450: update without set() and build() failing before releasing _sb without allowFiltering
        assertThrows(IllegalStateException.class, () -> PSC.update("items").append(" SET value = 1"));
        final CqlBuilder incompleteJoin = PSC.select("a").from("t").join("u");
        assertThrows(IllegalStateException.class, incompleteJoin::build);
        assertEquals("SELECT a FROM t JOIN u ON t.id = u.id", incompleteJoin.on("t.id = u.id").build().query());

        // set(Object, Set) / set(Collection) / set(Map) / set(Class, Set) invalid state & null branches (L2539, L2556-2557, L2573, L2598, L2721, L2729)
        assertAll(() -> assertThrows(IllegalStateException.class, () -> PSC.select("id").from("t").set(simple, Set.of())),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set((Object) null, Set.of())),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set((Object) List.of("a"), Set.of())),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set((Object) new String[] { "a" }, Set.of())),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set((Object) 42, Set.of())),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set((String) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set((String) null, 1)),
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("id").from("t").set("a")),
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("id").from("t").set("a", 1)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set((Map<String, Object>) null)),
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("id").from("t").set(Map.of("a", 1))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set((java.util.Collection<String>) null)),
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("id").from("t").set(List.of("a"))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set((Class<?>) null, Set.of())),
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("id").from("t").set(SimpleValue.class, Set.of())),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(String.class, Set.of())),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(MapRow.class, Set.of())),
                // Map entity table + set(otherBean) (L2636 isMapEntityClass(tableClass))
                () -> assertEquals("UPDATE map_rows SET value = ?", PSC.update("map_rows", MapRow.class).set(simple).build().query()));

        // Custom CqlBuilder subclass exercising getClass() != CqlBuilder.class in set(String) and set(String, Object) (L2486, L2502)
        final CqlBuilder sub = new CustomCqlBuilder("items");
        assertEquals("UPDATE items SET value = ?", sub.set("value").build().query());
        final CqlBuilder sub2 = new CustomCqlBuilder("items");
        assertEquals("UPDATE items SET value = ?", sub2.set("value", "x").build().query());
    }

    private static final class CustomCqlBuilder extends CqlBuilder {
        CustomCqlBuilder(final String tableName) {
            super(null);
            _op = com.landawn.abacus.util.OperationType.UPDATE;
            _tableName = tableName;
        }
    }

    // ---- Helpers & fixtures ----

    static Stream<Arguments> allDsls() {
        return Stream.of(Arguments.of("NSB", NSB, false, "firstName", "id", ":firstName", ":id"),
                Arguments.of("NSC", NSC, false, "first_name", "id", ":firstName", ":id"),
                Arguments.of("NAC", NAC, false, "FIRST_NAME", "ID", ":firstName", ":id"),
                Arguments.of("NLC", NLC, false, "firstName", "id", ":firstName", ":id"), Arguments.of("PSB", PSB, false, "firstName", "id", "?", "?"),
                Arguments.of("PSC", PSC, false, "first_name", "id", "?", "?"), Arguments.of("PAC", PAC, false, "FIRST_NAME", "ID", "?", "?"),
                Arguments.of("PLC", PLC, false, "firstName", "id", "?", "?"), Arguments.of("SCCB", SCCB, true, "first_name", "id", "'X'", "1"),
                Arguments.of("ACCB", ACCB, true, "FIRST_NAME", "ID", "'X'", "1"), Arguments.of("LCCB", LCCB, true, "firstName", "id", "'X'", "1"));
    }

    public static class SimpleValue {
        private String value;

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    public record MappedCost(String displayName, @Column(name = "cost$$") String cost) {
    }

    public static class AcronymKeyEntity {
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

    @Entity(name = "map_rows")
    public static class MapRow extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }
}
