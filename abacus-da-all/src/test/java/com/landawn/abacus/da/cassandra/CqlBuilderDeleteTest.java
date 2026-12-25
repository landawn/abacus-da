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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.entity.Account;
import com.landawn.abacus.da.entity.Users;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.In;
import com.landawn.abacus.util.N;

public class CqlBuilderDeleteTest extends TestBase {

    // ---- DSL dialect matrix: delete(...) & deleteFrom(...) ----

    @ParameterizedTest(name = "{0}")
    @MethodSource("allDsls")
    public void deleteColumnOverloadsRespectDialectNaming(final String name, final CqlBuilder.Dsl dsl, final String firstCol, final String lastCol,
            final String idWhere) {
        assertEquals("DELETE " + firstCol + " FROM account", dsl.delete("firstName").from("account").build().query(), name);
        assertEquals("DELETE " + firstCol + ", " + lastCol + " FROM account", dsl.delete("firstName", "lastName").from("account").build().query(), name);
        assertEquals("DELETE " + firstCol + ", " + lastCol + " FROM account WHERE " + idWhere,
                dsl.delete(N.asList("firstName", "lastName")).from("account").where(Filters.eq("id", 1)).build().query(), name);

        final String byClass = dsl.delete(Account.class).from("account").build().query();
        assertTrue(byClass.startsWith("DELETE ") && byClass.contains(firstCol), name + ": " + byClass);

        final String byClassExcluded = dsl.delete(Account.class, N.asSet("firstName")).from("account").build().query();
        assertTrue(byClassExcluded.startsWith("DELETE "), name + ": " + byClassExcluded);
        assertFalse(byClassExcluded.contains(" " + firstCol), name + ": " + byClassExcluded);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("allDsls")
    public void deleteFromOverloadsRespectDialectNaming(final String name, final CqlBuilder.Dsl dsl, final String firstCol, final String lastCol,
            final String idWhere) {
        assertEquals("DELETE FROM account WHERE " + idWhere, dsl.deleteFrom("account").where(Filters.eq("id", 1)).build().query(), name);
        assertEquals("DELETE FROM account", dsl.deleteFrom("account", Account.class).build().query(), name);
        assertEquals("DELETE FROM simplex.users", dsl.deleteFrom(Users.class).build().query(), name);
    }

    // ---- Column DELETE vs whole-row DELETE FROM & key exclusion ----

    @Test
    public void deleteEntityClassExcludesPrimaryKeyProperties() {
        final String cql = PSC.delete(Account.class).from("account").where(Filters.eq("id", 1)).build().query();
        assertTrue(cql.startsWith("DELETE "), cql);
        final String columnList = cql.substring("DELETE ".length(), cql.indexOf(" FROM "));
        assertFalse(columnList.trim().isEmpty(), cql);
        assertTrue(N.asList(columnList.split(", ")).contains("first_name"), cql);
        assertFalse(N.asList(columnList.split(", ")).contains("id"), cql);

        final String usersCql = NSC.delete(Users.class).from(Users.class).build().query();
        final String usersColumnList = usersCql.substring("DELETE ".length(), usersCql.indexOf(" FROM "));
        assertTrue(N.asList(usersColumnList.split(", ")).contains("name"), usersCql);
        assertFalse(N.asList(usersColumnList.split(", ")).contains("id"), usersCql);
    }

    @Test
    public void deleteNamedInConditionDistinguishesWholeRowsFromColumns() {
        final In condition = Filters.in("id", N.asList("a", "b"));
        final SP direct = NSC.deleteFrom(Users.class).append(condition).build();
        final SP explicit = NSC.delete(Users.class).from(Users.class).append(condition).build();

        assertEquals("DELETE FROM simplex.users WHERE id IN (:id1, :id2)", direct.query());
        assertEquals(List.of("a", "b"), direct.parameters());
        assertEquals("DELETE name, addresses, someDate, last_update_time, created_time, bytes, shorts FROM simplex.users WHERE id IN (:id1, :id2)",
                explicit.query());
        assertEquals(direct.parameters(), explicit.parameters());
    }

    @Test
    @SuppressWarnings("deprecation")
    public void deleteColumnsSupportEveryFromOverloadAndDefensiveVarargsCopy() {
        final String[] deleteColumns = { "firstName", "lastName" };
        final CqlBuilder copied = PSC.delete(deleteColumns);
        deleteColumns[1] = "email";
        assertEquals("DELETE first_name, last_name FROM account WHERE id = ?", copied.from("account").where(Filters.eq("id", 1)).build().query());

        final String expected = "DELETE first_name, last_name FROM account WHERE id = ?";
        assertEquals(expected, PSC.delete("firstName", "lastName").from("account").where(Filters.eq("id", 1)).build().query());
        assertEquals(expected, PSC.delete("firstName", "lastName").from("  account ").where(Filters.eq("id", 1)).build().query());
        assertEquals(expected, PSC.delete("firstName", "lastName").from(new String[] { "account" }).where(Filters.eq("id", 1)).build().query());
        assertEquals(expected, PSC.delete("firstName", "lastName").from(N.asList("account")).where(Filters.eq("id", 1)).build().query());
        assertEquals(expected, PSC.delete("firstName", "lastName").from(Account.class).where(Filters.eq("id", 1)).build().query());
        assertEquals(expected, PSC.delete("firstName", "lastName").from(Account.class, (String) null).where(Filters.eq("id", 1)).build().query());
        assertEquals(expected, PSC.delete("firstName", "lastName").from("account", Account.class).where(Filters.eq("id", 1)).build().query());
        assertEquals(expected, PSC.delete("firstName", "lastName").from(Account.class, N.asList("account")).where(Filters.eq("id", 1)).build().query());
        assertThrows(IllegalArgumentException.class, () -> PSC.delete("firstName").from(Account.class, N.asList("account", "other")));
        assertEquals("DELETE first_name, last_name FROM ks.account WHERE id = ?",
                PSC.delete(N.asList("firstName", "lastName")).from("ks.account").where(Filters.eq("id", 1)).build().query());

        assertEquals("DELETE FIRST_NAME, LAST_NAME FROM ACCOUNT WHERE ID = ?",
                PAC.delete("firstName", "lastName").from(Account.class).where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE firstName FROM account WHERE id = :id", NLC.delete("firstName").from(Account.class).where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE first_name FROM account WHERE id = 1", SCCB.delete("firstName").from("account").where(Filters.eq("id", 1)).build().query());

        final String byClass = NSC.delete(Account.class).from(Account.class).where(Filters.eq("id", 1)).build().query();
        assertTrue(byClass.startsWith("DELETE gui, email_address, first_name, "), byClass);
        assertTrue(byClass.endsWith(" FROM account WHERE id = :id"), byClass);
        assertFalse(byClass.contains(" AS "), byClass);

        assertEquals("DELETE order. FROM t", PSC.delete("order.").from("t").build().query());

        assertThrows(IllegalStateException.class, () -> PSC.delete("firstName").from("account").from("account"));
        assertThrows(IllegalStateException.class, () -> PSC.delete("firstName").from(Account.class).from(Account.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.delete("firstName").from("account a"));
        assertThrows(IllegalArgumentException.class, () -> PSC.delete("firstName").from("account", "other"));
        assertThrows(IllegalArgumentException.class, () -> PSC.delete("firstName").from("account", "account"));
        assertThrows(IllegalArgumentException.class, () -> PSC.select("firstName").from("account", "account"));
        assertThrows(IllegalArgumentException.class, () -> PSC.delete("firstName").from(Account.class, "a"));
        assertThrows(IllegalStateException.class, () -> PSC.update("account").from("account"));
    }

    @Test
    public void deleteColumnsRequireFromAndDeleteFromRejectsSubsequentFrom() {
        assertThrows(IllegalStateException.class, () -> PSC.delete("firstName").where(Filters.eq("id", 1)));
        assertThrows(IllegalStateException.class, () -> PSC.delete("firstName").build());
        assertThrows(IllegalStateException.class, () -> PSC.delete(Account.class).where(Filters.eq("id", 1)));

        final CqlBuilder afterWhere = PSC.deleteFrom("account").where(Filters.eq("id", 1));
        assertThrows(IllegalStateException.class, () -> afterWhere.from("other"));
        assertEquals("DELETE FROM account WHERE id = ?", afterWhere.build().query());

        final CqlBuilder beforeWhere = PSC.deleteFrom(Account.class);
        assertThrows(IllegalStateException.class, () -> beforeWhere.from("other"));
        assertThrows(IllegalStateException.class, () -> beforeWhere.from(Account.class));
        assertThrows(IllegalStateException.class, () -> beforeWhere.from("other", Account.class));
        assertThrows(IllegalStateException.class, () -> beforeWhere.from(N.asList("other")));
        assertEquals("DELETE FROM account WHERE id = ?", beforeWhere.where(Filters.eq("id", 1)).build().query());
    }

    // ---- USING TIMESTAMP, IF clauses & appended fragments ----

    @Test
    public void deleteUsingTimestampAndIfClausesFollowCqlOrder() {
        assertEquals("DELETE first_name FROM account USING TIMESTAMP 5000 WHERE id = ?",
                PSC.delete("firstName").from("account").where(Filters.eq("id", 1)).usingTimestamp(5L).build().query());
        assertEquals("DELETE first_name FROM account USING TIMESTAMP 9000 WHERE id = ?",
                PSC.delete("firstName").from(Account.class).usingTimestamp(9).where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE FROM t USING TIMESTAMP 3000 WHERE id = ?", PSC.deleteFrom("t").where(Filters.eq("id", 1)).usingTimestamp(3).build().query());
        assertEquals("DELETE first_name FROM account WHERE id = ? IF status = ?",
                PSC.delete("firstName").from("account").where(Filters.eq("id", 1)).onlyIf(Filters.eq("status", 1)).build().query());
        assertEquals("DELETE FROM users WHERE id = ? IF version = 1",
                PSC.deleteFrom("users").where(Filters.eq("id", 123)).onlyIf("version = 1").build().query());
        assertEquals("DELETE FROM users WHERE id = ? IF EXISTS", PSC.deleteFrom("users").where(Filters.eq("id", 123)).ifExists().build().query());
        assertEquals("DELETE FROM t USING TIMESTAMP 5 WHERE path = $$ab$$ IF b = 2",
                PSB.deleteFrom("t").where(Filters.expr("path = $$ab$$ IF b = 2")).usingTimestampMicros(5L).build().query());
        assertEquals("DELETE FROM items USING TIMESTAMP 7 IF EXISTS", PSC.deleteFrom("items").append(" IF EXISTS").usingTimestampMicros(7).build().query());
    }

    @Test
    public void clausesArePlacedAroundAppendedFragmentsCaseInsensitively() {
        assertEquals("DELETE FROM t USING TIMESTAMP 5 where id = 1", PSC.deleteFrom("t").append("where id = 1").usingTimestampMicros(5).build().query());
        assertEquals("DELETE FROM t WHERE\tid = 1 IF EXISTS", PSC.deleteFrom("t").append("WHERE\tid = 1").ifExists().build().query());
        assertEquals("UPDATE t SET a = ? where id = 1 IF EXISTS", PSC.update("t").set("a").append("where id = 1").ifExists().build().query());
        assertEquals("INSERT INTO t (a) VALUES (?) IF NOT EXISTS using ttl 5", PSC.insert("a").into("t").append("using ttl 5").ifNotExists().build().query());
        assertEquals("INSERT INTO t (a) VALUES (?) using ttl 5 AND TIMESTAMP 3",
                PSC.insert("a").into("t").append("using ttl 5").usingTimestampMicros(3).build().query());

        assertEquals("DELETE FROM t -- c\n USING TIMESTAMP 5 where id = 1",
                PSC.deleteFrom("t").append("-- c\nwhere id = 1").usingTimestampMicros(5).build().query());
        assertEquals("DELETE FROM t /* where */ USING TIMESTAMP 5 where id = 1",
                PSC.deleteFrom("t").append("/* where */where id = 1").usingTimestampMicros(5).build().query());

        assertThrows(IllegalStateException.class, () -> PSC.deleteFrom("t").append("wherever \" where \" x").ifExists());
    }

    // ---- Helpers ----

    static Stream<Arguments> allDsls() {
        return Stream.of(Arguments.of("NSB", NSB, "firstName", "lastName", "id = :id"), Arguments.of("NSC", NSC, "first_name", "last_name", "id = :id"),
                Arguments.of("NAC", NAC, "FIRST_NAME", "LAST_NAME", "ID = :id"), Arguments.of("NLC", NLC, "firstName", "lastName", "id = :id"),
                Arguments.of("PSB", PSB, "firstName", "lastName", "id = ?"), Arguments.of("PSC", PSC, "first_name", "last_name", "id = ?"),
                Arguments.of("PAC", PAC, "FIRST_NAME", "LAST_NAME", "ID = ?"), Arguments.of("PLC", PLC, "firstName", "lastName", "id = ?"),
                Arguments.of("SCCB", SCCB, "first_name", "last_name", "id = 1"), Arguments.of("ACCB", ACCB, "FIRST_NAME", "LAST_NAME", "ID = 1"),
                Arguments.of("LCCB", LCCB, "firstName", "lastName", "id = 1"));
    }
}
