/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.AbstractSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.SqlDialect;

/**
 * Regression tests for a 2026-11-20 review of {@link CqlBuilder}: top-level {@code ;} rejection, the CQL
 * product allow-list of {@code forDialect}, the caller-array copies of the {@code String...} factories, and guards for the
 * exclusion rules and the documented {@code update(table, class)} USING-before-SET asymmetry.
 */
public class CqlReview20261120R9Test {

    public static class Account {
        @Id
        private String id;
        private String firstName;
        private String lastName;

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

        public String getLastName() {
            return lastName;
        }

        public void setLastName(final String lastName) {
            this.lastName = lastName;
        }
    }

    /** A column mapped by {@code @Column} to a name holding a top-level {@code ;}. */
    public static class SemicolonColumnEntity {
        @Id
        private String id;
        @Column("a;b")
        private String ab;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getAb() {
            return ab;
        }

        public void setAb(final String ab) {
            this.ab = ab;
        }
    }

    @Entity(name = "map_rows")
    public static class MapRow extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    private static String query(final Supplier<CqlBuilder> builder) {
        return builder.get().build().query();
    }

    private static List<Map<String, Object>> rows(final String column) {
        return List.of(Map.of(column, 1), Map.of(column, 2));
    }

    // A top-level ';' in a USING value. A batch INSERT is rewritten per row at every top-level ';', so usingTTL("5;")
    // followed by usingTimestamp(...) rendered "USING TTL 5 AND TIMESTAMP 1000; USING TIMESTAMP 1000; INSERT ...".
    @Test
    public void testUsingValueWithTopLevelSemicolonIsRejected() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.insert("a").into("t").usingTTL("5;")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert("a").into("t").usingTimestamp("1; DROP TABLE t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(rows("a")).into("t").usingTTL("5;")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(rows("a")).into("t").usingTimestamp("1;")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a").usingTTL("5 ;").where(Filters.eq("id", 1))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.deleteFrom("t").usingTimestamp(";1").where(Filters.eq("id", 1))));

        // The rejected call leaves the builder unchanged: a valid option can still follow.
        final CqlBuilder builder = PSC.batchInsert(rows("a")).into("t");
        assertThrows(IllegalArgumentException.class, () -> builder.usingTTL("5;"));
        assertEquals("BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TTL 5 AND TIMESTAMP 1000; INSERT INTO t (a) VALUES (?) USING TTL 5 AND TIMESTAMP 1000; "
                + "APPLY BATCH", builder.usingTTL(5).usingTimestamp(1L).build().query());
    }

    /** Neighbours of the ';' rule that keep working: a ';' inside a comment, string literal or bind marker name is not top-level. */
    @Test
    public void testSemicolonInsideCommentOrQuotesIsStillAccepted() {
        assertEquals("BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TTL 5 /* ; */ AND TIMESTAMP 1000; INSERT INTO t (a) VALUES (?) USING TTL 5 /* ; */"
                + " AND TIMESTAMP 1000; APPLY BATCH", query(() -> PSC.batchInsert(rows("a")).into("t").usingTTL("5 /* ; */").usingTimestamp(1L)));
        assertEquals("BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TTL 5 -- ;\n AND TIMESTAMP 1000; INSERT INTO t (a) VALUES (?) USING TTL 5 -- ;\n"
                + " AND TIMESTAMP 1000; APPLY BATCH", query(() -> PSC.batchInsert(rows("a")).into("t").usingTTL("5 -- ;").usingTimestamp(1L)));
        assertEquals("SELECT a FROM t WHERE a = ';' LIMIT 1", query(() -> PSC.select("a").from("t").where("a = ';'").limit(1)));
        assertEquals("SELECT a FROM t WHERE a = $$x;y$$ LIMIT 1", query(() -> PSC.select("a").from("t").where("a = $$x;y$$").limit(1)));
        assertEquals("SELECT \"a;b\" FROM t", query(() -> PSC.select("\"a;b\"").from("t")));
        assertEquals("INSERT INTO t (\"a;b\") VALUES (?) USING TTL 5", query(() -> PSC.insert("\"a;b\"").into("t").usingTTL(5)));
        assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 5", query(() -> PSC.insert("a").into("t").usingTTL("5")));
    }

    // A column name holding a top-level ';'. In a batch INSERT the per-row scan then put the clause inside the column
    // list: "INSERT INTO t (a USING TTL 5;b) VALUES (?)".
    @Test
    public void testColumnWithTopLevelSemicolonIsRejected() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(rows("a;b")).into("t").usingTTL(5)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(rows("a;b")).into("t").ifNotExists()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(Map.of("a;b", 1)).into("t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert("a;b").into("t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a;b").from("t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a", "b;c").from("t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.delete("a;b").from("t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a;b").where(Filters.eq("id", 1))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where(Filters.eq("a;b", 1))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").orderBy("a;b")),
                // An @Column name: the cached entity select list (no appendColumnName call) and the insert column list.
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(SemicolonColumnEntity.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> NSC.selectFrom(SemicolonColumnEntity.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(SemicolonColumnEntity.class).into(SemicolonColumnEntity.class)));
    }

    // A raw expression holding a top-level ';' (where/onlyIf/Filters.expr/select modifier).
    @Test
    public void testRawExpressionWithTopLevelSemicolonIsRejected() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where("a = 1; x").limit(1)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where("a = 1;")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where(Filters.expr("a = 1; DROP TABLE t"))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.select("a").from("t").where(Filters.and(Filters.expr("a = 1;"), Filters.eq("b", 2)))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf("b = 1; x")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf(Filters.expr("b = 1;"))));

        // A rejected where(...) leaves the builder usable, as for the other rejected expressions.
        final CqlBuilder builder = PSC.select("a").from("t");
        assertThrows(IllegalArgumentException.class, () -> builder.where("a = 1; x"));
        assertEquals("SELECT a FROM t WHERE a = 1", builder.where("a = 1").build().query());
    }

    // q5 #1: a select modifier set after from() was inserted by the parent directly (appendSqlFragment), skipping the
    // raw-expression checks it gets when set before from(): "SELECT DISTINCT; a FROM t", an open quote or a "--" comment
    // swallowing the select list.
    @Test
    public void testSelectModifierIsCheckedBeforeAndAfterFrom() {
        for (final String modifier : List.of("DISTINCT;", "DISTINCT ;x", "DISTINCT 'x", "DISTINCT \"x", "DISTINCT $$x", "DISTINCT /* c", "-- c", "/* c */")) {
            assertThrows(IllegalArgumentException.class, () -> PSC.select("a").selectModifier(modifier).from("t"), "before: " + modifier);
            assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").selectModifier(modifier), "after: " + modifier);
            assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where(Filters.eq("a", 1)).selectModifier(modifier),
                    "after where: " + modifier);
        }

        // A rejected modifier leaves the builder unchanged: a valid one can still be set.
        final CqlBuilder builder = PSC.select("a").from("t");
        assertThrows(IllegalArgumentException.class, () -> builder.selectModifier("DISTINCT;"));
        assertEquals("SELECT DISTINCT a FROM t", builder.selectModifier("DISTINCT").build().query());

        assertAll(
                () -> assertEquals("SELECT DISTINCT a FROM t WHERE a = ?",
                        query(() -> PSC.select("a").from("t").selectModifier("DISTINCT").where(Filters.eq("a", 1)))),
                () -> assertEquals("SELECT DISTINCT a FROM t WHERE a = ?",
                        query(() -> PSC.select("a").selectModifier("DISTINCT").from("t").where(Filters.eq("a", 1)))),
                () -> assertEquals("SELECT DISTINCT ';' a FROM t", query(() -> PSC.select("a").from("t").selectModifier("DISTINCT ';'"))),
                () -> assertEquals("SELECT DISTINCT $$;$$ a FROM t", query(() -> PSC.select("a").from("t").selectModifier("DISTINCT $$;$$"))),
                () -> assertEquals("SELECT DISTINCT /* c */ a FROM t", query(() -> PSC.select("a").from("t").selectModifier("DISTINCT /* c */"))),
                // After from() an unterminated line comment is ended with a line break instead of swallowing the select list.
                () -> assertEquals("SELECT DISTINCT -- c\n a FROM t WHERE a = ?",
                        query(() -> PSC.select("a").from("t").selectModifier("DISTINCT -- c").where(Filters.eq("a", 1)))),
                () -> assertEquals("SELECT DISTINCT // c\n a FROM t WHERE a = ?",
                        query(() -> PSC.select("a").from("t").where(Filters.eq("a", 1)).selectModifier("DISTINCT // c"))),
                () -> assertEquals("SELECT DISTINCT a FROM t", query(() -> PSC.select("a").from("t").distinct())),
                // The parent's no-op and state checks are unchanged.
                () -> assertEquals("SELECT a FROM t", query(() -> PSC.select("a").from("t").selectModifier(null))),
                () -> assertEquals("SELECT a FROM t", query(() -> PSC.select("a").from("t").selectModifier(""))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").selectModifier(" ")),
                () -> assertThrows(IllegalStateException.class, () -> PSC.update("t").set("a").selectModifier("DISTINCT;")),
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("a").from("t").selectModifier("DISTINCT").selectModifier("JSON;")));
    }

    // ProductInfo.isH2()/isDB2()/isOracle() are substring matches, so a CQL product named "ScyllaDB-h2c" was rejected. An accepted
    // name selects no relational rendering either (the parent builder matches the same substrings): every one builds the plain CQL
    // of a dialect naming no product ("keyspaces-mysql-proxy" quoted the alias with backticks, "cassandra-db2-compat" rendered
    // FETCH FIRST 1 ROWS ONLY).
    @Test
    public void testCqlProductNamesAreAcceptedBeforeTheRelationalDenyList() {
        final String plainCql = "SELECT first_name AS \"firstName\" FROM t WHERE flag = true LIMIT 1";
        // RAW_SQL named explicitly (the literal shows the plain CQL rendering): since abacus-query 4.10.1 the default is PARAMETERIZED_SQL.
        assertEquals(plainCql,
                CqlBuilder.Dsl.forDialect(SqlDialect.builder().sqlPolicy(SqlDialect.SqlPolicy.RAW_SQL).build())
                        .select("firstName")
                        .from("t")
                        .where(Filters.eq("flag", true))
                        .limit(1)
                        .build()
                        .query());

        for (final String name : List.of("ScyllaDB-h2c", "Apache Cassandra", "cassandra-db2-compat", "Amazon Keyspaces (oracle)", "DataStax Astra", "SCYLLA",
                "keyspaces-mysql-proxy", "mysql-cassandra-bridge", "ASTRA", "AstraDB/H2", "Cassandra4 H2", "cassandra_h2", "ScyllaDB5.oracle")) {
            final SqlDialect dialect = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of(name)).sqlPolicy(SqlDialect.SqlPolicy.RAW_SQL).build();
            final CqlBuilder.Dsl dsl = CqlBuilder.Dsl.forDialect(dialect);
            assertNotNull(dsl, name);
            assertEquals(plainCql, dsl.select("firstName").from("t").where(Filters.eq("flag", true)).limit(1).build().query(), name);
        }

        // A CQL product word must be a whole word: "astra" inside "Pastrami", "Disastrous" or "Astral" does not count.
        for (final String name : List.of("H2", "MySQL", "PostgreSQL", "Oracle", "DB2", "SQLite", "MariaDB", "SQL Server", "Pastrami-H2", "Disastrous H2",
                "Astral-MySQL", "NotCassandra Oracle")) {
            final SqlDialect dialect = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of(name)).build();
            assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(dialect), name);
        }

        // Backtick quoting is still rejected for a CQL product.
        assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(
                SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of("ScyllaDB")).identifierQuote(SqlDialect.IdentifierQuote.BACKTICK).build()));
    }

    // The String... factories kept a view of the caller's array (Array.asList), so changing an element after the call
    // changed the statement; the Collection overloads already copied.
    @Test
    public void testVarargsFactoriesCopyTheCallersArray() {
        final String[] insertColumns = { "firstName", "lastName" };
        final CqlBuilder insert = PSC.insert(insertColumns);
        insertColumns[0] = "email";

        final String[] deleteColumns = { "firstName", "lastName" };
        final CqlBuilder delete = PSC.delete(deleteColumns);
        deleteColumns[1] = "email";

        final String[] selectColumns = { "id", "firstName" };
        final CqlBuilder select = PSC.select(selectColumns);
        selectColumns[1] = "email";

        assertEquals("INSERT INTO account (first_name, last_name) VALUES (?, ?)", insert.into("account").build().query());
        assertEquals("DELETE first_name, last_name FROM account WHERE id = ?", delete.from("account").where(Filters.eq("id", 1)).build().query());
        assertEquals("SELECT id, first_name AS \"firstName\" FROM account", select.from("account").build().query());
    }

    /**
     * Guard (same output before and after the change that replaced a local copy of the parent's exclusion by
     * the parent's own {@code QueryUtil} overloads): the exclusion set is asked about each name with its own membership rule,
     * and a set that cannot compare a String excludes nothing instead of failing.
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testExcludedPropNamesAskTheCallersSet() {
        final Set<String> caseInsensitive = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        caseInsensitive.add("FIRSTNAME");

        final Set integers = new TreeSet<Integer>();
        integers.add(1);

        final Set<String> throwing = new AbstractSet<>() {
            @Override
            public boolean contains(final Object o) {
                throw new NullPointerException("no lookups");
            }

            @Override
            public Iterator<String> iterator() {
                return Collections.singleton("x").iterator();
            }

            @Override
            public int size() {
                return 1;
            }
        };

        final Account account = new Account();
        account.setId("1");
        account.setFirstName("f");
        account.setLastName("l");

        assertAll(
                () -> assertEquals("SELECT id AS \"id\", last_name AS \"lastName\" FROM account", query(() -> PSC.selectFrom(Account.class, caseInsensitive))),
                () -> assertEquals("INSERT INTO account (id, last_name) VALUES (?, ?)", query(() -> PSC.insertInto(Account.class, caseInsensitive))),
                () -> assertEquals("INSERT INTO account (id, last_name) VALUES (?, ?)", query(() -> PSC.insert(account, caseInsensitive).into("account"))),
                () -> assertEquals("UPDATE account SET last_name = ? WHERE id = ?",
                        query(() -> PSC.update(Account.class, caseInsensitive).where(Filters.eq("id", 1)))),
                () -> assertEquals("SELECT id AS \"id\", first_name AS \"firstName\", last_name AS \"lastName\" FROM account",
                        query(() -> PSC.selectFrom(Account.class, integers))),
                () -> assertEquals("INSERT INTO account (id, first_name, last_name) VALUES (?, ?, ?)", query(() -> PSC.insertInto(Account.class, throwing))),
                () -> assertEquals("UPDATE account SET first_name = ?, last_name = ? WHERE id = ?",
                        query(() -> PSC.update(Account.class, throwing).where(Filters.eq("id", 1)))));
    }

    /**
     * Guard (documented asymmetry, unchanged behaviour): {@code update(table, beanClass)} derives no SET list, so a USING
     * option before {@code set(...)} is rejected, while {@code update(table, mapEntityClass)} keeps the SET list pending as
     * {@code update(mapEntityClass)} does.
     */
    @Test
    public void testUpdateTableWithClassUsingBeforeSetAsymmetry() {
        assertAll(() -> assertThrows(IllegalStateException.class, () -> PSC.update("account", Account.class).usingTTL(10)),
                () -> assertThrows(IllegalStateException.class, () -> PSC.update("account").usingTTL(10)),
                () -> assertEquals("UPDATE account USING TTL 10 SET first_name = ? WHERE id = ?",
                        query(() -> PSC.update("account", Account.class).set("firstName").usingTTL(10).where(Filters.eq("id", 1)))),
                () -> assertEquals("UPDATE map_rows USING TTL 10 SET a = ? WHERE id = ?",
                        query(() -> PSC.update("map_rows", MapRow.class).usingTTL(10).set("a").where(Filters.eq("id", 1)))),
                () -> assertEquals("UPDATE map_row USING TTL 10 SET a = ? WHERE id = ?",
                        query(() -> PSC.update(MapRow.class).usingTTL(10).set("a").where(Filters.eq("id", 1)))),
                () -> assertTrue(assertThrows(IllegalStateException.class, () -> PSC.update("map_rows", MapRow.class).usingTTL(10).build()).getMessage()
                        .contains("set() must be called")),
                () -> assertTrue(assertThrows(IllegalStateException.class, () -> PSC.update(MapRow.class).where(Filters.eq("id", 1))).getMessage()
                        .contains("set() must be called")));
    }
}
