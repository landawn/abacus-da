/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.SqlDialect;
import com.landawn.abacus.query.SqlDialect.SqlPolicy;
import com.landawn.abacus.util.NamingPolicy;

/**
 * {@link CqlBuilder}: a CQL product name that also contains a relational product's name is accepted and must render plain
 * CQL, and a raw fragment appended after one that ended inside a {@code //} line comment must not be swallowed by it.
 */
public class CqlBuilderFix20261208Test {

    /** Accepted CQL product names that also match one of the relational products the parent builder renders a SQL flavour for. */
    private static final List<String> CQL_NAMES_CONTAINING_A_RELATIONAL_NAME = List.of("ScyllaDB-mysql", "AstraDB2", "Cassandra on SQL Server",
            "mysql-cassandra-bridge", "cassandra-db2-compat", "keyspaces-mysql-proxy", "Amazon Keyspaces (oracle)", "ScyllaDB5.oracle",
            "Scylla MariaDB gateway", "Cassandra-SQLServer", "cassandra postgres fdw", "Astra sqlite cache", "ScyllaDB-h2c", "AstraDB/H2");

    private static final char BACKSLASH = (char) 92;

    /** Every statement kind, built by {@code dsl}; values are inlined under RAW_SQL, so the literals are part of the text. */
    private static Map<String, Function<CqlBuilder.Dsl, SP>> statements() {
        final Map<String, Function<CqlBuilder.Dsl, SP>> statements = new LinkedHashMap<>();
        final Map<String, Object> props = new LinkedHashMap<>();
        props.put("firstName", "x" + BACKSLASH + "y");
        props.put("flag", true);

        statements.put("select alias + limit", dsl -> dsl.select("firstName", "lastName").from("account").where(Filters.eq("flag", true)).limit(5).build());
        statements.put("select boolean literal", dsl -> dsl.select("firstName").from("account").where(Filters.eq("flag", false)).build());
        statements.put("select backslash literal", dsl -> dsl.select("firstName").from("account").where(Filters.eq("lastName", "x" + BACKSLASH + "y")).build());
        statements.put("select raw where with a list",
                dsl -> dsl.select("firstName").from("account").where("a IN [1, 2] AND lastName = 'it''s'").limit(1).build());
        statements.put("select order by + limit",
                dsl -> dsl.select("firstName").from("account").where(Filters.eq("id", 1)).orderBy("lastName").limit(3).build());
        statements.put("select trailing // comment", dsl -> dsl.select("firstName").from("account").append("// c").build());
        statements.put("insert columns", dsl -> dsl.insert("firstName", "flag").into("account").build());
        statements.put("insert map", dsl -> dsl.insert(props).into("account").build());
        statements.put("update", dsl -> dsl.update("account").set(props).where(Filters.eq("id", 1)).build());
        statements.put("delete", dsl -> dsl.deleteFrom("account").where(Filters.and(Filters.eq("id", 1), Filters.eq("flag", true))).build());

        return statements;
    }

    @Test
    public void cqlProductNameContainingARelationalNameRendersTheCqlOfADialectNamingNoProduct() {
        for (final SqlPolicy sqlPolicy : List.of(SqlPolicy.RAW_SQL, SqlPolicy.PARAMETERIZED_SQL, SqlPolicy.NAMED_SQL)) {
            final SqlDialect unnamed = SqlDialect.builder().namingPolicy(NamingPolicy.SNAKE_CASE).sqlPolicy(sqlPolicy).build();
            final CqlBuilder.Dsl plain = CqlBuilder.Dsl.forDialect(unnamed);

            for (final String name : CQL_NAMES_CONTAINING_A_RELATIONAL_NAME) {
                final CqlBuilder.Dsl dsl = CqlBuilder.Dsl.forDialect(unnamed.toBuilder().productInfo(SqlDialect.ProductInfo.of(name, "1.0")).build());

                for (final Map.Entry<String, Function<CqlBuilder.Dsl, SP>> statement : statements().entrySet()) {
                    final String label = name + " / " + sqlPolicy + " / " + statement.getKey();
                    final SP expected = statement.getValue().apply(plain);
                    final SP actual = statement.getValue().apply(dsl);

                    assertEquals(expected.query(), actual.query(), label);
                    assertEquals(expected.parameters(), actual.parameters(), label);
                }
            }
        }
    }

    /** The plain CQL itself, so the comparison above is not one relational rendering against another. */
    @Test
    public void cqlProductNameContainingARelationalNameRendersCqlAliasesLimitAndLiterals() {
        for (final String name : CQL_NAMES_CONTAINING_A_RELATIONAL_NAME) {
            final SqlDialect.ProductInfo productInfo = SqlDialect.ProductInfo.of(name);
            final CqlBuilder.Dsl raw = CqlBuilder.Dsl
                    .forDialect(SqlDialect.builder().namingPolicy(NamingPolicy.SNAKE_CASE).sqlPolicy(SqlPolicy.RAW_SQL).productInfo(productInfo).build());
            final CqlBuilder.Dsl parameterized = new CqlBuilder.Dsl(
                    SqlDialect.builder().namingPolicy(NamingPolicy.SNAKE_CASE).sqlPolicy(SqlPolicy.PARAMETERIZED_SQL).productInfo(productInfo).build());

            assertEquals("SELECT first_name AS \"firstName\", last_name AS \"lastName\" FROM account WHERE flag = true LIMIT 5",
                    raw.select("firstName", "lastName").from("account").where(Filters.eq("flag", true)).limit(5).build().query(), name);
            assertEquals("SELECT first_name AS \"firstName\" FROM account WHERE last_name = 'x" + BACKSLASH + "y'",
                    raw.select("firstName").from("account").where(Filters.eq("lastName", "x" + BACKSLASH + "y")).build().query(), name);
            assertEquals("SELECT first_name AS \"firstName\" FROM account // c\n", raw.select("firstName").from("account").append("// c").build().query(),
                    name);
            assertEquals("UPDATE account SET flag = false WHERE id = 1",
                    raw.update("account").set(Map.of("flag", false)).where(Filters.eq("id", 1)).build().query(), name);
            assertEquals("SELECT first_name AS \"firstName\" FROM account WHERE id = ? LIMIT 5",
                    parameterized.select("firstName").from("account").where(Filters.eq("id", 1)).limit(5).build().query(), name);
            assertEquals("INSERT INTO account (first_name, flag) VALUES (?, ?)", parameterized.insert("firstName", "flag").into("account").build().query(),
                    name);
            assertEquals("DELETE FROM account WHERE id = ?", parameterized.deleteFrom("account").where(Filters.eq("id", 1)).build().query(), name);
        }
    }

    /** What a builder reports as its dialect: the caller's own, except that the product info of such a name is left out. */
    @Test
    public void builderOfACqlProductNameContainingARelationalNameReportsItsDialectWithoutTheProductInfo() {
        final SqlDialect collidingName = SqlDialect.builder()
                .namingPolicy(NamingPolicy.CAMEL_CASE)
                .sqlPolicy(SqlPolicy.NAMED_SQL)
                .identifierQuote(SqlDialect.IdentifierQuote.DOUBLE_QUOTE)
                .productInfo(SqlDialect.ProductInfo.of("ScyllaDB-mysql", "5.4"))
                .build();
        final SqlDialect cqlName = collidingName.toBuilder().productInfo(SqlDialect.ProductInfo.of("ScyllaDB", "5.4")).build();
        final SqlDialect unnamed = collidingName.toBuilder().productInfo(null).build();

        final CqlBuilder.Dsl collidingDsl = CqlBuilder.Dsl.forDialect(collidingName);
        final CqlBuilder fromDsl = collidingDsl.select("firstName").from("account");
        final CqlBuilder fromConstructor = new CqlBuilder(collidingName) {
        };
        final CqlBuilder ofCqlName = CqlBuilder.Dsl.forDialect(cqlName).select("firstName").from("account");

        try {
            // The Dsl stays bound to the caller's dialect.
            assertSame(collidingName, collidingDsl.sqlDialect);
            assertEquals(unnamed, fromDsl.sqlDialect());
            assertNull(fromDsl.sqlDialect().productInfo());
            assertEquals(unnamed, fromConstructor.sqlDialect());
            assertSame(cqlName, ofCqlName.sqlDialect());
        } finally {
            fromDsl.build();
            ofCqlName.build();

            try {
                fromConstructor.build();
            } catch (final RuntimeException e) {
                // No statement was started on it; build() releases the builder all the same.
            }
        }
    }

    @Test
    public void relationalProductNamesAndBacktickQuotingAreStillRejected() {
        for (final String name : List.of("MySQL", "MariaDB", "PostgreSQL", "Microsoft SQL Server", "Oracle Database 19c", "DB2", "H2", "SQLite", "Pastrami-H2",
                "Astral-MySQL", "NotCassandra Oracle")) {
            final SqlDialect dialect = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of(name)).build();

            assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(dialect), name);
            assertThrows(IllegalArgumentException.class, () -> new CqlBuilder.Dsl(dialect), name);
            assertThrows(IllegalArgumentException.class, () -> new CqlBuilder(dialect) {
            }, name);
        }

        // Backtick quoting is rejected whatever the product name, also for one that is accepted without it.
        for (final String name : List.of("ScyllaDB", "ScyllaDB-mysql", "mysql-cassandra-bridge")) {
            final SqlDialect dialect = SqlDialect.builder()
                    .productInfo(SqlDialect.ProductInfo.of(name))
                    .identifierQuote(SqlDialect.IdentifierQuote.BACKTICK)
                    .build();

            assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(dialect), name);
            assertThrows(IllegalArgumentException.class, () -> new CqlBuilder(dialect) {
            }, name);
            assertNotNull(CqlBuilder.Dsl.forDialect(dialect.toBuilder().identifierQuote(null).build()), name);
        }
    }

    @Test
    public void fragmentAppendedAfterATrailingSlashSlashCommentStartsOnANewLine() {
        assertEquals("SELECT a FROM t // c\n LIMIT 5", PSC.select("a").from("t").append("// c").append("LIMIT 5").build().query());
        assertEquals("SELECT a FROM t // c\n LIMIT 5", PSC.select("a").from("t").append(" // c").append(" LIMIT 5").build().query());
        assertEquals("SELECT a FROM t // c\n ALLOW FILTERING",
                PSC.select("a").from("t").appendIf(true, "// c").appendIf(true, "ALLOW FILTERING").build().query());
        assertEquals("SELECT a FROM t // c\n LIMIT 5", PSC.select("a").from("t").appendIfOrElse(true, "// c", "x").append("LIMIT 5").build().query());
        assertEquals("SELECT a FROM t // c\n LIMIT 5",
                PSC.select("a").from("t").appendIfOrElse(false, "x", "// c").appendIfOrElse(true, "LIMIT 5", "y").build().query());
        assertEquals("SELECT a FROM t // a\n // b\n LIMIT 1", PSC.select("a").from("t").append("// a").append("// b").append("LIMIT 1").build().query());
        assertEquals("SELECT a FROM t WHERE b = ? // c\n ALLOW FILTERING",
                PSC.select("a").from("t").where(Filters.eq("b", 1)).append("// c").append("ALLOW FILTERING").build().query());
        assertEquals("UPDATE t SET a = ? WHERE id = ? // c\n IF EXISTS",
                PSC.update("t").set("a").where(Filters.eq("id", 1)).append("// c").append("IF EXISTS").build().query());
        assertEquals("DELETE FROM t WHERE id = ? // c\n IF EXISTS",
                PSC.deleteFrom("t").where(Filters.eq("id", 1)).appendIf(true, "// c").appendIf(true, "IF EXISTS").build().query());
        // The same text the parent builder gives a '--' comment.
        assertEquals("SELECT a FROM t -- c\n LIMIT 5", PSC.select("a").from("t").append("-- c").append("LIMIT 5").build().query());
    }

    /**
     * What is not a trailing {@code //} comment gets no line break; a statement ending in one ends with the line break a CQL line
     * comment needs (the server rejects a statement that ends inside the comment).
     */
    @Test
    public void appendAddsNoLineBreakWhereNoneIsNeeded() {
        assertEquals("SELECT a FROM t // c\n", PSC.select("a").from("t").append("// c").build().query());
        assertEquals("SELECT a FROM t // c\n LIMIT 1", PSC.select("a").from("t").append("// c\n").append("LIMIT 1").build().query());
        assertEquals("SELECT a FROM t // c\r LIMIT 1", PSC.select("a").from("t").append("// c\r").append("LIMIT 1").build().query());
        assertEquals("SELECT a FROM t WHERE u = 'http://x' LIMIT 1",
                PSC.select("a").from("t").append("WHERE u = 'http://x'").append("LIMIT 1").build().query());
        assertEquals("SELECT a FROM t WHERE u = $$a // b$$ LIMIT 1",
                PSC.select("a").from("t").append("WHERE u = $$a // b$$").append("LIMIT 1").build().query());
        assertEquals("SELECT a FROM t /* // c */ LIMIT 1", PSC.select("a").from("t").append("/* // c */").append("LIMIT 1").build().query());
        assertEquals("SELECT a FROM t WHERE b = 1 ALLOW FILTERING", PSC.select("a").from("t").append("WHERE b = 1").append("ALLOW FILTERING").build().query());
        // A clause method after the comment starts after the line break, which is written exactly once.
        assertEquals("SELECT a FROM t // c\n LIMIT 5", PSC.select("a").from("t").append("// c").limit(5).build().query());
        assertEquals("SELECT a FROM t // c\n // d\n LIMIT 5", PSC.select("a").from("t").append("// c").append("// d").limit(5).build().query());
    }

    /** A fragment rejected after a trailing {@code //} comment leaves the builder as it was: no second line break stays behind. */
    @Test
    public void rejectedFragmentAfterATrailingSlashSlashCommentLeavesTheBuilderUnchanged() {
        for (final String rejected : List.of("LIMIT 5;", "WHERE a = 'x", "/* open", " ", "")) {
            final CqlBuilder builder = PSC.select("a").from("t").append("// c");

            try {
                assertThrows(IllegalArgumentException.class, () -> builder.append(rejected), rejected);
                assertThrows(IllegalArgumentException.class, () -> builder.appendIf(true, rejected), rejected);
            } finally {
                assertEquals("SELECT a FROM t // c\n", builder.build().query(), rejected);
            }
        }

        final CqlBuilder builder = PSC.select("a").from("t").append("// c");
        assertThrows(IllegalArgumentException.class, () -> builder.append((String) null));
        assertThrows(IllegalArgumentException.class, () -> builder.append("LIMIT 5;"));
        // The builder is still usable, and the next accepted fragment starts on a new line.
        assertEquals("SELECT a FROM t // c\n LIMIT 5", builder.append("LIMIT 5").build().query());
    }
}
