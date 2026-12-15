/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.ReadOnly;
import com.landawn.abacus.annotation.Transient;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.SqlDialect;
import com.landawn.abacus.query.condition.SqlExpression;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.Tuple;

/**
 * Regression tests for the 2026-11-18 review of {@link CqlBuilder} and {@link ParsedCql}.
 */
public class CqlReview20261118Test {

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

    /** Every property is {@code @ReadOnly} or {@code @Transient}: no insertable property at all. */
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

    /** An {@code @Entity} Map subclass: its columns are its entries; its only getter is {@code isEmpty()}. */
    @Entity(name = "map_entity")
    public static class MapEntity extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    /** Property name is {@code URL} (field {@code URL}, accessor {@code getURL()}); the test puts its key into the registry as {@code "url"}. */
    public static class UpperUrlFieldEntity {
        private String URL;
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

    private static String squash(final String cql) {
        return cql.replaceAll("\\s+", " ").trim();
    }

    // Before the fix: the USING clause was appended straight after a trailing '//' line comment, which swallowed it
    // ("INSERT INTO t (a) VALUES (?) // c USING TTL 5"), so Cassandra silently ignored the TTL/TIMESTAMP.
    @Test
    public void test_usingOptionAfterTrailingSlashSlashCommentStartsOnNewLine() {
        assertAll(() -> assertEquals("INSERT INTO t (a) VALUES (?) // c\n USING TTL 5", PSC.insert("a").into("t").append(" // c").usingTTL(5).build().query()),
                // usingTimestamp(long) takes epoch milliseconds and renders CQL microseconds
                () -> assertEquals("INSERT INTO t (a) VALUES (?) // c\n USING TIMESTAMP 5000",
                        PSC.insert("a").into("t").append(" // c").usingTimestamp(5).build().query()),
                () -> assertEquals("DELETE FROM t // c\n USING TIMESTAMP 5000", PSC.deleteFrom("t").append(" // c").usingTimestamp(5).build().query()),
                // a second USING option after a first one is joined with AND, also on a new line
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 5 // c\n AND TIMESTAMP 7000",
                        PSC.insert("a").into("t").usingTTL(5).append(" // c").usingTimestamp(7).build().query()),
                // An intermediate version of this fix: the line-broken first USING ("\nUSING") was not found by the " USING " lookup, so the second
                // option emitted a second, invalid "USING TIMESTAMP" instead of joining with AND
                () -> assertEquals("INSERT INTO t (a) VALUES (?) // c\n USING TTL 5 AND TIMESTAMP 7000",
                        PSC.insert("a").into("t").append(" // c").usingTTL(5).usingTimestamp(7).build().query()),
                // the line break after the comment comes first; IF NOT EXISTS and the USING that follows it are not inside it
                () -> assertEquals("INSERT INTO t (a) VALUES (?) // c\n IF NOT EXISTS USING TTL 5",
                        PSC.insert("a").into("t").append(" // c").ifNotExists().usingTTL(5).build().query()),
                // a '--' comment is broken by the parent's append already: unchanged
                () -> assertEquals("INSERT INTO t (a) VALUES (?) -- c\n USING TTL 5", PSC.insert("a").into("t").append(" -- c").usingTTL(5).build().query()));
    }

    // Batch INSERT inserts the option before each row's ';', ahead of the trailing comment, so it is never swallowed; the comment
    // itself ends with the line break a CQL line comment needs.
    @Test
    public void test_batchInsertUsingOptionStaysAheadOfTrailingSlashSlashComment() {
        final String cql = PSC.batchInsert(List.of(Map.of("a", 1), Map.of("a", 2))).into("t").append(" // c").usingTTL(5).build().query();

        assertEquals("BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TTL 5; INSERT INTO t (a) VALUES (?) USING TTL 5; APPLY BATCH // c\n", cql);
    }

    // An intermediate version of this change: any product whose name lacked "cassandra" was rejected, so CQL-compatible ScyllaDB / Amazon Keyspaces /
    // DataStax Astra dialects (accepted by the earlier code) threw IllegalArgumentException. The earlier code accepted MySQL too.
    @Test
    public void test_dialectValidationRejectsOnlyRelationalSqlProducts() {
        final SqlDialect scylla = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of("ScyllaDB", "5.4")).build();
        final SqlDialect keyspaces = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of("Amazon Keyspaces", "1.0")).build();
        final SqlDialect astra = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of("DataStax Astra DB", "1.0")).build();
        final SqlDialect mysql = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of("MySQL", "8.0")).build();
        final SqlDialect postgres = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of("PostgreSQL", "16")).build();

        assertAll(() -> assertEquals("SELECT id FROM t", CqlBuilder.Dsl.forDialect(scylla).select("id").from("t").build().query()),
                () -> assertEquals("SELECT id FROM t", new CqlBuilder.Dsl(keyspaces).select("id").from("t").build().query()),
                () -> assertEquals("SELECT id FROM t", CqlBuilder.Dsl.forDialect(astra).select("id").from("t").build().query()),
                () -> assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(mysql)),
                () -> assertThrows(IllegalArgumentException.class, () -> new CqlBuilder.Dsl(mysql)),
                () -> assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(postgres)));
    }

    // Before the fix: the key registered as "url" did not match the property "URL", so the key column stayed in the SET / DELETE list
    // ("UPDATE ... SET url = ?, label = ? WHERE url = ?"). The key is put into the registry as "url" directly: registerKeys(["url"])
    // stored that spelling with abacus-common before 8.3.5 and stores the property name "URL" now.
    @Test
    public void test_registeredKeyIsCanonicalisedToTheUpperCaseFieldProperty() {
        try {
            CassandraExecutorBase.entityKeyNamesMap.put(UpperUrlFieldEntity.class, Tuple.of(ImmutableList.of("url"), ImmutableSet.of("url")));

            assertAll(() -> assertEquals(List.of("url", "URL"), CassandraExecutorBase.canonicalKeyPropNames(UpperUrlFieldEntity.class)),
                    () -> assertEquals("UPDATE upper_url_field_entity SET label = ? WHERE url = ?",
                            PSC.update(UpperUrlFieldEntity.class).where(Filters.eq("url", "u1")).build().query()),
                    () -> assertEquals("DELETE label FROM t WHERE url = ?",
                            PSC.delete(UpperUrlFieldEntity.class).from("t").where(Filters.eq("url", "u1")).build().query()));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(UpperUrlFieldEntity.class);
        }
    }

    // Before the fix: IllegalStateException "Column names must be set by insert() before calling into()", blaming a call the caller never made.
    @Test
    public void test_insertIntoWithEveryPropertyExcludedThrowsIllegalArgument() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> PSC.insertInto(AllExcludedEntity.class, Set.of("id", "firstName", "email")));

        assertTrue(e.getMessage().contains(AllExcludedEntity.class.getName()), e.getMessage());
    }

    // Before the fix: a '//' comment in a where(String) or Filters.expr(...) expression was kept and swallowed the clause that followed it.
    @Test
    public void test_slashSlashCommentIsStrippedFromStringConditionsAndExpressions() {
        assertAll(
                () -> assertEquals("SELECT id FROM t WHERE a = 1 AND b = 2",
                        squash(PSC.select("id").from("t").where("a = 1 // c\n AND b = 2").build().query())),
                () -> assertEquals("SELECT id FROM t WHERE a = 1 ALLOW FILTERING",
                        squash(PSC.select("id").from("t").where("a = 1 // c").allowFiltering().build().query())),
                () -> assertEquals("SELECT id FROM t WHERE a = 1 AND b = ?",
                        squash(PSC.select("id").from("t").where(Filters.and(Filters.expr("a = 1 // c"), Filters.eq("b", 1))).build().query())),
                () -> assertEquals("SELECT id FROM t WHERE a = 1 LIMIT 1",
                        squash(PSC.select("id").from("t").where(Filters.expr("a = 1 // c")).limit(1).build().query())),
                () -> assertEquals("UPDATE t SET a = ? WHERE id = ? IF a = 1 AND b = ?",
                        squash(PSC.update("t")
                                .set("a")
                                .where(Filters.eq("id", 1))
                                .onlyIf(Filters.and(Filters.expr("a = 1 // c"), Filters.eq("b", 1)))
                                .build()
                                .query())),
                () -> assertEquals("UPDATE t SET a = ? WHERE id = 1 IF b = ?",
                        squash(PSC.update("t").set("a").where("id = 1 // c").onlyIf(Filters.eq("b", 1)).build().query())),
                () -> assertEquals("UPDATE t SET a = ? WHERE id = ? IF b = 1",
                        squash(PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf("b = 1 // c").build().query())),
                () -> assertEquals("UPDATE t USING TTL 3 SET a = ? WHERE id = ? IF b = 1",
                        squash(PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf("b = 1 // c").usingTTL(3).build().query())),
                // '//' inside a literal or quoted identifier is not a comment
                () -> assertEquals("SELECT id FROM t WHERE url = 'http://x' AND \"col//x\" = 1",
                        PSC.select("id").from("t").where("url = 'http://x' AND \"col//x\" = 1").build().query()));
    }

    // Before the fix: a '//' (or '/*', '*/') in an insert/delete/orderBy/groupBy/SET column or a select alias was emitted verbatim and
    // commented out the rest of the statement.
    @Test
    public void test_cqlCommentTokensAreRejectedInColumnsAndAliases() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.insert("a//b").into("t").build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.delete("a//b").from("t").where(Filters.eq("id", 1)).build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").orderBy("id // c").build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").groupBy("id // c").limit(1).build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select(Map.of("a", "x//y")).from("t").build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a = a + 1 // c").where(Filters.eq("id", 1)).build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a*/2").from("t").build()));
    }

    // The earlier code sent ":`x`" as a plain '?' named "`x`", a name no Map key or property matches; once backticks were masked, the bare
    // ':' failed with "Invalid named parameter: :. Parameter name cannot be empty.", which hid the real cause.
    @Test
    public void test_backtickQuotedNamedParameterReportsUnsupportedBacktickQuoting() {
        for (final String cql : List.of("SELECT * FROM t WHERE a = :`x`", "SELECT * FROM t WHERE a = :`x` AND b = 1",
                "UPDATE t SET m = m + {1 + :`x`} WHERE id = 1")) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(cql));

            assertTrue(e.getMessage().contains("Backtick-quoted parameter names are not supported"), cql + " -> " + e.getMessage());
        }

        // a bare ':' with no name keeps the empty-name message
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :"));
        assertTrue(e.getMessage().contains("Parameter name cannot be empty"), e.getMessage());
        assertFalse(e.getMessage().contains("Backtick"), e.getMessage());
    }

    private static final List<Supplier<CqlBuilder>> USING_OPTION_TARGETS = List.of( //
            () -> PSC.insert("a").into("t"), //
            () -> PSC.batchInsert(List.of(Map.of("a", 1), Map.of("a", 2))).into("t"), //
            () -> PSC.update("t").set("a").where(Filters.eq("id", 1)), //
            () -> PSC.update("t").set("a"), //
            () -> PSC.update(AllExcludedEntity.class)); // implicit SET list still pending

    private static final List<String> UNCLOSED_BLOCK_COMMENT_VALUES = List.of("5 /* x", "/*5", "5 /* a */ /* b", "5 -- a\n/* b", "'*/' /* x");

    // Before the fix: an unclosed '/*' in the value was spliced in verbatim and commented out everything after it (the SET/WHERE
    // tail of an UPDATE, the later rows and "APPLY BATCH" of a batch). It can't be repaired, so it is now rejected.
    @Test
    public void test_usingOptionStringRejectsUnclosedBlockComment() {
        final List<Supplier<CqlBuilder>> timestampTargets = new ArrayList<>(USING_OPTION_TARGETS);
        timestampTargets.add(() -> PSC.deleteFrom("t").where(Filters.eq("id", 1)));
        timestampTargets.add(() -> PSC.deleteFrom("t"));

        for (final String value : UNCLOSED_BLOCK_COMMENT_VALUES) {
            for (final Supplier<CqlBuilder> target : USING_OPTION_TARGETS) {
                final CqlBuilder builder = target.get();
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> builder.usingTTL(value), value);

                assertTrue(e.getMessage().contains("unclosed CQL block comment"), e.getMessage());
                // nothing was rendered and the option is not marked as specified: the builder is still usable
                assertFalse(builder.usingTTL(5).build().query().contains("/*"), value);
            }

            for (final Supplier<CqlBuilder> target : timestampTargets) {
                final CqlBuilder builder = target.get();
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> builder.usingTimestamp(value), value);

                assertTrue(e.getMessage().contains("unclosed CQL block comment"), e.getMessage());
                assertFalse(builder.usingTimestampMicros(7).build().query().contains("/*"), value);
            }
        }

        // '/*' inside a quoted or dollar-quoted literal is not a comment: rendered as given
        assertEquals("INSERT INTO t (a) VALUES (?) USING TTL '/*' AND TIMESTAMP $$/*$$",
                PSC.insert("a").into("t").usingTTL("'/*'").usingTimestamp("$$/*$$").build().query());
    }

    // Before the fix: an unclosed quote was spliced in verbatim; it swallows the rest of the statement on the server, and in a batch
    // the per-row scan skipped the later rows' ';', so the next option was added to the last row only.
    @Test
    public void test_usingOptionStringRejectsUnclosedQuotes() {
        final List<String[]> cases = List.of(new String[] { "5 'x", "string literal" }, new String[] { "'a''", "string literal" },
                new String[] { "5 \"x", "quoted identifier" }, new String[] { "5 $$x", "dollar-quoted string" },
                new String[] { "$$a$$ $$b", "dollar-quoted string" });

        for (final String[] c : cases) {
            for (final Supplier<CqlBuilder> target : USING_OPTION_TARGETS) {
                final CqlBuilder builder = target.get();
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> builder.usingTimestamp(c[0]), c[0]);

                assertTrue(e.getMessage().contains("unclosed CQL " + c[1]), e.getMessage());
                assertFalse(builder.usingTTL(5).build().query().contains(c[0]), c[0]);

                assertThrows(IllegalArgumentException.class, () -> target.get().usingTTL(c[0]), c[0]);
            }
        }

        // the batch probe: both options must reach every row, so the open quote is rejected instead
        assertThrows(IllegalArgumentException.class,
                () -> PSC.batchInsert(List.of(Map.of("a", 1), Map.of("a", 2))).into("t").usingTimestamp("5 'x").usingTTL(60).build().query());
        assertThrows(IllegalArgumentException.class,
                () -> PSC.batchInsert(List.of(Map.of("a", 1), Map.of("a", 2))).into("t").usingTimestamp("5 $$x").usingTTL(60).build().query());

        // closed quotes (including a doubled quote inside) are rendered as given, and both options reach every row
        assertEquals(
                "BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TIMESTAMP 'a''b' AND TTL $$x;y$$;"
                        + " INSERT INTO t (a) VALUES (?) USING TIMESTAMP 'a''b' AND TTL $$x;y$$; APPLY BATCH",
                PSC.batchInsert(List.of(Map.of("a", 1), Map.of("a", 2))).into("t").usingTimestamp("'a''b'").usingTTL("$$x;y$$").build().query());
        assertEquals("INSERT INTO t (a) VALUES (?) USING TTL \"q\"\"x\"", PSC.insert("a").into("t").usingTTL("\"q\"\"x\"").build().query());
    }

    // Before the fix: "86400 // one day" commented out the rest of the batch: the second row, its options and "APPLY BATCH".
    @Test
    public void test_usingOptionStringBatchInsertEndsTheLineAfterUnterminatedLineComment() {
        assertEquals(
                "BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TTL 86400 // one day\n AND TIMESTAMP ?;"
                        + " INSERT INTO t (a) VALUES (?) USING TTL 86400 // one day\n AND TIMESTAMP ?; APPLY BATCH",
                PSC.batchInsert(List.of(Map.of("a", 1), Map.of("a", 2))).into("t").usingTTL("86400 // one day").usingTimestamp("?").build().query());
        assertEquals("BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TIMESTAMP 1 -- ts\n; INSERT INTO t (a) VALUES (?) USING TIMESTAMP 1 -- ts\n; APPLY BATCH",
                PSC.batchInsert(List.of(Map.of("a", 1), Map.of("a", 2))).into("t").usingTimestamp("1 -- ts").build().query());
    }

    // Before the fix: the comment swallowed the UPDATE's "SET ... WHERE ...", DELETE's "WHERE ..." and the next option's "AND ...".
    @Test
    public void test_usingOptionStringEndsTheLineAfterUnterminatedLineCommentInEveryStatementKind() {
        assertAll(
                () -> assertEquals("UPDATE t USING TTL 5 // x\n SET a = ? WHERE id = ?",
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).usingTTL("5 // x").build().query()),
                () -> assertEquals("UPDATE t USING TIMESTAMP 5 -- x\n AND TTL 6 SET a = ? WHERE id = ?",
                        PSC.update("t").set("a").usingTimestamp("5 -- x").usingTTL(6).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE t USING TTL 5 -- x\n SET a = ? WHERE id = ? IF b = ?",
                        PSC.update("t").set("a").usingTTL("5 -- x").where(Filters.eq("id", 1)).onlyIf(Filters.eq("b", 2)).build().query()),
                () -> assertTrue(PSC.update(AllExcludedEntity.class)
                        .usingTTL("5 // x")
                        .where(Filters.eq("id", 1))
                        .build()
                        .query()
                        .matches("UPDATE \\w+ USING TTL 5 // x\n SET first_name = \\?, email = \\? WHERE id = \\?")),
                () -> assertEquals("DELETE FROM t USING TIMESTAMP 5 -- x\n WHERE id = ?",
                        PSC.deleteFrom("t").where(Filters.eq("id", 1)).usingTimestamp("5 -- x").build().query()),
                () -> assertEquals("DELETE FROM t USING TIMESTAMP 5 // x\n WHERE id = ?",
                        PSC.deleteFrom("t").usingTimestamp("5 // x").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TIMESTAMP 5 // tail\n AND TTL 60",
                        PSC.insert("a").into("t").usingTimestamp("5 // tail").usingTTL(60).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) IF NOT EXISTS USING TTL 5 -- x\n",
                        PSC.insert("a").into("t").usingTTL("5 -- x").ifNotExists().build().query()),
                // the builder itself ends in '//': one line break before USING, one after the value, never two in a row
                () -> assertEquals("INSERT INTO t (a) VALUES (?) // c\n USING TTL 5 // x\n AND TIMESTAMP 7000",
                        PSC.insert("a").into("t").append(" // c").usingTTL("5 // x").usingTimestamp(7L).build().query()));
    }

    @Test
    public void test_usingOptionStringClosedOrTerminatedCommentsAndQuotedTokensRenderedAsGiven() {
        assertAll(
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 5 /* x */ AND TIMESTAMP 7000",
                        PSC.insert("a").into("t").usingTTL("5 /* x */").usingTimestamp(7L).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 5 // x\n AND TIMESTAMP 7000",
                        PSC.insert("a").into("t").usingTTL("5 // x\n").usingTimestamp(7L).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 5 -- x\r\n", PSC.insert("a").into("t").usingTTL("5 -- x\r\n").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 'a//b' AND TIMESTAMP $$--$$",
                        PSC.insert("a").into("t").usingTTL("'a//b'").usingTimestamp("$$--$$").build().query()),
                () -> assertEquals("UPDATE t USING TTL 5 /* x */ SET a = ? WHERE id = ?",
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).usingTTL("5 /* x */").build().query()));
    }

    private static final List<String> UNCLOSED_QUOTE_EXPRS = List.of("b = 'x", "b = 'it''", "\"b = 1", "b = $$x", "b = $$a$$ AND c = $$x");

    // Before the fix: the open quote was emitted verbatim and swallowed the clauses rendered after it, e.g.
    // "UPDATE t SET a = ? WHERE b = 'x IF c = ?" or "DELETE FROM t WHERE id = ? IF b = 'x" followed by nothing parseable.
    @Test
    public void test_onlyIfStringRejectsUnclosedQuote() {
        for (final String expr : UNCLOSED_QUOTE_EXPRS) {
            final CqlBuilder update = PSC.update("t").set("a").where(Filters.eq("id", 1));
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> update.onlyIf(expr), expr);
            assertTrue(e.getMessage().contains("unclosed CQL"), e.getMessage());
            // the builder is unchanged: no dangling " IF " and a retry works
            assertEquals("UPDATE t SET a = ? WHERE id = ? IF c = ?", update.onlyIf(Filters.eq("c", 2)).build().query());

            final CqlBuilder delete = PSC.deleteFrom("t").where(Filters.eq("id", 1));
            assertThrows(IllegalArgumentException.class, () -> delete.onlyIf(expr), expr);
            assertEquals("DELETE FROM t WHERE id = ? IF EXISTS", delete.ifExists().build().query());

            // Filters.expr(...) inside onlyIf(Condition) goes through the same path
            assertThrows(IllegalArgumentException.class,
                    () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf(Filters.and(Filters.expr(expr), Filters.eq("c", 2))), expr);
        }
    }

    @Test
    public void test_whereStringAndExprRejectUnclosedQuote() {
        for (final String expr : UNCLOSED_QUOTE_EXPRS) {
            assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a").where(expr).onlyIf(Filters.eq("c", 2)).build(), expr);
            assertThrows(IllegalArgumentException.class, () -> PSC.deleteFrom("t").where(expr).ifExists().build(), expr);
            assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").where(expr).limit(1).build(), expr);
            assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").where(Filters.and(Filters.expr(expr), Filters.eq("c", 1))).build(),
                    expr);
        }
    }

    // Before the fix: insert(Map) rendered "VALUES ('open, ?) IF NOT EXISTS" and set(Map) "SET a = 'open WHERE id = ?": the open
    // quote of a SqlExpression value swallowed the rest of the statement (and the later rows of a batch).
    @Test
    public void test_sqlExpressionValuesWithUnclosedQuoteRejected() {
        final SqlExpression open = SqlExpression.of("'open");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(Map.of("a", open)).into("t").ifNotExists().build()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.batchInsert(List.of(Map.of("a", open), Map.of("a", SqlExpression.of("1")))).into("t").build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(Map.of("a", open)).where(Filters.eq("id", 1)).build()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.update("t").set(Map.of("a", SqlExpression.of("$$x"))).where(Filters.eq("id", 1)).build()),
                // closed quotes are rendered as given
                () -> assertEquals("UPDATE t SET a = 'o''k' WHERE id = ?",
                        PSC.update("t").set(Map.of("a", SqlExpression.of("'o''k'"))).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES ($$x$$) IF NOT EXISTS",
                        PSC.insert(Map.of("a", SqlExpression.of("$$x$$"))).into("t").ifNotExists().build().query()));
    }

    // Before the fix: the first where(...) was accepted; here the rejected one must leave no trace, so a retry is not refused with
    // "'WHERE' has already been set".
    @Test
    public void test_rejectedWhereStringCanBeRetried() {
        final CqlBuilder update = PSC.update("t").set("a");
        assertThrows(IllegalArgumentException.class, () -> update.where("b = 'x"));
        assertEquals("UPDATE t SET a = ? WHERE id = ?", update.where(Filters.eq("id", 1)).build().query());

        final CqlBuilder select = PSC.select("id").from("t");
        assertThrows(IllegalArgumentException.class, () -> select.where(Filters.and(Filters.expr("b = $$x"), Filters.eq("c", 1))));
        assertEquals("SELECT id FROM t WHERE b = 1 LIMIT 1", select.where("b = 1").limit(1).build().query());
    }

    // Before the fix: "ORDER BY a 'x LIMIT 1" / "GROUP BY a 'x LIMIT 1": the open quote of a column expression swallowed the
    // clauses the builder rendered after it.
    @Test
    public void test_orderByAndGroupByRejectUnclosedQuote() {
        for (final String column : List.of("a 'x", "\"a", "a $$x")) {
            assertThrows(IllegalArgumentException.class,
                    () -> PSC.select("id").from("t").where(Filters.eq("k", 1)).orderBy(column).limit(1).allowFiltering().build(), column);
            assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").groupBy(column).limit(1).build(), column);
        }

        // closed quoted identifiers keep rendering unchanged
        assertEquals("SELECT id FROM t WHERE k = ? ORDER BY \"A\" DESC LIMIT 1",
                PSC.select("id").from("t").where(Filters.eq("k", 1)).orderBy("\"A\" DESC").limit(1).build().query());
    }

    // Comments and closed quotes in raw expressions keep their existing rendering (comments stripped, quotes verbatim).
    // An unclosed block comment is rejected since the 2026-11-20 round (see CqlReview20261120Test).
    @Test
    public void test_rawExpressionCommentsAndClosedQuotesUnchanged() {
        assertAll(
                () -> assertEquals("UPDATE t USING TTL 3 SET a = ? WHERE id = ? IF b = 1",
                        squash(PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf("b = 1 -- c").usingTTL(3).build().query())),
                () -> assertEquals("DELETE FROM t WHERE id = ? IF b = 1",
                        squash(PSC.deleteFrom("t").where(Filters.eq("id", 1)).onlyIf("b = 1 /* c */").build().query())),
                () -> assertEquals("UPDATE t SET a = ? WHERE b = 1 IF c = ?",
                        squash(PSC.update("t").set("a").where("b = 1 /* 'x */").onlyIf(Filters.eq("c", 2)).build().query())),
                () -> assertEquals("UPDATE t SET a = ? WHERE id = ? IF b = 'a--b' AND \"q\"\"x\" = $$y$$",
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf("b = 'a--b' AND \"q\"\"x\" = $$y$$").build().query()),
                () -> assertEquals("SELECT id FROM t WHERE b = 'it''s' LIMIT 1", PSC.select("id").from("t").where("b = 'it''s'").limit(1).build().query()));
    }

    @Test
    public void test_usingOptionStringNormalValuesUnchanged() {
        assertAll(() -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 86400", PSC.insert("a").into("t").usingTTL("86400").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL ? AND TIMESTAMP :ts",
                        PSC.insert("a").into("t").usingTTL("?").usingTimestamp(":ts").build().query()),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TTL :ttl; INSERT INTO t (a) VALUES (?) USING TTL :ttl; APPLY BATCH",
                        PSC.batchInsert(List.of(Map.of("a", 1), Map.of("a", 2))).into("t").usingTTL(":ttl").build().query()),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TIMESTAMP ?; INSERT INTO t (a) VALUES (?) USING TIMESTAMP ?; APPLY BATCH",
                        PSC.batchInsert(List.of(Map.of("a", 1), Map.of("a", 2))).into("t").usingTimestamp("?").build().query()),
                () -> assertEquals("UPDATE t USING TTL 86400 AND TIMESTAMP ? SET a = ? WHERE id = ?",
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).usingTTL("86400").usingTimestamp("?").build().query()),
                () -> assertEquals("DELETE FROM t USING TIMESTAMP :ts WHERE id = ?",
                        PSC.deleteFrom("t").where(Filters.eq("id", 1)).usingTimestamp(":ts").build().query()),
                // a lone '-' or '/' is not a comment token: passed through for the server to judge
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL -1", PSC.insert("a").into("t").usingTTL("-1").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TIMESTAMP 10 / 2 - 1",
                        PSC.insert("a").into("t").usingTimestamp("10 / 2 - 1").build().query()),
                // the long overloads are unaffected
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 86400 AND TIMESTAMP 5000",
                        PSC.insert("a").into("t").usingTTL(86400).usingTimestamp(5L).build().query()));
    }

    @Test
    public void test_usingOptionStringNullAndBlankStillRejectedAsBefore() {
        for (final String value : Arrays.asList(null, "", "  ")) {
            final IllegalArgumentException ttl = assertThrows(IllegalArgumentException.class, () -> PSC.insert("a").into("t").usingTTL(value));
            assertTrue(ttl.getMessage().contains("can't be null or blank"), ttl.getMessage());

            final IllegalArgumentException ts = assertThrows(IllegalArgumentException.class, () -> PSC.insert("a").into("t").usingTimestamp(value));
            assertTrue(ts.getMessage().contains("can't be null or blank"), ts.getMessage());
        }
    }

    // Before the fix: a comment-only value passed the blank check and rendered an option with no value, e.g.
    // "INSERT INTO t (a) VALUES (?) USING TTL // c\n" or "UPDATE t USING TTL /* c */ SET a = ? WHERE id = ?".
    @Test
    public void test_usingOptionStringRejectsCommentOnlyValue() {
        final List<Supplier<CqlBuilder>> timestampTargets = new ArrayList<>(USING_OPTION_TARGETS);
        timestampTargets.add(() -> PSC.deleteFrom("t").where(Filters.eq("id", 1)));
        timestampTargets.add(() -> PSC.deleteFrom("t"));

        for (final String value : List.of("// c", "-- c", "/* c */", " /* a */ -- b\n ", "// a\n// b", "-- c\r\n")) {
            for (final Supplier<CqlBuilder> target : USING_OPTION_TARGETS) {
                final CqlBuilder builder = target.get();
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> builder.usingTTL(value), value);

                assertEquals("'TTL' value must contain more than comments: " + value, e.getMessage());
                // nothing was rendered and the option is not marked as specified: the builder is still usable
                final String cql = builder.usingTTL(5).build().query();
                assertTrue(cql.contains("USING TTL 5") && !cql.contains("--") && !cql.contains("/"), cql);
            }

            for (final Supplier<CqlBuilder> target : timestampTargets) {
                final CqlBuilder builder = target.get();
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> builder.usingTimestamp(value), value);

                assertEquals("'TIMESTAMP' value must contain more than comments: " + value, e.getMessage());
                final String cql = builder.usingTimestampMicros(7).build().query();
                assertTrue(cql.contains("USING TIMESTAMP 7") && !cql.contains("--") && !cql.contains("/"), cql);
            }
        }

        // a value next to a comment, and comment tokens inside a literal, are still rendered as given
        assertAll(() -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL /* c */ 5", PSC.insert("a").into("t").usingTTL("/* c */ 5").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL -- c\n5", PSC.insert("a").into("t").usingTTL("-- c\n5").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL '--'", PSC.insert("a").into("t").usingTTL("'--'").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TIMESTAMP $$//$$", PSC.insert("a").into("t").usingTimestamp("$$//$$").build().query()));
    }

    // Before the fix: the comment-only rejection quoted the '//'-stripped stand-in, not the caller's text
    // ("SQL expression must contain more than comments: --" for where("// x")).
    @Test
    public void test_commentOnlyRawExpressionRejectionQuotesTheCallersText() {
        for (final String expr : List.of("// x", "-- x", "/* x */", "/* a */ // b", "// a\n-- b", "/* open")) {
            final String expected = "CQL expression must contain more than comments: " + expr;

            assertAll(() -> assertEquals(expected, assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").where(expr)).getMessage()),
                    () -> {
                        final CqlBuilder update = PSC.update("t").set("a").where(Filters.eq("id", 1));
                        assertEquals(expected, assertThrows(IllegalArgumentException.class, () -> update.onlyIf(expr)).getMessage());
                        // onlyIf(String) is atomic: no dangling " IF ", so a retry renders one IF clause
                        assertEquals("UPDATE t SET a = ? WHERE id = ? IF b = 1", update.onlyIf("b = 1").build().query());
                    });
        }

        // Filters.expr(...) rejects a '--' or block-comment-only expression itself; a '//' one (not an SQL comment) reaches the builder
        for (final String expr : List.of("// x", " // a\n // b")) {
            assertEquals("CQL expression must contain more than comments: " + expr,
                    assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").where(Filters.and(Filters.expr(expr), Filters.eq("b", 1))))
                            .getMessage());
        }

        // an expression with content next to its comments is still accepted
        assertEquals("SELECT id FROM t WHERE a = 1 LIMIT 1", squash(PSC.select("id").from("t").where("// c\na = 1").limit(1).build().query()));
    }

    // Before the fix: insert(Class, Set) accepted the empty column list and into(...) then threw IllegalStateException
    // "Column names must be set by insert() before calling into()", while insertInto(Class, Set) threw IllegalArgumentException.
    @Test
    public void test_insertWithEveryPropertyExcludedThrowsIllegalArgumentLikeInsertInto() {
        final Set<String> all = Set.of("id", "firstName", "email");
        final IllegalArgumentException insert = assertThrows(IllegalArgumentException.class, () -> PSC.insert(AllExcludedEntity.class, all));
        final IllegalArgumentException insertInto = assertThrows(IllegalArgumentException.class, () -> PSC.insertInto(AllExcludedEntity.class, all));

        assertEquals("No insertable property remains after exclusions for: " + AllExcludedEntity.class.getName(), insert.getMessage());
        assertEquals(insert.getMessage(), insertInto.getMessage());

        // a partial exclusion is unaffected
        assertEquals("INSERT INTO t (first_name) VALUES (?)", PSC.insert(AllExcludedEntity.class, Set.of("id", "email")).into("t").build().query());
        assertEquals("INSERT INTO all_excluded_entity (id, first_name, email) VALUES (?, ?, ?)", PSC.insertInto(AllExcludedEntity.class).build().query());
    }

    // Before the fix: an entity class with only @ReadOnly/@Transient properties passed insert(Class) and failed later in into(...) with
    // IllegalStateException; its rejection must not claim exclusions the caller never passed.
    @Test
    public void test_insertClassWithNoInsertablePropertyThrowsIllegalArgumentWithoutMentioningExclusions() {
        final String expected = "No insertable property for: " + OnlyNonInsertableEntity.class.getName();

        assertAll(() -> assertEquals(expected, assertThrows(IllegalArgumentException.class, () -> PSC.insert(OnlyNonInsertableEntity.class)).getMessage()),
                () -> assertEquals(expected, assertThrows(IllegalArgumentException.class, () -> PSC.insertInto(OnlyNonInsertableEntity.class)).getMessage()),
                () -> assertEquals(expected,
                        assertThrows(IllegalArgumentException.class, () -> PSC.insert(OnlyNonInsertableEntity.class, Set.of())).getMessage()),
                () -> assertEquals("No insertable property remains after exclusions for: " + OnlyNonInsertableEntity.class.getName(),
                        assertThrows(IllegalArgumentException.class, () -> PSC.insertInto(OnlyNonInsertableEntity.class, Set.of("a"))).getMessage()));
    }

    // Before the fix: insert(bean, excluded) accepted an empty column list and into(...) then threw IllegalStateException "Column names
    // must be set by insert() before calling into()"; an empty Map entity already failed in insert(...) with IllegalArgumentException.
    @Test
    public void test_insertBeanWithNoInsertableNonNullValueThrowsIllegalArgument() {
        final AllExcludedEntity withId = new AllExcludedEntity();
        withId.setId("1");
        final OnlyNonInsertableEntity nonInsertable = new OnlyNonInsertableEntity();
        nonInsertable.setA("x");
        nonInsertable.setB("y");

        assertAll(
                () -> assertEquals("No insertable property with a non-null value remains after exclusions for: " + AllExcludedEntity.class.getName(),
                        assertThrows(IllegalArgumentException.class, () -> PSC.insert(withId, Set.of("id", "firstName", "email"))).getMessage()),
                () -> assertEquals("No insertable property with a non-null value for: " + AllExcludedEntity.class.getName(),
                        assertThrows(IllegalArgumentException.class, () -> PSC.insert(new AllExcludedEntity())).getMessage()),
                () -> assertEquals("No insertable property with a non-null value for: " + OnlyNonInsertableEntity.class.getName(),
                        assertThrows(IllegalArgumentException.class, () -> PSC.insert(nonInsertable)).getMessage()),
                // the null values are what is left after a partial exclusion
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(withId, Set.of("id"))),
                // a bean with a value left is unaffected
                () -> assertEquals("INSERT INTO t (id) VALUES (?)", PSC.insert(withId).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (id) VALUES (?)", PSC.insert(withId, Set.of("email")).into("t").build().query()));
    }

    // Before the fix: an @Entity Map subclass passed Beans.isBeanClass, so its isEmpty() getter became the only column:
    // "INSERT INTO t (empty) VALUES (?)". A Map entity's columns are its entries, which only an instance has.
    @Test
    public void test_insertMapEntityClassRejected() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(MapEntity.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(MapEntity.class, Set.of("a"))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insertInto(MapEntity.class)),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> PSC.insertInto(MapEntity.class, Set.of("a"))).getMessage()
                        .contains("Map entity class has no fixed columns")),
                // a plain Map class was already rejected
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(HashMap.class)));

        // a Map entity instance still inserts its entries
        final MapEntity entity = new MapEntity();
        entity.put("firstName", "x");
        assertEquals("INSERT INTO map_entity (first_name) VALUES (?)", PSC.insert(entity).into(MapEntity.class).build().query());
    }

    // Before the fix: every class-based path read the Map's isEmpty() getter as a column: "SELECT empty AS "empty" FROM t",
    // "UPDATE map_entity SET empty = ? WHERE id = ?", "UPDATE t SET empty = ? ...", "DELETE empty FROM t WHERE id = ?".
    @Test
    public void test_mapEntityClassPathsDeriveNoColumnsFromGetters() {
        assertAll(
                // select: a Map entity's columns are all the row's columns
                () -> assertEquals("SELECT * FROM t", PSC.select(MapEntity.class).from("t").build().query()),
                () -> assertEquals("SELECT * FROM t", PSC.select(MapEntity.class, true).from("t").build().query()),
                () -> assertEquals("SELECT * FROM map_entity WHERE id = ? LIMIT 1",
                        PSC.selectFrom(MapEntity.class).where(Filters.eq("id", 1)).limit(1).build().query()),
                () -> assertEquals("SELECT * FROM map_entity", PSC.selectFrom(MapEntity.class, Set.of()).build().query()),
                // ... which can't be narrowed by exclusions
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select(MapEntity.class, Set.of("a"))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(MapEntity.class, Set.of("a"))),
                () -> assertEquals("SELECT first_name AS \"firstName\" FROM map_entity", PSC.select("firstName").from(MapEntity.class).build().query()),
                // update: the table only; an explicit set(...) supplies the columns
                () -> assertEquals("UPDATE map_entity SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class).set(Map.of("firstName", "x")).where(Filters.eq("id", 1)).build().query()),
                // ... and, as select, takes no exclusions (see CqlReview20261120Test); an empty set is fine
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update(MapEntity.class, Set.of("x"))),
                () -> assertEquals("UPDATE map_entity SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class, Set.of()).set("firstName").where(Filters.eq("id", 1)).build().query()),
                () -> assertTrue(assertThrows(IllegalStateException.class, () -> PSC.update(MapEntity.class).where(Filters.eq("id", 1)).build()).getMessage()
                        .contains("set() must be called")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(MapEntity.class)).getMessage()
                        .contains("Map entity class has no fixed columns to set")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(MapEntity.class, Set.of("a"))),
                // the state checks still come first, as for any other non-bean class
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("a").from("t").set(MapEntity.class)),
                // delete: no column list can be derived; a whole-row delete is deleteFrom(...), as for a bean class
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> PSC.delete(MapEntity.class)).getMessage()
                        .contains("Map entity class has no fixed columns to delete")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.delete(MapEntity.class, Set.of("a"))),
                () -> assertEquals("DELETE FROM map_entity WHERE id = ?", PSC.deleteFrom(MapEntity.class).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("DELETE first_name FROM map_entity WHERE id = ?",
                        PSC.delete("firstName").from(MapEntity.class).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("SELECT count(*) FROM map_entity", PSC.count(MapEntity.class).build().query()),
                // a plain Map class is still not an entity class
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select(HashMap.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update(HashMap.class)),
                // a bean class is unaffected
                () -> assertEquals("SELECT id AS \"id\", first_name AS \"firstName\", email AS \"email\" FROM t",
                        PSC.select(AllExcludedEntity.class).from("t").build().query()));
    }

    // Regression guard for the empty implicit SET list of update(mapEntityClass): a USING option before set(...) must keep the
    // SET list pending (as for update(beanClass)) instead of finalizing an UPDATE without columns. The set(...) chains render
    // as before the fix (the first cut of the Map entity fix threw "set() must be called ..." for them); without set(...), the old code
    // expanded the getter-derived "SET empty = ?" instead of throwing.
    @Test
    public void test_mapEntityClassUpdateUsingOptionBeforeSet() {
        final MapEntity entity = new MapEntity();
        entity.put("firstName", "x");

        assertAll(
                () -> assertEquals("UPDATE map_entity USING TTL 5 SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class).usingTTL(5).set("firstName").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE map_entity USING TTL 5 AND TIMESTAMP 7000 SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class).usingTTL(5).usingTimestamp(7L).set(Map.of("firstName", "x")).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE map_entity USING TTL 5 SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class).usingTTL("5").set(entity).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE map_entity USING TTL 5 SET first_name = ? WHERE id = ?",
                        CqlBuilder.Dsl.NSC.update(MapEntity.class)
                                .usingTTL(5)
                                .set("firstName")
                                .where(Filters.eq("id", 1))
                                .build()
                                .query()
                                .replace(":firstName", "?")
                                .replace(":id", "?")),
                // without set(...) the statement is still rejected, by where(...) or build()
                () -> assertTrue(
                        assertThrows(IllegalStateException.class, () -> PSC.update(MapEntity.class).usingTTL(5).where(Filters.eq("id", 1))).getMessage()
                                .contains("set() must be called")),
                () -> assertTrue(assertThrows(IllegalStateException.class, () -> PSC.update(MapEntity.class).usingTTL(5).build()).getMessage()
                        .contains("set() must be called")),
                // a bean class keeps expanding its implicit list
                () -> assertEquals("UPDATE all_excluded_entity USING TTL 5 SET first_name = ?, email = ? WHERE id = ?",
                        PSC.update(AllExcludedEntity.class).usingTTL(5).where(Filters.eq("id", 1)).build().query()));
    }

    // Regression guard for the line break append(String) emits after a fragment ending in an unterminated '//' comment; the
    // earlier code appended the next clause straight after the comment, which commented it out.
    @Test
    public void test_clauseAfterAppendedSlashSlashCommentStartsOnNewLine() {
        assertAll(
                () -> assertEquals("SELECT a FROM t // c\n WHERE a = ? LIMIT 2 ALLOW FILTERING",
                        PSC.select("a").from("t").append(" // c").where(Filters.eq("a", 1)).limit(2).allowFiltering().build().query()),
                () -> assertEquals("SELECT a FROM t // c\n WHERE a = 1", PSC.select("a").from("t").append(" // c").where("a = 1").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE a = ? // c\n LIMIT 2",
                        PSC.select("a").from("t").where(Filters.eq("a", 1)).append(" // c").limit(2).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE a = ? // c\n ORDER BY a",
                        PSC.select("a").from("t").where(Filters.eq("a", 1)).append(" // c").orderBy("a").build().query()),
                () -> assertEquals("SELECT a FROM t // c\n GROUP BY a", PSC.select("a").from("t").append(" // c").groupBy("a").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE a = ? // c\n ALLOW FILTERING",
                        PSC.select("a").from("t").where(Filters.eq("a", 1)).append(" // c").allowFiltering().build().query()),
                () -> assertEquals("UPDATE t SET a = ? // c\n WHERE a = ? IF b = ?",
                        PSC.update("t").set("a").append(" // c").where(Filters.eq("a", 1)).onlyIf(Filters.eq("b", 2)).build().query()),
                () -> assertEquals("UPDATE t SET a = ? WHERE k = ? // c\n IF b = 1",
                        PSC.update("t").set("a").where(Filters.eq("k", 1)).append(" // c").onlyIf("b = 1").build().query()),
                () -> assertEquals("UPDATE t SET a = ? WHERE k = ? // c\n IF b = ?",
                        PSC.update("t").set("a").where(Filters.eq("k", 1)).append(" // c").onlyIf(Filters.eq("b", 1)).build().query()),
                () -> assertEquals("UPDATE t SET a = ? WHERE k = ? // c\n IF EXISTS",
                        PSC.update("t").set("a").where(Filters.eq("k", 1)).append(" // c").ifExists().build().query()),
                () -> assertEquals("DELETE FROM t WHERE k = ? // c\n IF EXISTS",
                        PSC.deleteFrom("t").where(Filters.eq("k", 1)).append(" // c").ifExists().build().query()));
    }

    // Regression guard: in earlier versions an unmatched '`' (CQL has no backtick quoting) hid every later marker, because the SQL tokenizer
    // read the rest of the statement as one MySQL quoted identifier: "SELECT `a FROM t WHERE b = :b" kept ":b" with no parameter.
    @Test
    public void test_backtickIsNotTreatedAsIdentifierQuote() {
        final ParsedCql unmatched = ParsedCql.parse("SELECT `a FROM t WHERE b = :b");
        assertEquals("SELECT `a FROM t WHERE b = ?", unmatched.parameterizedCql());
        assertEquals(1, unmatched.parameterCount());
        assertEquals(Map.of(0, "b"), unmatched.namedParameters());

        final ParsedCql mybatis = ParsedCql.parse("SELECT * FROM t WHERE a = #{a`b} AND c = #{c}");
        assertEquals("SELECT * FROM t WHERE a = ? AND c = ?", mybatis.parameterizedCql());
        assertEquals(Map.of(0, "a`b", 1, "c"), mybatis.namedParameters());

        // a '`' inside a string literal or after a marker is plain text
        final ParsedCql literal = ParsedCql.parse("SELECT * FROM t WHERE a = '`' AND b = :b");
        assertEquals("SELECT * FROM t WHERE a = '`' AND b = ?", literal.parameterizedCql());
        assertEquals(Map.of(0, "b"), literal.namedParameters());

        final ParsedCql paired = ParsedCql.parse("SELECT * FROM t WHERE a = :a AND c = `x`");
        assertEquals("SELECT * FROM t WHERE a = ? AND c = `x`", paired.parameterizedCql());
        assertEquals(1, paired.parameterCount());
    }

    // Before the fix: a null attribute key after a real attribute reached the DOM, which threw a bare NullPointerException
    // ("String.compareTo" on the null name); a lone null key already failed with DOMException.
    // This replaces the old saveTo-time rejection: add(...) now rejects a null attribute name up front with an
    // IllegalArgumentException naming the statement (the defensive saveTo guard is covered by
    // CqlMapperReview20261120Test.saveToRejectsAStoredNullAttributeNameAfterARealAttribute).
    @Test
    public void test_cqlMapperAddRejectsNullAttributeNameAfterARealAttribute() {
        final Map<String, String> afterOne = new LinkedHashMap<>();
        afterOne.put("timeout", "1");
        afterOne.put(null, "bad");

        final Map<String, String> afterTwo = new LinkedHashMap<>();
        afterTwo.put("aaa", "1");
        afterTwo.put("zzz", "2");
        afterTwo.put(null, "bad");

        for (final Map<String, String> attrs : List.of(afterOne, afterTwo)) {
            final CqlMapper mapper = new CqlMapper();

            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mapper.add("q", "SELECT * FROM t WHERE id = ?", attrs));
            assertTrue(e.getMessage().contains("'q'") && e.getMessage().contains("attribute name"), e.getMessage());
            assertTrue(mapper.isEmpty());
        }

        // without the null key the same attributes are saved
        final CqlMapper ok = new CqlMapper();
        ok.add("q", "SELECT * FROM t WHERE id = ?", Map.of("timeout", "1"));
        final ByteArrayOutputStream os = new ByteArrayOutputStream();
        ok.saveTo(os);
        assertTrue(os.toString().contains("timeout=\"1\""), os.toString());
    }
}
