/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.cassandra.CqlReview20261118Test.MapEntity;
import com.landawn.abacus.query.Filters;

/**
 * Regression tests for a set of 2026-11-20 fixes of {@link CqlBuilder} and {@link ParsedCql}.
 */
public class CqlReview20261120Test {

    private static final String BS = String.valueOf((char) 92);

    /** {@code @Column("it's")}: the mapped name leaves a string literal open. */
    public static class QuoteColumnEntity {
        @Id
        private String id;
        @Column("it's")
        private String x;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getX() {
            return x;
        }

        public void setX(final String x) {
            this.x = x;
        }
    }

    /** {@code @Column("\"it's\"")}: a closed quoted identifier that holds a quote character. */
    public static class QuotedIdentifierColumnEntity {
        @Id
        private String id;
        @Column("\"it's\"")
        private String x;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getX() {
            return x;
        }

        public void setX(final String x) {
            this.x = x;
        }
    }

    private static QuoteColumnEntity quoteEntity(final String id) {
        final QuoteColumnEntity entity = new QuoteColumnEntity();
        entity.setId(id);
        entity.setX("v" + id);
        return entity;
    }

    // Before the fix: the unclosed-quote rejection covered string column names only. A name mapped by @Column ("it's") was rendered
    // as is, and its open quote swallowed the rest of the statement on the server: "SELECT id AS "id", it's AS "x" FROM q",
    // "UPDATE q SET it's = ? WHERE id = ?"; a batch INSERT added USING TTL to its last row only (the per-row scan skipped the
    // earlier rows' ';'), and insert(...).usingTTL(..).usingTimestamp(..) emitted a second USING instead of AND.
    @Test
    public void test_columnMappedNameWithUnclosedQuoteIsRejectedInEveryStatementKind() {
        final Class<?> c = QuoteColumnEntity.class;
        final List<Supplier<Object>> statements = List.of( //
                () -> PSC.selectFrom(c).build(), //
                () -> PSC.selectFrom(c).build(), // the memoized reserved-keyword answer must not let a second call through
                () -> PSC.select(c).from(c).build(), //
                () -> PSC.select(c).from("t").build(), //
                () -> PSC.select(c).from("t", c).build(), //
                () -> PSC.select(c, Set.of("id")).from(c).build(), //
                () -> PSC.select("id").from(c).where(Filters.eq("x", 1)).build(), //
                () -> PSC.select("id").from(c).where(Filters.eq("id", 1)).orderBy("x").build(), //
                () -> PSC.insertInto(c).build(), //
                () -> PSC.insert(quoteEntity("1")).into(c).usingTTL(60).usingTimestamp(5).build(), //
                () -> PSC.batchInsert(List.of(quoteEntity("1"), quoteEntity("2"))).into(c).usingTTL(60).build(), //
                () -> PSC.update(c).where(Filters.eq("id", 1)).build(), //
                () -> PSC.update(c).set("x").where(Filters.eq("id", 1)).build(), //
                () -> PSC.update("t", c).set("x").where(Filters.eq("id", 1)).build(), //
                () -> PSC.update("t").set(c).where(Filters.eq("id", 1)).build(), //
                // Use a writable column here so the key-assignment guard does not preempt the IF literal check.
                () -> PSC.update(c).set("other").where(Filters.eq("id", 1)).onlyIf(Filters.eq("x", 2)).build(), //
                () -> PSC.delete(c).from(c).where(Filters.eq("id", 1)).build(), //
                () -> PSC.deleteFrom(c).where(Filters.eq("x", 1)).build(), //
                () -> NSC.selectFrom(c).where(Filters.eq("id", 1)).build());

        for (int i = 0; i < statements.size(); i++) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, statements.get(i)::get, "statement #" + i);

            assertTrue(e.getMessage().contains("unclosed CQL string literal"), "statement #" + i + ": " + e.getMessage());
        }

        // a closed quoted identifier holding a quote character, and ordinary entities, keep rendering
        assertAll(
                () -> assertEquals("SELECT id AS \"id\", \"it's\" AS \"x\" FROM quoted_identifier_column_entity",
                        PSC.selectFrom(QuotedIdentifierColumnEntity.class).build().query()),
                () -> assertEquals("UPDATE quoted_identifier_column_entity SET \"it's\" = ? WHERE id = ?",
                        PSC.update(QuotedIdentifierColumnEntity.class).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("SELECT id AS \"id\", first_name AS \"firstName\", email AS \"email\" FROM t",
                        PSC.select(CqlReview20261118Test.AllExcludedEntity.class).from("t").build().query()));
    }

    public static class OpenIdentifierEntity {
        public String id;
        @Column("\"open")
        public String broken;
    }

    @Test
    public void test_mappedQuoteFailureIsLocalToTheRequestedColumn() {
        final IllegalArgumentException full = assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(OpenIdentifierEntity.class).build());
        assertTrue(full.getMessage().contains("unclosed CQL quoted identifier"), full.getMessage());

        // An invalid unused column must not prevent a valid projection or leave a partial WHERE clause behind.
        final CqlBuilder select = PSC.select("id").from(OpenIdentifierEntity.class);
        final IllegalArgumentException predicate = assertThrows(IllegalArgumentException.class, () -> select.where(Filters.eq("broken", "bad")));
        assertTrue(predicate.getMessage().contains("unclosed CQL quoted identifier"), predicate.getMessage());
        final var result = select.where(Filters.eq("id", "ok")).build();
        assertEquals("SELECT id AS \"id\" FROM open_identifier_entity WHERE id = ?", result.query());
        assertEquals(List.of("ok"), result.parameters());
    }

    // Before the fix: a raw expression's unclosed '/*' was let through on the assumption that abacus-query's tokenizer drops it.
    // It does not after a quote preceded by a backslash ('C:\', a complete CQL literal the tokenizer reads as an escape):
    // "SELECT a FROM t WHERE a = 'C:\' /* x LIMIT 1", "... IF a = 'C:\' /* x", and in where(and(expr, eq("z", 1))) the
    // comment swallowed "AND z = ?". Every unclosed block comment is now rejected, on every raw-expression path.
    @Test
    public void test_rawExpressionWithUnclosedBlockCommentIsRejected() {
        for (final String expr : List.of("a = 'C:" + BS + "' /* x", "a = '" + BS + "' AND b = 'it''s' /* open", "a = 1 /* x", "a = 1 /* a */ /* b")) {
            assertAll(expr, () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where(expr).limit(1).build()),
                    () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf(expr).build()),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> PSC.select("a").from("t").where(Filters.and(Filters.expr(expr), Filters.eq("z", 1))).build()),
                    () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where(Filters.expr(expr)).limit(1).build()),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf(Filters.and(Filters.expr(expr), Filters.eq("z", 1))).build()));
        }

        // an SqlExpression used as a comparison value takes the same path
        assertThrows(IllegalArgumentException.class,
                () -> PSC.select("a").from("t").where(Filters.and(Filters.eq("a", Filters.expr("'C:" + BS + "' /* x")), Filters.eq("z", 1))).build());

        // the rejection leaves the builder unchanged: a valid expression still renders
        final CqlBuilder update = PSC.update("t").set("a").where(Filters.eq("id", 1));
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> update.onlyIf("a = 'C:" + BS + "' /* x"));
        assertTrue(e.getMessage().contains("unclosed CQL block comment"), e.getMessage());
        assertEquals("UPDATE t SET a = ? WHERE id = ? IF b = 1", update.onlyIf("b = 1").build().query());

        final CqlBuilder select = PSC.select("a").from("t");
        assertThrows(IllegalArgumentException.class, () -> select.where("a = 1 /* x"));
        assertEquals("SELECT a FROM t WHERE a = 1 LIMIT 1", select.where("a = 1").limit(1).build().query());
    }

    // A backslash does not escape a CQL quote. Comments after the literal are handled normally.
    @Test
    public void test_rawExpressionCommentsAfterQuotedPath() {
        final String path = "a = 'C:" + BS + "'";

        assertAll(() -> assertEquals("SELECT a FROM t WHERE " + path + " LIMIT 1", PSC.select("a").from("t").where(path).limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE " + path + " AND b = 1 LIMIT 1",
                        PSC.select("a").from("t").where(path + " /* x */ AND b = 1").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE " + path + " LIMIT 1", PSC.select("a").from("t").where(path + " -- x").limit(1).build().query()),
                () -> assertEquals("UPDATE t SET a = ? WHERE id = ? IF " + path,
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf(path + " -- x").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE a = 1 AND z = ?", // the dropped comment leaves no extra space
                        PSC.select("a").from("t").where(Filters.and(Filters.expr("a = 1 /* x */"), Filters.eq("z", 1))).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE a = '/*' AND b = $$/*$$ LIMIT 1",
                        PSC.select("a").from("t").where("a = '/*' AND b = $$/*$$").limit(1).build().query()));
    }

    // Before the fix: update(mapEntityClass, excludedPropNames) silently ignored the exclusions, while select(mapEntityClass, ...)
    // rejected them; both now reject non-empty exclusions, since a Map entity class has no implicit column list to narrow.
    @Test
    public void test_updateMapEntityClassRejectsExclusionsLikeSelect() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> PSC.update(MapEntity.class, Set.of("firstName")));

        assertTrue(e.getMessage().contains("Map entity class has no fixed columns to exclude from"), e.getMessage());
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> NSC.update(MapEntity.class, Set.of("x"))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select(MapEntity.class, Set.of("x"))),
                // null / empty exclusions keep working, as does a bean class with exclusions
                () -> assertEquals("UPDATE map_entity SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class, null).set("firstName").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE map_entity SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class, Set.of()).set(Map.of("firstName", "x")).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE all_excluded_entity SET first_name = ? WHERE id = ?",
                        PSC.update(CqlReview20261118Test.AllExcludedEntity.class, Set.of("email")).where(Filters.eq("id", 1)).build().query()));
    }

    // Before the fix: the backtick rejection of ":`x`" missed the glued field form "{f::`x`}", which was passed on unchanged with no
    // parameter (and in earlier versions became a marker named "`x`"); Cassandra then rejected the statement.
    @ParameterizedTest
    @ValueSource(strings = { "UPDATE t SET u = {f::`x`} WHERE id = 1", "UPDATE t SET u = {a: 1, f::`x`} WHERE id = 1",
            "UPDATE t SET u = {f::`x`, g: :g} WHERE id = :id", "INSERT INTO t (id, u) VALUES (1, {f::`x`})" })
    public void test_gluedBacktickQuotedFieldMarkerIsRejectedLikeTheSpacedForm(final String cql) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(cql));

        assertTrue(e.getMessage().contains("Backtick-quoted parameter names are not supported"), e.getMessage());
    }

    @Test
    public void test_gluedFieldMarkerNeighboursUnchanged() {
        final IllegalArgumentException spaced = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET u = {f: :`x`} WHERE id = 1"));
        assertTrue(spaced.getMessage().contains("Backtick-quoted parameter names are not supported"), spaced.getMessage());

        final ParsedCql glued = ParsedCql.parse("UPDATE t SET u = {f::x} WHERE id = :id");
        assertEquals("UPDATE t SET u = {f:?} WHERE id = ?", glued.parameterizedCql());
        assertEquals(List.of("x", "id"), List.of(glued.namedParameters().get(0), glued.namedParameters().get(1)));

        // a backtick inside a string literal is data
        final ParsedCql quoted = ParsedCql.parse("UPDATE t SET u = {f: '::`x`'} WHERE id = :id");
        assertEquals("UPDATE t SET u = {f: '::`x`'} WHERE id = ?", quoted.parameterizedCql());
        assertEquals(1, quoted.parameterCount());
    }

    /**
     * Guard (correct before the fix as well): when the statement contains private-use characters, {@code BracketMask.of} first
     * probes the window U+E000..U+E02F and, if that yields only one to three free characters, takes the rest from a
     * {@code BitSet} scan starting at U+E030. A mask character that collided with one the statement holds would be restored
     * as {@code [}, {@code ]}, {@code #} or a backtick inside the literal; a duplicate one would merge the brackets.
     */
    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3 })
    public void test_bracketMaskTakesTheRestPastTheProbeWindow(final int freeInWindow) {
        final StringBuilder literal = new StringBuilder();

        for (char ch = (char) 0xE000; ch <= (char) 0xE02F; ch++) {
            // leave the last freeInWindow window characters free (U+E02F included: the window's inclusive bound)
            if (ch <= 0xE02F - freeInWindow) {
                literal.append(ch);
            }
        }

        // the first characters past the window are taken too, so the BitSet scan must skip them
        literal.append((char) 0xE030).append((char) 0xE031);

        final String cql = "SELECT * FROM t WHERE a = '" + literal + "' AND m[:k] = :v AND b = '#`'";
        final ParsedCql parsed = ParsedCql.parse(cql);

        assertEquals("SELECT * FROM t WHERE a = '" + literal + "' AND m[?] = ? AND b = '#`'", parsed.parameterizedCql());
        assertEquals(List.of("k", "v"), List.of(parsed.namedParameters().get(0), parsed.namedParameters().get(1)));
    }
}
