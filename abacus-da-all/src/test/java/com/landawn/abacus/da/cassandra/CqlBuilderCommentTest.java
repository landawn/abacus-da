package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.SCCB;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.SqlExpression;

class CqlBuilderCommentTest {
    @ParameterizedTest
    @ValueSource(strings = { "$$it's$$", "$$a /* b$$", "$$a -- b$$", "$$a // b$$" })
    void dollarStringsInsideSubscriptsDoNotConsumeLaterIdentifiers(final String key) {
        final String clause = "mapKey[" + key + "] = 'v' AND lastName = 1";
        final String expected = "map_key[" + key + "] = 'v' AND last_name = 1";
        assertEquals("SELECT id FROM t WHERE " + expected, PSC.select("id").from("t").where(clause).build().query());
        assertEquals("DELETE FROM t WHERE id = 1 IF " + expected, PSC.deleteFrom("t").where("id = 1").onlyIf(clause).build().query());
    }

    @ParameterizedTest
    @ValueSource(strings = { "[[1, 2]]", "[['x]'], [$$a  b$$]]", "[1 -- ] in a comment\n]", "[['C:\\']]", "['C:\\']", "['C:\\', 'path']" })
    void listContentsDoNotHideLaterPredicates(final String literal) {
        final String expression = "firstName = " + literal + " AND lastName = 1";
        assertEquals("SELECT id FROM t WHERE first_name = " + literal + " AND last_name = 1 LIMIT 2",
                PSC.select("id").from("t").where(expression).limit(2).build().query());
    }

    @Test
    void sqlOnlyHashCommentsCannotRemoveAPredicateFromCql() {
        // In CQL a bare # is invalid. Dropping it as a SQL comment can turn an invalid DELETE into a wider one.
        assertEquals("DELETE FROM t WHERE tenant_id = 1 # AND user_id = 2 IF EXISTS",
                PSC.deleteFrom("t").where("tenantId = 1 # AND userId = 2").ifExists().build().query());
        assertEquals("SELECT id FROM t WHERE first_name = #{firstName} AND last_name = '#'",
                PSC.select("id").from("t").where("firstName = #{firstName} AND lastName = '#'").build().query());
    }

    @ParameterizedTest
    @ValueSource(strings = { "'C:\\'", "['a]']", "'a\\''b'", "\"A\\\"", "[']', 'C:\\', $$a  b$$]" })
    void cqlQuotesDoNotDisableNamingForSubsequentTokens(final String literal) {
        final String expression = "firstName = " + literal + " AND lastName = 1";
        assertEquals("SELECT id FROM t WHERE first_name = " + literal + " AND last_name = 1 LIMIT 2",
                PSC.select("id").from("t").where(expression).limit(2).build().query());
    }

    @ParameterizedTest
    @ValueSource(strings = { "x = 1 -- // remains a line comment\n", "x = 1 -- // remains a line comment\r\n", "x = 1 /* // and ' */ " })
    void doubleSlashesInsideAnotherCommentDoNotHideTheNextCondition(final String start) {
        final String query = SCCB.select("id").from("items").where(start + "AND y = 2").limit(5).build().query();
        assertEquals("SELECT id FROM items WHERE x = 1 AND y = 2 LIMIT 5", query);
    }

    @Test
    void unclosedBlockCommentContainingSlashesIsStillRejected() {
        final CqlBuilder query = SCCB.select("id").from("items");
        final var error = assertThrows(IllegalArgumentException.class, () -> query.where("x = 1 /* // unfinished"));
        assertTrue(error.getMessage().contains("unclosed CQL block comment"), error::getMessage);
        assertEquals("SELECT id FROM items WHERE x = 2", query.where("x = 2").build().query());
    }

    @Test
    void commentsFollowingDollarQuotedColumnArgumentsAreRejectedWithoutChangingTheQuery() {
        final CqlBuilder query = SCCB.select("id").from("items");
        final String sort = "rank($$alpha$$)";
        assertThrows(IllegalArgumentException.class, () -> query.orderBy(sort + " // trailing"));
        assertThrows(IllegalArgumentException.class, () -> query.orderBy("rank($$// unfinished)"));
        assertEquals("SELECT id FROM items ORDER BY " + sort, query.orderBy(sort).build().query());
    }

    @Test
    void dollarStringsStillRenderWhenEveryPrivateUseCharacterIsInTheLiteral() {
        final StringBuilder literal = new StringBuilder("$$");
        for (int ch = 0xe000; ch <= 0xf8ff; ch++) {
            literal.append((char) ch);
        }
        literal.append("$$");
        final String query = SCCB.select("id").from("items").where("v = " + literal).limit(1).build().query();
        assertEquals("SELECT id FROM items WHERE v = " + literal + " LIMIT 1", query);

        // No pair of private-use delimiter characters is left. A map value still needs shielding from SQL tokenization.
        final String raw = "{k:$$Hello  World$$} AND v = " + literal + " AND note = $$it's$$";
        assertEquals("SELECT id FROM items WHERE m = " + raw + " AND first_name = 1",
                PSC.select("id").from("items").where("m = " + raw + " AND firstName = 1").build().query());
    }

    @Test
    void dollarStringRestorationCannotOverwriteMatchingUserLiterals() {
        final String values = "'\uE000', '\uE000\uE000', $$One  Two$$, '\uE000\uE001', $$Three  Four$$, $$it's$$";
        assertEquals("SELECT id FROM items WHERE name IN (" + values + ") AND first_name = 1",
                PSC.select("id").from("items").where("name IN (" + values + ") AND firstName = 1").build().query());
    }

    @ParameterizedTest
    @ValueSource(strings = { "\"open(\" DESC", "col ASC /* tail */", "floor(ts, 1h)/*gap*/DESC", "col DESC // trailing",
            "floor(ts, 1h, $$value(with parens$$) DESC" })
    void groupByDirectionsAreStillUnsupportedBesideQuotesAndComments(final String expression) {
        final CqlBuilder select = PSC.select("id").from("items");
        final var error = assertThrows(IllegalArgumentException.class, () -> select.append(Filters.groupBy(Filters.expr(expression))));
        assertTrue(error.getMessage().contains("GROUP BY with a sort direction"), error::getMessage);
        assertEquals("SELECT id FROM items GROUP BY id", select.groupBy("id").build().query());
    }

    @ParameterizedTest
    @ValueSource(strings = { "\"foo DESC, bar\"", "floor(ts, 1h, $$) DESC, value($$)" })
    void aCommaAndDirectionInsideQuotesDoNotSplitGroupByItems(final String column) {
        assertEquals("SELECT id FROM items GROUP BY " + column, PSC.select("id").from("items").append(Filters.groupBy(Filters.expr(column))).build().query());
    }

    @ParameterizedTest
    @MethodSource("batchExpressions")
    void batchClausesIgnoreQuotedAndCommentedSeparators(final String expression, final String expectedValue) {
        final String query = SCCB.batchInsert(List.of(Map.of("value", SqlExpression.of(expression)), Map.of("value", SqlExpression.of(expression))))
                .into("items")
                .usingTTL(60)
                .ifNotExists()
                .build()
                .query();
        final String statement = "INSERT INTO items (value) VALUES (" + expectedValue + ") IF NOT EXISTS USING TTL 60; ";
        assertEquals("BEGIN BATCH " + statement + statement + "APPLY BATCH", query);
    }

    @ParameterizedTest
    @MethodSource("insertExpressions")
    void insertClausesIgnoreQuotedAndCommentedUsingTokens(final String expression, final String expectedValue) {
        final String query = SCCB.insert(Map.of("value", SqlExpression.of(expression))).into("items").usingTTL(60).ifNotExists().build().query();
        assertEquals("INSERT INTO items (value) VALUES (" + expectedValue + ") IF NOT EXISTS USING TTL 60", query);
    }

    @ParameterizedTest
    @ValueSource(strings = { "1 /* ; USING ignored */", "1 -- ; USING ignored\n", "1 // ; USING ignored\r\n" })
    void rawTimestampCommentsDoNotSplitBatchStatementsOrHideLaterOptions(final String timestamp) {
        final String query = SCCB.batchInsert(List.of(Map.of("value", 1), Map.of("value", 2)))
                .into("items")
                .usingTimestamp(timestamp)
                .usingTTL(60)
                .build()
                .query();
        assertEquals("BEGIN BATCH INSERT INTO items (value) VALUES (1) USING TIMESTAMP " + timestamp
                + " AND TTL 60; INSERT INTO items (value) VALUES (2) USING TIMESTAMP " + timestamp + " AND TTL 60; APPLY BATCH", query);
        assertEquals("INSERT INTO items (value) VALUES (1) USING TIMESTAMP " + timestamp + " AND TTL 60",
                SCCB.insert(Map.of("value", 1)).into("items").usingTimestamp(timestamp).usingTTL(60).build().query());
    }

    private static java.util.stream.Stream<Arguments> batchExpressions() {
        return java.util.stream.Stream.of(Arguments.of("1 /* ; USING fake */", "1"), Arguments.of("1 -- ; USING fake\n", "1"),
                Arguments.of("$$a;b$$", "$$a;b$$"), Arguments.of("'O''Brien; USING fake'", "'O''Brien; USING fake'"));
    }

    private static java.util.stream.Stream<Arguments> insertExpressions() {
        return java.util.stream.Stream.of(Arguments.of("1 /* USING fake */", "1"), Arguments.of("1 -- USING fake\n", "1"),
                Arguments.of("'a''b USING fake'", "'a''b USING fake'"));
    }
}
