/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.pool.PoolFactory;
import com.landawn.abacus.pool.PoolableAdapter;

public class ParsedCqlTest extends TestBase {

    // ---- Statement classification & non-data operations ----

    @Test
    public void parseRejectsNullCql() {
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(null));
    }

    @Test
    public void parseCommentOnlyEmptyAndUnclosedLeadingBlockCommentAreNotDataOperations() {
        final ParsedCql line = ParsedCql.parse("-- only a comment");
        assertEquals("-- only a comment", line.parameterizedCql());
        assertEquals(0, line.parameterCount());
        assertTrue(line.namedParameters().isEmpty());

        final ParsedCql block = ParsedCql.parse("/* closed */");
        assertEquals("/* closed */", block.parameterizedCql());
        assertEquals(0, block.parameterCount());
        assertTrue(block.namedParameters().isEmpty());

        final ParsedCql unclosed = ParsedCql.parse("/* never closed SELECT * FROM t");
        assertEquals("/* never closed SELECT * FROM t", unclosed.parameterizedCql());
        assertEquals("/* never closed SELECT * FROM t", unclosed.originalCql());
        assertEquals(0, unclosed.parameterCount());
        assertTrue(unclosed.namedParameters().isEmpty());

        final ParsedCql blank = ParsedCql.parse("   ");
        assertEquals("", blank.parameterizedCql());
        assertEquals("", blank.originalCql());
        assertEquals(0, blank.parameterCount());
        assertTrue(blank.namedParameters().isEmpty());

        assertParsed("", "");
        assertParsed(";;;", "");
        assertParsed("/* c */ select 1", "select 1");
        assertParsed("~abc", "~abc");
        assertParsed("_abc", "_abc");
        assertParsed("1abc", "1abc");
    }

    @Test
    public void parseDdlSkipsParameterDetection() {
        final ParsedCql parsed = ParsedCql.parse("CREATE TABLE if not exists foo (id INT PRIMARY KEY, name TEXT)");
        assertEquals(0, parsed.parameterCount());
        assertTrue(parsed.namedParameters().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "/* SELECT :ignored */ ", "-- SELECT :ignored\n", "// SELECT :ignored\r\n", "-- Keep comments\n/* :ignored */ " })
    public void parseLargeDdlWithLeadingCommentsRetainsOriginalBody(final String prefix) {
        final String query = prefix + "CREATE FUNCTION f() RETURNS NULL ON NULL INPUT RETURNS text LANGUAGE java AS $$"
                + "return \"[:ignored] #{ignored} ?\"; ".repeat(3_000) + "$$";
        final ParsedCql parsed = ParsedCql.parse(query + ";;  ");
        assertEquals(query, parsed.parameterizedCql());
        assertEquals(0, parsed.parameterCount());
        assertTrue(parsed.namedParameters().isEmpty());
    }

    @Test
    public void parseRecognizesDmlAndBatchOperations() {
        assertEquals(0, ParsedCql.parse("SELECT * FROM users").parameterCount());
        assertEquals(3, ParsedCql.parse("INSERT INTO users_parsed_insert (id, name, email) VALUES (?, ?, ?)").parameterCount());
        assertEquals(2, ParsedCql.parse("UPDATE users_parsed_update SET name = ? WHERE id = ?").parameterCount());
        assertEquals(1, ParsedCql.parse("DELETE FROM users_parsed_delete WHERE id = ?").parameterCount());

        final ParsedCql batch = ParsedCql.parse(
                "BEGIN UNLOGGED BATCH INSERT INTO users (id, name) VALUES (:id1, :name1); INSERT INTO users (id, name) VALUES (:id2, :name2); APPLY BATCH;");
        assertEquals("BEGIN UNLOGGED BATCH INSERT INTO users (id, name) VALUES (?, ?); INSERT INTO users (id, name) VALUES (?, ?); APPLY BATCH",
                batch.parameterizedCql());
        assertEquals(4, batch.parameterCount());
        assertEquals("id1", batch.namedParameters().get(0));
        assertEquals("name2", batch.namedParameters().get(3));
    }

    @Test
    public void parseRecognizesQuotedIdentifiersImmediatelyFollowingOperationKeyword() {
        assertParsed("SELECT\"name\" FROM t WHERE id=:id", "SELECT\"name\" FROM t WHERE id=?", "id");
        assertParsed("/* comment */ UPDATE\"Table\" SET x=:x WHERE id=:id", "UPDATE\"Table\" SET x=? WHERE id=?", "x", "id");
        assertEquals(0, ParsedCql.parse("SELECTED FROM t WHERE id=:id").parameterCount());
    }

    // ---- Placeholder styles & basic validation ----

    @Test
    public void parsePositionalParameters() {
        final ParsedCql parsed = ParsedCql.parse("SELECT * FROM users WHERE id = ? AND status = ?");
        assertNotNull(parsed);
        assertEquals(2, parsed.parameterCount());
        assertTrue(parsed.namedParameters().isEmpty());
        assertEquals("SELECT * FROM users WHERE id = ? AND status = ?", parsed.parameterizedCql());
    }

    @Test
    public void parsePositionalMarkerFollowedByMinusIsCounted() {
        final ParsedCql parsed = ParsedCql.parse("SELECT * FROM t WHERE a = ?-1 AND id = ?");
        assertEquals(2, parsed.parameterCount());
        assertEquals("SELECT * FROM t WHERE a = ?-1 AND id = ?", parsed.parameterizedCql());
        assertEquals(1, ParsedCql.parse("SELECT * FROM t WHERE a = ?- 1").parameterCount());
    }

    @Test
    public void parseNamedColonParameters() {
        final ParsedCql parsed = ParsedCql.parse("SELECT * FROM users WHERE id = :userId AND status = :status");
        assertEquals(2, parsed.parameterCount());
        assertEquals("userId", parsed.namedParameters().get(0));
        assertEquals("status", parsed.namedParameters().get(1));
        assertEquals("SELECT * FROM users WHERE id = ? AND status = ?", parsed.parameterizedCql());
    }

    @Test
    public void parseQuotedNativeMarkerKeepsQuotesInName() {
        assertAll(() -> assertParsed("SELECT * FROM t WHERE a = :\"userId\"", "SELECT * FROM t WHERE a = ?", "\"userId\""),
                () -> assertParsed("UPDATE t SET u = {f: :\"Q\"} WHERE k = :k", "UPDATE t SET u = {f: ?} WHERE k = ?", "\"Q\"", "k"));
    }

    @Test
    public void parseMyBatisParametersAndMetadata() {
        final ParsedCql parsed = ParsedCql.parse("SELECT * FROM users WHERE id = #{userId} AND status = #{status}");
        assertEquals(2, parsed.parameterCount());
        assertEquals("userId", parsed.namedParameters().get(0));
        assertEquals("status", parsed.namedParameters().get(1));
        assertEquals("SELECT * FROM users WHERE id = ? AND status = ?", parsed.parameterizedCql());

        final ParsedCql withMetadata = ParsedCql.parse("UPDATE t SET n = #{name,jdbcType=TEXT} WHERE id = #{id}");
        assertEquals(2, withMetadata.parameterCount());
        assertEquals("name", withMetadata.namedParameters().get(0));
        assertEquals("id", withMetadata.namedParameters().get(1));
        assertFalse(withMetadata.parameterizedCql().contains("#{"), withMetadata.parameterizedCql());
    }

    @ParameterizedTest
    @ValueSource(strings = { "SELECT * FROM users WHERE id = :", "SELECT * FROM u WHERE id = #{}", "SELECT * FROM u WHERE id = #{abc",
            "SELECT * FROM u WHERE id = ? AND status = :status", "SELECT * FROM u WHERE id = ? AND status = #{status}",
            "SELECT * FROM u WHERE id = :id AND status = #{status}" })
    public void parseRejectsInvalidOrMixedParameterPlaceholders(final String cql) {
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(cql));
    }

    @Test
    public void parseEmptyMyBatisNameMessagePreservesOriginalCharacters() {
        assertAll(
                () -> assertEquals("Invalid named parameter: #{ , b#c}. Parameter name cannot be empty.",
                        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = #{ , b#c}")).getMessage()),
                () -> assertEquals("Invalid named parameter: #{,x[0]}. Parameter name cannot be empty.",
                        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = #{,x[0]}")).getMessage()),
                () -> assertEquals("Invalid named parameter: #{,b}. Parameter name cannot be empty.",
                        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = #{,b} AND l = [?]")).getMessage()));
    }

    // ---- Comments, quotes, dollar-quoted strings, hash signs & trailing semicolons ----

    @Test
    public void parseStripsSingleAndMultipleTrailingSemicolons() {
        assertEquals("SELECT id FROM users WHERE id = ?", ParsedCql.parse("SELECT id FROM users WHERE id = ?;").parameterizedCql());
        assertEquals("SELECT id FROM users WHERE id = ?", ParsedCql.parse("SELECT id FROM users WHERE id = ?;;").parameterizedCql());
        assertEquals("SELECT id FROM users WHERE id = ?", ParsedCql.parse("SELECT id FROM users WHERE id = ? ; ; ").parameterizedCql());
    }

    @Test
    public void parseLeadingCommentsStillScanDataOperationParameters() {
        final ParsedCql doubleSlash = ParsedCql.parse("// lookup by id\nSELECT * FROM users WHERE id = :id");
        assertEquals(1, doubleSlash.parameterCount());
        assertEquals("id", doubleSlash.namedParameters().get(0));
        assertTrue(doubleSlash.parameterizedCql().endsWith("WHERE id = ?"), doubleSlash.parameterizedCql());

        final ParsedCql blockWithSlashes = ParsedCql.parse("/* comment containing // text\nstill a comment */\nSELECT * FROM users WHERE id = :id");
        assertEquals(1, blockWithSlashes.parameterCount());
        assertEquals("id", blockWithSlashes.namedParameters().get(0));
        assertTrue(blockWithSlashes.parameterizedCql().endsWith("WHERE id = ?"), blockWithSlashes.parameterizedCql());
    }

    @Test
    public void parseRemovingBlockCommentsPreservesTokenBoundaries() {
        assertParsed("SELECT a/*x*/FROM t WHERE a=:x-/*x*/-:y AND b=:b", "SELECT a FROM t WHERE a=?- -? AND b=?", "x", "y", "b");
        assertParsed("UPDATE t SET a=:x//* :ignored\n WHERE id=:id", "UPDATE t SET a=? WHERE id=?", "x", "id");
        assertParsed("UPDATE t SET a=1/ /*x*/ /2 WHERE id=:id", "UPDATE t SET a=1/ /2 WHERE id=?", "id");
    }

    @Test
    public void parseQuotedMarkersAndWellFormedCommentsPreservePredicates() {
        final ParsedCql query = ParsedCql.parse("DELETE FROM t WHERE tenant=:\"te\"\"nant\" /* :unused */ AND key=:'k''ey'/**/");
        assertEquals("DELETE FROM t WHERE tenant=? AND key=?", query.parameterizedCql());
        assertEquals(Map.of(0, "\"te\"\"nant\"", 1, "'k''ey'"), query.namedParameters());
    }

    @ParameterizedTest
    @ValueSource(strings = { "DELETE FROM t WHERE tenant=:tenant /* AND key=:key", "DELETE FROM t WHERE tenant=?/*/",
            "-- Keep comments\nUPDATE t SET age=42 WHERE id=? /* IF version=1" })
    public void parseUnterminatedBlockCommentInDataOperationThrows(final String query) {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(query));
        assertTrue(ex.getMessage().contains("unclosed CQL block comment"), ex::getMessage);
    }

    @Test
    public void parseKeepCommentsModePreservesBlockCommentsUnscanned() {
        final ParsedCql brace = ParsedCql.parse("-- Keep comments\nSELECT * FROM t WHERE a = :a /* { */ AND b = :b");
        assertEquals("SELECT * FROM t WHERE a = ? /* { */ AND b = ?", brace.parameterizedCql());
        assertEquals(2, brace.parameterCount());
        assertEquals("b", brace.namedParameters().get(1));

        final ParsedCql dollar = ParsedCql.parse("-- Keep comments\nSELECT * FROM t WHERE a = :a /* $$ */ AND b = :b");
        assertEquals("SELECT * FROM t WHERE a = ? /* $$ */ AND b = ?", dollar.parameterizedCql());
        assertEquals(2, dollar.parameterCount());

        final ParsedCql udt = ParsedCql.parse("-- Keep comments\nSELECT * FROM t WHERE a = :a /* {x::y} */ AND b = :b");
        assertEquals("SELECT * FROM t WHERE a = ? /* {x::y} */ AND b = ?", udt.parameterizedCql());
        assertEquals(2, udt.parameterCount());
        assertEquals("b", udt.namedParameters().get(1));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("commentAndLiteralQueries")
    public void parseCommentsDoNotExposeMarkersInsideQuotedValues(final String label, final String input, final String expected) {
        final ParsedCql parsed = ParsedCql.parse(input);
        assertEquals(expected, parsed.parameterizedCql());
        assertEquals(1, parsed.parameterCount());
        assertEquals(Map.of(0, "id"), parsed.namedParameters());
    }

    @Test
    public void parseBackslashesAndDoubledQuotesAreLiteralCqlCharacters() {
        for (final String literal : new String[] { "'C:\\'", "'C:\\\\'", "'a\\''b'", "'\\$$0$$//tail'", "'a\\b''{:fake}''c'" }) {
            final ParsedCql parsed = ParsedCql.parse("SELECT * FROM files WHERE path = " + literal + " AND id = :id");
            assertEquals("SELECT * FROM files WHERE path = " + literal + " AND id = ?", parsed.parameterizedCql());
            assertEquals(1, parsed.parameterCount());
            assertEquals("id", parsed.namedParameters().get(0));
        }

        final ParsedCql commented = ParsedCql.parse("UPDATE files SET path = 'C:\\' // comment with :unused\n WHERE id = #{id}");
        assertEquals("UPDATE files SET path = 'C:\\' WHERE id = ?", commented.parameterizedCql());
        assertEquals(1, commented.parameterCount());

        final ParsedCql identifier = ParsedCql.parse("SELECT \"path\\\" FROM files WHERE id = :id");
        assertEquals("SELECT \"path\\\" FROM files WHERE id = ?", identifier.parameterizedCql());
        assertEquals(1, identifier.parameterCount());
    }

    @Test
    public void parseDollarQuotedStringsKeepContentOpaque() {
        final ParsedCql whitespace = ParsedCql.parse("UPDATE t SET note = $$a    b\tc$$ WHERE id = :id");
        assertEquals("UPDATE t SET note = $$a    b\tc$$ WHERE id = ?", whitespace.parameterizedCql());
        assertEquals(1, whitespace.parameterCount());
        assertEquals("id", whitespace.namedParameters().get(0));

        final ParsedCql quotes = ParsedCql.parse("UPDATE t SET note = $$it's \"x\" [y$$ WHERE id = #{id}");
        assertEquals("UPDATE t SET note = $$it's \"x\" [y$$ WHERE id = ?", quotes.parameterizedCql());
        assertEquals(1, quotes.parameterCount());
        assertEquals("id", quotes.namedParameters().get(0));

        final ParsedCql comments = ParsedCql.parse("UPDATE t SET note = $$Issue #5 -- see /* x$$ WHERE id = ?");
        assertEquals("UPDATE t SET note = $$Issue #5 -- see /* x$$ WHERE id = ?", comments.parameterizedCql());
        assertEquals(1, comments.parameterCount());

        final ParsedCql markers = ParsedCql.parse("UPDATE t SET note = $$literal :named ? #{ibatis}$$ WHERE id = :id");
        assertEquals("UPDATE t SET note = $$literal :named ? #{ibatis}$$ WHERE id = ?", markers.parameterizedCql());
        assertEquals(1, markers.parameterCount());
        assertEquals("id", markers.namedParameters().get(0));

        final ParsedCql brace = ParsedCql.parse("UPDATE t SET note = $$open { brace$$ WHERE id = :id");
        assertEquals(1, brace.parameterCount());
        assertEquals("id", brace.namedParameters().get(0));
        assertTrue(brace.parameterizedCql().endsWith("WHERE id = ?"), brace.parameterizedCql());

        final ParsedCql insideQuotes = ParsedCql.parse("UPDATE t SET a = 'x$$0$$y', b = $$z  z$$ WHERE id = :id");
        assertEquals("UPDATE t SET a = 'x$$0$$y', b = $$z  z$$ WHERE id = ?", insideQuotes.parameterizedCql());
        assertEquals(1, insideQuotes.parameterCount());
        assertEquals("id", insideQuotes.namedParameters().get(0));

        assertParsed("UPDATE t SET note = $$ open $ WHERE id = :id", "UPDATE t SET note = $$ open $ WHERE id = :id");
        assertParsed("SELECT * FROM t WHERE x = :x AND y = $$ open $ rest", "SELECT * FROM t WHERE x = ? AND y = $$ open $ rest", "x");
        assertParsed("SELECT \"a\"\"b\" // c\nFROM t WHERE id = :id", "SELECT \"a\"\"b\" FROM t WHERE id = ?", "id");
        assertParsed("UPDATE t SET note = $$v$$ // c\nWHERE id = :id", "UPDATE t SET note = $$v$$ WHERE id = ?", "id");
        assertParsed("UPDATE t SET note = $$v // c\nWHERE id = :id", "UPDATE t SET note = $$v // c\nWHERE id = :id");
        assertParsed("SELECT a / b FROM t WHERE id = :id // eof comment", "SELECT a / b FROM t WHERE id = ?", "id");
        assertParsed("SELECT * FROM t -- tbl\n // here\nWHERE id = :id /* block */", "SELECT * FROM t WHERE id = ?", "id");
        assertParsed("SELECT * FROM t /* b */ WHERE id = :id // done", "SELECT * FROM t WHERE id = ?", "id");
    }

    @Test
    public void parseBareHashIsNotAComment() {
        assertAll(() -> {
            final ParsedCql parsed = ParsedCql.parse("DELETE FROM t WHERE k = ? # AND c = ?");
            assertEquals("DELETE FROM t WHERE k = ? # AND c = ?", parsed.parameterizedCql());
            assertEquals(2, parsed.parameterCount());
            assertTrue(parsed.namedParameters().isEmpty());
        }, () -> assertParsed("DELETE FROM t WHERE k = :k #AND c = :c\n IF EXISTS", "DELETE FROM t WHERE k = ? #AND c = ? IF EXISTS", "k", "c"),
                () -> assertParsed("UPDATE t SET l = l + [:a] WHERE k = :k # AND c = :c", "UPDATE t SET l = l + [?] WHERE k = ? # AND c = ?", "a", "k", "c"),
                () -> assertParsed("SELECT * FROM t WHERE a = #{a} # AND b = #{b}", "SELECT * FROM t WHERE a = ? # AND b = ?", "a", "b"), () -> {
                    final ParsedCql parsed = ParsedCql.parse("# note\nSELECT * FROM t WHERE a = :a");
                    assertEquals("# note\nSELECT * FROM t WHERE a = :a", parsed.parameterizedCql());
                    assertEquals(0, parsed.parameterCount());
                }, () -> assertParsed("SELECT * FROM t WHERE a = #{a} AND b = #{ b }", "SELECT * FROM t WHERE a = ? AND b = ?", "a", "b"),
                () -> assertParsed("UPDATE t SET m = {#{k}:#{v}} WHERE id = #{id}", "UPDATE t SET m = {?:?} WHERE id = ?", "k", "v", "id"),
                () -> assertParsed("SELECT * FROM t WHERE a = '#' AND b = $$#$$ AND c = \"#\" AND d = :d -- # x\n AND e = :e /* # */",
                        "SELECT * FROM t WHERE a = '#' AND b = $$#$$ AND c = \"#\" AND d = ? AND e = ?", "d", "e"),
                () -> assertEquals("SELECT * FROM t WHERE a = '#' AND b = ?", ParsedCql.parse("SELECT * FROM t WHERE a = '#' AND b = ?").parameterizedCql()));
    }

    @Test
    public void parseBareHashRemainsLiteralWhenAllNonAsciiCharactersAppearInComment() {
        final StringBuilder sb = new StringBuilder();

        for (int ch = 0x80; ch <= Character.MAX_VALUE; ch++) {
            if (!Character.isSurrogate((char) ch)) {
                sb.append((char) ch);
            }
        }

        final String comment = " /* " + sb + " */";
        final ParsedCql hash = ParsedCql.parse("DELETE FROM t WHERE k = ? # AND c = ?" + comment);
        assertAll(() -> assertEquals("DELETE FROM t WHERE k = ? # AND c = ?", hash.parameterizedCql()), () -> assertEquals(2, hash.parameterCount()),
                () -> assertEquals(1, ParsedCql.parse("SELECT * FROM t WHERE a = #{a}" + comment).parameterCount()),
                () -> assertEquals("CREATE TABLE t (k int PRIMARY KEY) # x" + comment,
                        ParsedCql.parse("CREATE TABLE t (k int PRIMARY KEY) # x" + comment).parameterizedCql()));
    }

    @ParameterizedTest
    @ValueSource(strings = { "\uE000", "\uE001", "\uE002", "\uF8FF" })
    public void parsePrivateUseCharactersRemainLiteralText(final String character) {
        final ParsedCql parsed = ParsedCql.parse("SELECT '" + character + "' FROM t WHERE id = :id");
        assertEquals("SELECT '" + character + "' FROM t WHERE id = ?", parsed.parameterizedCql());
        assertEquals(1, parsed.parameterCount());
        assertEquals("id", parsed.namedParameters().get(0));
    }

    @Test
    public void parsePrivateUseCharactersRemainLiteralAlongsideBrackets() {
        final ParsedCql parsed = ParsedCql.parse("UPDATE t SET l = [?, ?] WHERE id = ? AND n = '\uE000\uE001\uE002\uE003'");
        assertEquals("UPDATE t SET l = [?, ?] WHERE id = ? AND n = '\uE000\uE001\uE002\uE003'", parsed.parameterizedCql());
        assertEquals(3, parsed.parameterCount());
    }

    @Test
    public void parseRejectsLeadingColonGluedDollarQuoteAndEmptyQuotedMarkers() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = ::")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = ::foo")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET m = {f:::} WHERE id = :id")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET m = {f::")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :x$$foo$$")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :$$foo$$")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :\"\"")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :''")), () -> {
                    final ParsedCql validMap = ParsedCql.parse("UPDATE t SET m = {'k':$$v$$, :k2:$$v2$$} WHERE id = :id");
                    assertEquals("UPDATE t SET m = {'k':$$v$$, ?:$$v2$$} WHERE id = ?", validMap.parameterizedCql());
                    assertEquals(Map.of(0, "k2", 1, "id"), validMap.namedParameters());
                }, () -> {
                    final ParsedCql singleQuoted = ParsedCql.parse("SELECT * FROM t WHERE a = :'k''ey'");
                    assertEquals("SELECT * FROM t WHERE a = ?", singleQuoted.parameterizedCql());
                    assertEquals(Map.of(0, "'k''ey'"), singleQuoted.namedParameters());
                });
    }

    @ParameterizedTest
    @ValueSource(strings = { "SELECT * FROM t WHERE id = : k", "SELECT * FROM t WHERE id = :\tk AND b = 1", "SELECT * FROM t WHERE id IN (: a, : b)" })
    public void parseRejectsMarkerWithWhitespaceAfterColonWithHint(final String cql) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(cql), cql);
        assertTrue(e.getMessage().contains("Parameter name cannot be empty"), e.getMessage());
        assertTrue(e.getMessage().contains("write the name right after the ':'"), e.getMessage());
        assertEquals(1, ParsedCql.parse("SELECT * FROM t WHERE id = :k").parameterCount());
    }

    // ---- Caching, admission limits & shutdown resilience ----

    @Test
    public void parseCachesIdenticalCql() {
        final String cql = "SELECT * FROM cache_test_users WHERE id = ? AND age > ?";
        final ParsedCql p1 = ParsedCql.parse(cql);
        final ParsedCql p2 = ParsedCql.parse(cql);
        assertSame(p1, p2);
    }

    @Test
    public void parseCanonicalPositionalQueriesShareTextAndEmptyMetadata() {
        final ParsedCql first = ParsedCql.parse("SELECT * FROM shared_text_one WHERE id = ?");
        final ParsedCql second = ParsedCql.parse("SELECT * FROM shared_text_two WHERE id = ?");
        final ParsedCql ddl = ParsedCql.parse("CREATE TABLE shared_text_ddl (id int PRIMARY KEY)");
        assertSame(first.originalCql(), first.parameterizedCql());
        assertSame(first.namedParameters(), second.namedParameters());
        assertSame(first.namedParameters(), ddl.namedParameters());
        assertTrue(first.namedParameters().isEmpty());
    }

    @Test
    public void parseOversizedAndDenseQueriesBypassCache() {
        final String query = "SELECT '" + "x".repeat(70_000) + "' FROM t WHERE id=:id";
        final ParsedCql first = ParsedCql.parse(query);
        final ParsedCql second = ParsedCql.parse(query);
        assertNotSame(first, second);
        assertEquals(first, second);
        assertEquals(query.replace(":id", "?"), first.parameterizedCql());
        assertEquals("id", first.namedParameters().get(0));

        final String padded = " ".repeat(70_000) + "SELECT * FROM padded_cache_key WHERE id=?";
        assertNotSame(ParsedCql.parse(padded), ParsedCql.parse(padded));

        final String dense = "SELECT * FROM dense_cache_key WHERE id IN (" + ":id,".repeat(8_000) + ":last)";
        final ParsedCql denseFirst = ParsedCql.parse(dense);
        assertNotSame(denseFirst, ParsedCql.parse(dense));
        assertEquals(8_001, denseFirst.parameterCount());
        assertEquals("last", denseFirst.namedParameters().get(8_000));
    }

    @Test
    public void parseWithOpenCacheReusesEntryAndSkipsOversizedInput() {
        final KeyedObjectPool<String, PoolableAdapter<ParsedCql>> cache = PoolFactory.createKeyedObjectPool(10, 60_000);

        try {
            final String cql = "SELECT * FROM open_cache_t WHERE id = ?";
            final ParsedCql first = ParsedCql.parse(cql, cache);
            final String oversized = "SELECT * FROM open_cache_t WHERE id = ?" + " ".repeat(5_000);

            assertAll(() -> assertSame(first, ParsedCql.parse(cql, cache)), () -> assertEquals(first, ParsedCql.parse(oversized, cache)),
                    () -> assertEquals(1, cache.size()));
        } finally {
            cache.close();
        }
    }

    @Test
    public void parseWithClosedCacheParsesUncached() {
        final KeyedObjectPool<String, PoolableAdapter<ParsedCql>> cache = PoolFactory.createKeyedObjectPool(10, 60_000);
        cache.close();

        final String cql = "SELECT * FROM closed_cache_t WHERE id = :id";
        final ParsedCql parsed = ParsedCql.parse(cql, cache);

        assertAll(() -> assertEquals("SELECT * FROM closed_cache_t WHERE id = ?", parsed.parameterizedCql()),
                () -> assertEquals("id", parsed.namedParameters().get(0)), () -> assertEquals(parsed, ParsedCql.parse(cql, null)),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = ? AND b = :b", cache)));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void parseWithCacheClosingConcurrentlyReturnsParsedStatement() {
        final KeyedObjectPool<String, PoolableAdapter<ParsedCql>> cache = mock(KeyedObjectPool.class);
        when(cache.isClosed()).thenReturn(false);
        when(cache.get(any())).thenThrow(new IllegalStateException("get closed"));
        when(cache.put(any(), any())).thenThrow(new IllegalStateException("put closed"));

        final ParsedCql parsed = ParsedCql.parse("SELECT a FROM t WHERE id = :id", cache);

        assertEquals("SELECT a FROM t WHERE id = ?", parsed.parameterizedCql());
        assertEquals("SELECT a FROM t WHERE id = :id", parsed.originalCql());
        assertEquals(1, parsed.parameterCount());
        assertEquals("id", parsed.namedParameters().get(0));
    }

    @Test
    public void createCacheReturnsNullOnRuntimeOrLinkageFailureAndPropagatesFatalErrors() {
        assertAll(() -> assertNull(ParsedCql.createCache(() -> {
            throw new IllegalStateException("Shutdown in progress");
        })), () -> assertNull(ParsedCql.createCache(() -> {
            throw new ExceptionInInitializerError(new IllegalStateException("Shutdown in progress"));
        })));

        final OutOfMemoryError failure = new OutOfMemoryError("synthetic");
        assertSame(failure, assertThrows(OutOfMemoryError.class, () -> ParsedCql.createCache(() -> {
            throw failure;
        })));
    }

    // ---- originalCql(), hashCode(), equals(), toString() ----

    @Test
    public void originalCqlTrimsSurroundingWhitespace() {
        final ParsedCql parsed = ParsedCql.parse("   SELECT * FROM users_original_cql_trim WHERE id = ?   ");
        assertEquals("SELECT * FROM users_original_cql_trim WHERE id = ?", parsed.originalCql());
    }

    @Test
    public void equalsAndHashCodeCompareTrimmedOriginalCql() {
        final ParsedCql a = ParsedCql.parse("SELECT 1 FROM equals_same_cql_a WHERE id = ?");
        final ParsedCql b = ParsedCql.parse("   SELECT 1 FROM equals_same_cql_a WHERE id = ?   ");
        final ParsedCql c = ParsedCql.parse("SELECT 2 FROM equals_diff_b WHERE id = ?");

        assertTrue(a.equals(a));
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertFalse(a.equals(c));
        assertFalse(a.equals("not a ParsedCql"));
        assertFalse(a.equals(null));
    }

    @Test
    public void toStringIncludesOriginalAndParameterizedCql() {
        final ParsedCql parsed = ParsedCql.parse("SELECT 1 FROM tostring_test");
        final String text = parsed.toString();
        assertTrue(text.contains("[cql]"), text);
        assertTrue(text.contains("[parameterizedCql]"), text);
        assertTrue(text.contains("tostring_test"), text);
    }

    // ---- Helpers ----

    static Stream<Arguments> commentAndLiteralQueries() {
        final List<String> prefixes = List.of("", "// leading :ignored\r\n", "-- leading // :ignored\n", "/* leading // :ignored */\n");
        final List<String> literals = List.of("'O''Brien // :ignored'", "$$ // text :ignored ? #{ignored} $$", "'http://host/path'", "['http://host', 'x''y']");
        return prefixes.stream()
                .flatMap(prefix -> literals.stream()
                        .map(literal -> Arguments.of(prefix.replace("\r", "\\r").replace("\n", "\\n") + literal,
                                prefix + "UPDATE items SET value = " + literal + " WHERE id = :id // trailing :ignored",
                                "UPDATE items SET value = " + literal + " WHERE id = ?")));
    }

    private static void assertParsed(final String cql, final String expectedCql, final String... expectedNames) {
        final ParsedCql parsed = ParsedCql.parse(cql);
        assertEquals(expectedCql, parsed.parameterizedCql(), cql);
        assertEquals(expectedNames.length, parsed.parameterCount(), cql);
        assertEquals(expectedNames.length, parsed.namedParameters().size(), cql);

        for (int i = 0; i < expectedNames.length; i++) {
            assertEquals(expectedNames[i], parsed.namedParameters().get(i), cql);
        }
    }
}
