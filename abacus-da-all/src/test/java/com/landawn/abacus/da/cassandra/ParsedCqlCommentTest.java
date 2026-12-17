package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class ParsedCqlCommentTest {

    @Test
    void compactNativeMarkersAfterCqlKeywordsStayInBindOrder() {
        final ParsedCql query = ParsedCql.parse("SELECT:answer FROM t WHERE id in:ids AND attrs CONTAINS KEY:key LIMIT:count");
        assertEquals("SELECT? FROM t WHERE id in? AND attrs CONTAINS KEY? LIMIT?", query.parameterizedCql());
        assertEquals(Map.of(0, "answer", 1, "ids", 2, "key", 3, "count"), query.namedParameters());

        final ParsedCql update = ParsedCql.parse("UPDATE t USING TIMESTAMP:instant AND TTL:ttl SET note=:note WHERE id=:id");
        assertEquals("UPDATE t USING TIMESTAMP? AND TTL? SET note=? WHERE id=?", update.parameterizedCql());
        assertEquals(Map.of(0, "instant", 1, "ttl", 2, "note", 3, "id"), update.namedParameters());
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE id IN:ids AND kind=?"));
    }

    @Test
    void compactMyBatisMarkersFollowWholeKeywordsButDoNotRewriteLiteralKeys() {
        final ParsedCql query = ParsedCql.parse("SELECT * FROM t WHERE id IN#{ids} LIMIT#{count}");
        assertEquals("SELECT * FROM t WHERE id IN? LIMIT?", query.parameterizedCql());
        assertEquals(Map.of(0, "ids", 1, "count"), query.namedParameters());

        final ParsedCql literal = ParsedCql.parse("UPDATE t SET thing={ttl:5,key:'x',timestamp:7} WHERE id=:id");
        assertEquals("UPDATE t SET thing={ttl:5,key:'x',timestamp:7} WHERE id=?", literal.parameterizedCql());
        assertEquals(Map.of(0, "id"), literal.namedParameters());
        assertEquals(0, ParsedCql.parse("SELECT myLimit:value FROM t").parameterCount());
    }

    @ParameterizedTest
    @ValueSource(strings = { "DELETE FROM t WHERE tenant=:\"tenant AND key=:key", "DELETE FROM t WHERE tenant=:'tenant AND key=:key",
            "UPDATE t SET age=42 WHERE tenant=:\"te\"\"nant IF version=1", "UPDATE t SET address={city::\"city} WHERE id=:id" })
    void unterminatedQuotedMarkerCannotAbsorbTheRestOfAStatement(final String query) {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(query));
        assertTrue(ex.getMessage().contains("unclosed quoted parameter name"), ex::getMessage);
    }

    @ParameterizedTest
    @ValueSource(strings = { "DELETE FROM t WHERE tenant=:tenant /* AND key=:key", "DELETE FROM t WHERE tenant=?/*/",
            "-- Keep comments\nUPDATE t SET age=42 WHERE id=? /* IF version=1" })
    void unterminatedBlockCommentCannotRemoveAPredicate(final String query) {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(query));
        assertTrue(ex.getMessage().contains("unclosed CQL block comment"), ex::getMessage);
    }

    @Test
    void dollarQuotedMapKeyCannotEndAMyBatisMarkerOrStartItsOptions() {
        final ParsedCql query = ParsedCql.parse("UPDATE t SET title=#{props[$$first}, ? :id$$],jdbcType=VARCHAR} WHERE id=#{id}");
        assertEquals("UPDATE t SET title=? WHERE id=?", query.parameterizedCql());
        assertEquals(Map.of(0, "props[$$first}, ? :id$$]", 1, "id"), query.namedParameters());
    }

    @Test
    void quotedMarkersAndWellFormedCommentsPreservePredicates() {
        final ParsedCql query = ParsedCql.parse("DELETE FROM t WHERE tenant=:\"te\"\"nant\" /* :unused */ AND key=:'k''ey'/**/");
        assertEquals("DELETE FROM t WHERE tenant=? AND key=?", query.parameterizedCql());
        assertEquals(Map.of(0, "\"te\"\"nant\"", 1, "'k''ey'"), query.namedParameters());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("queries")
    void commentsDoNotExposeMarkersInsideQuotedValues(final String label, final String input, final String expected) {
        final ParsedCql parsed = ParsedCql.parse(input);
        assertEquals(expected, parsed.parameterizedCql());
        assertEquals(1, parsed.parameterCount());
        assertEquals(Map.of(0, "id"), parsed.namedParameters());
    }

    static Stream<Arguments> queries() {
        final List<String> prefixes = List.of("", "// leading :ignored\r\n", "-- leading // :ignored\n", "/* leading // :ignored */\n");
        final List<String> literals = List.of("'O''Brien // :ignored'", "$$ // text :ignored ? #{ignored} $$", "'http://host/path'", "['http://host', 'x''y']");
        return prefixes.stream()
                .flatMap(prefix -> literals.stream()
                        .map(literal -> Arguments.of(prefix.replace("\r", "\\r").replace("\n", "\\n") + literal,
                                prefix + "UPDATE items SET value = " + literal + " WHERE id = :id // trailing :ignored",
                                "UPDATE items SET value = " + literal + " WHERE id = ?")));
    }
}
