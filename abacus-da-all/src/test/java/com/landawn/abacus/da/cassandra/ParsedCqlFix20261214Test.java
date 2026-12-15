/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * {@link ParsedCql}: SqlParser keeps a quote glued to the word before it, so a string literal or quoted identifier glued to a
 * native named marker ({@code :x'a'}) arrived in the marker's token, and the unquoted name ran on into it. The literal vanished
 * from the CQL and became part of the parameter name ({@code a = :x'a' AND b = :y} became {@code a = ? AND b = ?} with the names
 * {@code x'a'} and {@code y}): positional values ran a different statement, and a Map was asked for a key it cannot hold. Such a
 * marker is now rejected, as a backtick glued to a marker name already was. A native marker that starts an entry of a
 * <code>&#123;...&#125;</code> literal (a map key or set element: {@code {:k: 'v'}}, {@code tags + {:tag}}) is now a parameter.
 */
class ParsedCqlFix20261214Test {

    @ParameterizedTest
    @ValueSource(strings = { "SELECT * FROM t WHERE a = :x'a' AND b = :y", "SELECT * FROM t WHERE a = :x\"a\"", "SELECT * FROM t WHERE a IN :x'a'",
            "SELECT * FROM t WHERE (a, b) = (:x'1', :y)", "UPDATE t SET u = {f: :x'a'} WHERE id = 1", "UPDATE t SET u = {f::x'a'} WHERE id = 1",
            "UPDATE t SET u = {-:k'a': 1} WHERE id = 1", "UPDATE t SET l = l + [:x\"q\"] WHERE id = 1", "UPDATE t SET u = {f::x\"a\"} WHERE id = 1",
            "UPDATE t SET u = {-:k::v'a'} WHERE id = 1", "SELECT * FROM t WHERE m[:x'a'] = 1", "SELECT * FROM t WHERE a = ::x'a'",
            "SELECT * FROM t WHERE a = :x'a''b'", "UPDATE t SET u = {f: 1 + :x'a'} WHERE id = 1", "INSERT INTO t (a) VALUES (:x'a')" })
    void nativeMarkerNameGluedToAQuoteIsRejected(final String cql) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(cql), cql);

        assertTrue(e.getMessage().contains("An unquoted parameter name cannot contain ' or \""), cql + " -> " + e.getMessage());
    }

    /** The message names the marker with its glued literal, as written. */
    @Test
    void quoteGluedMarkerMessageShowsTheMarker() {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :x'a' AND b = :y")).getMessage()
                .startsWith("Invalid named parameter: :x'a'. "));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET u = {f::x\"a\"} WHERE id = 1")).getMessage()
                .startsWith("Invalid named parameter: :x\"a\". "));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET u = {-:k'a': 1} WHERE id = 1")).getMessage()
                .startsWith("Invalid named parameter: :k'a'. "));
        // brackets are masked while parsing; the message shows them as written
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET l = l + [:x'a'] WHERE id = 1")).getMessage()
                .startsWith("Invalid named parameter: :x'a'. "));
    }

    /** Guard: quoted marker names, and quotes that are not part of a marker's unquoted name, keep working. */
    @Test
    void quotedNamesAndQuotesOutsideTheNameAreUnaffected() {
        assertParsed("SELECT * FROM t WHERE a = :\"x\\y\" AND b = :'m\\n'", "SELECT * FROM t WHERE a = ? AND b = ?", "\"x\\y\"", "'m\\n'");
        assertParsed("SELECT * FROM t WHERE a = :x AND b = 'it''s'", "SELECT * FROM t WHERE a = ? AND b = 'it''s'", "x");
        assertParsed("UPDATE t SET u = {f::\"a\"} WHERE id = 1", "UPDATE t SET u = {f:?} WHERE id = 1", "\"a\"");
        assertParsed("UPDATE t SET u = {-:k:'a'} WHERE id = 1", "UPDATE t SET u = {-?:'a'} WHERE id = 1", "k");
        assertParsed("UPDATE t SET m = m + {{f: :x}:'v'} WHERE id = 1", "UPDATE t SET m = m + {{f: ?}:'v'} WHERE id = 1", "x");
        assertParsed("SELECT * FROM t WHERE a = #{map['k']}", "SELECT * FROM t WHERE a = ?", "map['k']");
        assertParsed("SELECT * FROM t WHERE a = 'x:y' AND b = :b", "SELECT * FROM t WHERE a = 'x:y' AND b = ?", "b");
    }

    /**
     * A native marker that starts an entry of a <code>&#123;...&#125;</code> literal, right after its <code>&#123;</code> or a
     * {@code ,}, is a map key or set element marker (the CQL grammar accepts a bind marker there, as for the map values and list
     * elements already rewritten). It was left in the CQL and not counted, so named binding never supplied its value.
     */
    @Test
    void nativeMarkerStartingALiteralEntryIsAParameter() {
        assertParsed("UPDATE t SET m = {:k:'v'} WHERE id = :id", "UPDATE t SET m = {?:'v'} WHERE id = ?", "k", "id");
        assertParsed("UPDATE t SET m = {'a':'b', :k:'v'} WHERE id = 1", "UPDATE t SET m = {'a':'b', ?:'v'} WHERE id = 1", "k");
        assertParsed("UPDATE t SET m = {:k: 'v'} WHERE id = 1", "UPDATE t SET m = {?: 'v'} WHERE id = 1", "k");
        assertParsed("UPDATE t SET m = { :k : 'v' } WHERE id = 1", "UPDATE t SET m = { ? : 'v' } WHERE id = 1", "k");
        assertParsed("UPDATE t SET m = {:k: :v} WHERE id = 1", "UPDATE t SET m = {?: ?} WHERE id = 1", "k", "v");
        assertParsed("UPDATE t SET m = {:k::v} WHERE id = 1", "UPDATE t SET m = {?:?} WHERE id = 1", "k", "v");
        assertParsed("UPDATE t SET m = m + {:k:1,:k2:2} WHERE id = 1", "UPDATE t SET m = m + {?:1,?:2} WHERE id = 1", "k", "k2");
        assertParsed("UPDATE t SET m = {'a': 1, :k: 2} WHERE id = 1", "UPDATE t SET m = {'a': 1, ?: 2} WHERE id = 1", "k");
        assertParsed("UPDATE t SET m = {:k:$$v$$} WHERE id = 1", "UPDATE t SET m = {?:$$v$$} WHERE id = 1", "k");
        assertParsed("UPDATE t SET m = {:\"K\": 'v'} WHERE id = 1", "UPDATE t SET m = {?: 'v'} WHERE id = 1", "\"K\"");
        assertParsed("UPDATE t SET m = {:k: {f: :x}} WHERE id = 1", "UPDATE t SET m = {?: {f: ?}} WHERE id = 1", "k", "x");
        assertParsed("UPDATE t SET tags = tags + {:tag} WHERE id = :id", "UPDATE t SET tags = tags + {?} WHERE id = ?", "tag", "id");
        assertParsed("UPDATE t SET s = {:a, :b} WHERE id = 1", "UPDATE t SET s = {?, ?} WHERE id = 1", "a", "b");
        assertParsed("INSERT INTO t (id, m) VALUES (:id, {:k::v})", "INSERT INTO t (id, m) VALUES (?, {?:?})", "id", "k", "v");
        assertParsed("SELECT * FROM t WHERE m = {:k: 'v'} ALLOW FILTERING", "SELECT * FROM t WHERE m = {?: 'v'} ALLOW FILTERING", "k");
        // the quote rule applies to such a key as to any other unquoted marker name
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET m = {:k'a': 1} WHERE id = 1")).getMessage()
                .startsWith("Invalid named parameter: :k'a'. "));
        // such a key now counts as a native marker, so mixing it with #{...} in one statement is rejected as mixed styles
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET m = {:k: #{v}} WHERE id = 1"));
    }

    /** Guard: what is not a marker starting a literal entry is left as it was. */
    @Test
    void colonTokensThatDoNotStartALiteralEntryAreUnaffected() {
        assertParsed("UPDATE t SET u = {f::x, g::y} WHERE id = 1", "UPDATE t SET u = {f:?, g:?} WHERE id = 1", "x", "y");
        assertParsed("UPDATE t SET u = {f: :x} WHERE id = 1", "UPDATE t SET u = {f: ?} WHERE id = 1", "x");
        assertParsed("UPDATE t SET u = {f:1} WHERE id = 1", "UPDATE t SET u = {f:1} WHERE id = 1");
        assertParsed("UPDATE t SET m = {1 :2} WHERE id = 1", "UPDATE t SET m = {1 :2} WHERE id = 1");
        assertParsed("UPDATE t SET m = {b: 3, :2} WHERE id = :id", "UPDATE t SET m = {b: 3, :2} WHERE id = ?", "id");
        assertParsed("UPDATE t SET m = {#{k}: 'v'} WHERE id = #{id}", "UPDATE t SET m = {?: 'v'} WHERE id = ?", "k", "id");
        assertParsed("UPDATE t SET m = {'{:k}': 'v'} WHERE id = :id", "UPDATE t SET m = {'{:k}': 'v'} WHERE id = ?", "id");
        assertParsed("UPDATE t SET m = {-:k: 1} WHERE id = 1", "UPDATE t SET m = {-?: 1} WHERE id = 1", "k");
        assertParsed("UPDATE t SET u = {loc: (:lat, :lon)} WHERE id = 1", "UPDATE t SET u = {loc: (?, ?)} WHERE id = 1", "lat", "lon");
    }

    private static void assertParsed(final String cql, final String expectedCql, final String... expectedNames) {
        final ParsedCql parsed = ParsedCql.parse(cql);
        assertEquals(expectedCql, parsed.parameterizedCql(), cql);
        assertEquals(expectedNames.length, parsed.parameterCount(), cql);

        final Map<Integer, String> namedParameters = parsed.namedParameters();
        final List<String> names = new ArrayList<>();

        for (int i = 0; i < namedParameters.size(); i++) {
            names.add(namedParameters.get(i));
        }

        assertEquals(List.of(expectedNames), names, cql);
    }
}
