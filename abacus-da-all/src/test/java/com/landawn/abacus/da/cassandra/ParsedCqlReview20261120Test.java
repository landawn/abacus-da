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
 * Review 2026-11-20: backtick-glued native markers and backslash handling in quoted marker names inside braces.
 */
class ParsedCqlReview20261120Test {

    /**
     * Only a bare {@code :} or a depth &gt; 0 {@code ::} right before a backtick used to be rejected. With backticks masked, a marker
     * NAME glued to a backtick would get a bogus name and leave the backtick text in the CQL ({@code a = :x`y`} would become
     * {@code a = ?`y`} named {@code x}; {@code ::`x`} would be named {@code :}; {@code :x::`y`} {@code x::}), which Cassandra
     * rejects at prepare; read without the mask, such a marker was a plain {@code ?} named {@code x`y`}, which no parameter
     * name matches. Every such form now fails like {@code :`x`}.
     */
    @ParameterizedTest
    @ValueSource(strings = { "SELECT * FROM t WHERE a = :x`y`", "SELECT * FROM t WHERE a = ::`x`", "SELECT * FROM t WHERE a = :x::`y`",
            "UPDATE t SET u = {f: 1 + ::`x`} WHERE id = 1", "UPDATE t SET u = {f::x`y`} WHERE id = 1", "UPDATE t SET u = {-:k::x`y`} WHERE id = 1",
            "UPDATE t SET u = {-:k`x`: 1} WHERE id = 1", "UPDATE t SET u = {{f: :x}::y`z`} WHERE id = 1", "SELECT * FROM t WHERE a = :\"a\"`y`",
            "SELECT * FROM t WHERE m[:x`y`] = 1", "SELECT * FROM t WHERE (a) = (:x`y`)", "UPDATE t SET l = l + [:x`y`] WHERE id = 1",
            "UPDATE t SET u = {f: -:x`y`} WHERE id = 1", "SELECT * FROM t WHERE a = :a AND b = `:x`", "SELECT * FROM t WHERE a = :x`" })
    void nativeMarkerNameGluedToBacktickIsRejected(final String cql) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(cql));

        assertTrue(e.getMessage().contains("Backtick-quoted parameter names are not supported"), cql + " -> " + e.getMessage());
    }

    /** The message shows the marker text before the backtick, unmasked. */
    @Test
    void backtickGluedMarkerMessageShowsTheMarker() {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :x`y`")).getMessage()
                .startsWith("Invalid named parameter: :x`...`."));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET u = {f::x`y`} WHERE id = 1")).getMessage()
                .startsWith("Invalid named parameter: :x`...`."));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :`x`")).getMessage()
                .startsWith("Invalid named parameter: :`...`."));
    }

    /** Neighbours that must keep working: a backtick that is not glued to a marker name is ordinary text. */
    @Test
    void backtickNotGluedToAMarkerNameIsOrdinaryText() {
        assertParsed("SELECT * FROM t WHERE a = :x `y`", "SELECT * FROM t WHERE a = ? `y`", "x");
        assertParsed("UPDATE t SET u = {f: :x}`y` WHERE id = 1", "UPDATE t SET u = {f: ?}`y` WHERE id = 1", "x");
        assertParsed("UPDATE t SET u = {-:k:`x`} WHERE id = 1", "UPDATE t SET u = {-?:`x`} WHERE id = 1", "k");
        assertParsed("SELECT * FROM t WHERE a = :a AND c = `x`", "SELECT * FROM t WHERE a = ? AND c = `x`", "a");
        assertParsed("SELECT * FROM t WHERE a = $$`$$ AND c = :c", "SELECT * FROM t WHERE a = $$`$$ AND c = ?", "c");
        assertParsed("SELECT * FROM t WHERE a = :x/* ` */", "SELECT * FROM t WHERE a = ?", "x");
        assertParsed("UPDATE t SET u = {f:: `x`} WHERE id = 1", "UPDATE t SET u = {f:: `x`} WHERE id = 1");

        // a '?' between backticks is still counted, so the styles are mixed
        final IllegalArgumentException mixed = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :a AND b = `?`"));
        assertTrue(mixed.getMessage().startsWith("Cannot mix parameter styles"), mixed.getMessage());
    }

    /**
     * Guard pinning the documented rule (unchanged by this change): inside {@code #{...}} backticks are part of the MyBatis
     * property name, so {@code #{`x`}} is named {@code `x`} just as {@code #{a`b}} is named {@code a`b}; the whole marker
     * becomes {@code ?}.
     */
    @Test
    void backticksInsideMyBatisMarkerArePartOfTheName() {
        assertParsed("SELECT * FROM t WHERE a = #{`x`}", "SELECT * FROM t WHERE a = ?", "`x`");
        assertParsed("SELECT * FROM t WHERE a = #{a`b} AND c = #{c}", "SELECT * FROM t WHERE a = ? AND c = ?", "a`b", "c");
        assertParsed("UPDATE t SET u = {f:#{`x`}} WHERE id = 1", "UPDATE t SET u = {f:?} WHERE id = 1", "`x`");
        assertParsed("SELECT * FROM t WHERE a = #{x,jdbcType=`V`}", "SELECT * FROM t WHERE a = ?", "x");
    }

    /**
     * Guard (correct on an intermediate version of this change; the earlier code kept the doubled backslash the tokenizer works with, naming the markers {@code "a\\b"}):
     * a quoted marker name inside braces, glued to a field separator or used as a map key after an operator, keeps its
     * single backslash.
     */
    @Test
    void quotedMarkerNameInBracesKeepsItsSingleBackslash() {
        assertParsed("UPDATE t SET u = {f::\"a\\b\"} WHERE id = 1", "UPDATE t SET u = {f:?} WHERE id = 1", "\"a\\b\"");
        assertParsed("UPDATE t SET u = {-:\"a\\b\": 1} WHERE id = 1", "UPDATE t SET u = {-?: 1} WHERE id = 1", "\"a\\b\"");
        assertParsed("UPDATE t SET u = {f: :\"a\\b\"} WHERE id = 1", "UPDATE t SET u = {f: ?} WHERE id = 1", "\"a\\b\"");
        assertParsed("UPDATE t SET u = {f::\"a\\\\b\", g::x} WHERE id = 1", "UPDATE t SET u = {f:?, g:?} WHERE id = 1", "\"a\\\\b\"", "x");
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
