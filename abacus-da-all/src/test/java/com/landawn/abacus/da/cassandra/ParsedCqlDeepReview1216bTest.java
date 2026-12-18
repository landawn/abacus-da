/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Random;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Deep review 2026-12-16b of the direct CQL marker scanner ({@link ParsedCql}) and the column-spelling resolver
 * ({@link CqlColumns}). No defect was found; these tests pin the invariants the review checked with randomized inputs
 * (quotes with doubled escapes, {@code $$} constants, nested comments, braces, subscripts, unicode and mixed marker styles),
 * so a later change to the scanner cannot silently break them.
 */
class ParsedCqlDeepReview1216bTest {

    private static final String[] PREFIXES = { "SELECT ", "UPDATE t SET ", "DELETE FROM t WHERE ", "INSERT INTO t (a) VALUES (", "BEGIN BATCH ",
            "-- Keep comments\nSELECT ", "/* c */ SELECT " };

    private static final String[] TOKENS = { "{", "}", "[", "]", "(", ")", ":", "::", ":a", ":b", "#{", "#{a}", "#{b,jdbcType=X}", "'", "''", "'x'", "\"",
            "\"\"", "\"q\"", "$$", "$$v$$", "?", "--", "//", "/*", "*/", "\n", " ", "  ", ",", "..", "`", "a", "IN", "TTL", "LIMIT", "+", "-", "=", "\\", "é",
            "😀", ";", "#", "*", "/", "1", "\t", "\r\n", "KEY", "x", ".", "%", "$", "{a: ", "{:k: ", ", ", "(int) ", "m[", ":a..:b", "{f::x}", "{#{k}:#{v}}",
            " :c", "{ ", " }", "(1, 2)", "'it''s'", "\"a\"\"b\"", "$$a$b$$", "/* x */", "-- c\n", "l + [", "IN:ids", "TTL#{t}" };

    /**
     * For every recognized data operation: parsing either succeeds or throws {@link IllegalArgumentException} (never another
     * exception type), the named-parameter map is empty or has one entry per placeholder, and the number of {@code ?} left in
     * the parameterized text outside string constants, quoted identifiers and retained block comments equals
     * {@link ParsedCql#parameterCount()}.
     */
    @Test
    void randomizedScannerInvariants() {
        final Random random = new Random(20261216L);

        for (int i = 0; i < 20_000; i++) {
            final StringBuilder sb = new StringBuilder(PREFIXES[random.nextInt(PREFIXES.length)]);

            for (int j = 1 + random.nextInt(14); j > 0; j--) {
                sb.append(TOKENS[random.nextInt(TOKENS.length)]);
            }

            final String cql = sb.toString();
            final ParsedCql parsed;

            try {
                parsed = ParsedCql.parse(cql, null);
            } catch (final IllegalArgumentException e) {
                continue;
            } catch (final RuntimeException e) {
                fail("Unexpected " + e + " for: " + cql, e);
                return;
            }

            final int count = parsed.parameterCount();
            final int names = parsed.namedParameters().size();
            assertTrue(names == 0 || names == count, () -> cql + " -> " + parsed.namedParameters() + ", count " + count);
            assertEquals(count, countMarkers(parsed.parameterizedCql()), () -> cql + " -> " + parsed.parameterizedCql());
        }
    }

    private static int countMarkers(final String cql) {
        int markers = 0;

        for (int i = 0; i < cql.length(); i++) {
            final char ch = cql.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = CqlText.skipQuoted(cql, i, ch);
            } else if (cql.startsWith("$$", i)) {
                i = CqlText.skipDollarQuoted(cql, i);
            } else if (cql.startsWith("/*", i)) {
                i = CqlText.skipBlockComment(cql, i, cql.length());
            } else if (ch == '?') {
                markers++;
            }
        }

        return markers;
    }

    @Test
    void validCqlMarkersInEveryValuePosition() {
        assertParsed("UPDATE t USING TTL :ttl AND TIMESTAMP :ts SET v = :v WHERE k = :k IF v = :old",
                "UPDATE t USING TTL ? AND TIMESTAMP ? SET v = ? WHERE k = ? IF v = ?", "ttl", "ts", "v", "k", "old");
        assertParsed("UPDATE t SET u = {a: :a, b: {c: :c}}, d = {(1, 2): :v} WHERE k = :k", "UPDATE t SET u = {a: ?, b: {c: ?}}, d = {(1, 2): ?} WHERE k = ?",
                "a", "c", "v", "k");
        assertParsed("SELECT * FROM t WHERE c = 'a''b:c' AND ts > '2020-01-01 10:00:00' AND n = $$it's :n$$ AND d = :d",
                "SELECT * FROM t WHERE c = 'a''b:c' AND ts > '2020-01-01 10:00:00' AND n = $$it's :n$$ AND d = ?", "d");
        assertParsed("SELECT a AS \"x:y\" FROM \"T\" WHERE \"Col\" = :\"Col\" AND k = :ü", "SELECT a AS \"x:y\" FROM \"T\" WHERE \"Col\" = ? AND k = ?",
                "\"Col\"", "ü");
        assertParsed("SELECT * FROM t ORDER BY v ANN OF :vec LIMIT 3", "SELECT * FROM t ORDER BY v ANN OF ? LIMIT 3", "vec");
        assertParsed("SELECT * FROM t WHERE a=:a--x\nAND b=:b/*c*/AND (x, y) > (:x, :y);;", "SELECT * FROM t WHERE a=? AND b=? AND (x, y) > (?, ?)", "a", "b",
                "x", "y");
    }

    private static void assertParsed(final String cql, final String expected, final String... names) {
        final ParsedCql parsed = ParsedCql.parse(cql);
        assertEquals(expected, parsed.parameterizedCql(), cql);
        assertEquals(names.length, parsed.parameterCount(), cql);

        for (int i = 0; i < names.length; i++) {
            assertEquals(names[i], parsed.namedParameters().get(i), cql);
        }
    }

    // Two-property beans whose names collide under one naming convention or another.
    public static class FirstNames {
        private String firstName;
        private String firstname;

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String v) {
            firstName = v;
        }

        public String getFirstname() {
            return firstname;
        }

        public void setFirstname(final String v) {
            firstname = v;
        }
    }

    public static class UserIds {
        private String userID;
        private String user_id;

        public String getUserID() {
            return userID;
        }

        public void setUserID(final String v) {
            userID = v;
        }

        public String getUser_id() {
            return user_id;
        }

        public void setUser_id(final String v) {
            user_id = v;
        }
    }

    public static class Acronyms {
        private String htmlText;
        private String x_1;

        public String getHtmlText() {
            return htmlText;
        }

        public void setHtmlText(final String v) {
            htmlText = v;
        }

        public String getX_1() {
            return x_1;
        }

        public void setX_1(final String v) {
            x_1 = v;
        }
    }

    /**
     * A driver reports the internal (folded) spelling of each column the builder rendered. Whenever the two properties of a
     * bean render to distinct internal names under a naming policy, each name must map back to its own property, both in a
     * full projection and when it is selected alone.
     */
    @Test
    void cqlColumnsResolvesEachInternalNameToItsOwnProperty() {
        int checked = 0;

        for (final Class<?> type : List.of(FirstNames.class, UserIds.class, Acronyms.class)) {
            final BeanInfo beanInfo = ParserUtil.getBeanInfo(type);

            for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
                final List<String> props = new ArrayList<>();
                final List<String> columns = new ArrayList<>();

                for (final PropInfo prop : beanInfo.propInfoList) {
                    props.add(prop.name);
                    columns.add(CqlBuilder.unmappedColumnName(prop.name, policy).toLowerCase(Locale.ROOT));
                }

                if (new HashSet<>(columns).size() != columns.size()) {
                    continue;
                }

                checked++;
                final var all = CqlColumns.of(type).resolver(columns.size(), columns::get, false);

                for (int i = 0; i < columns.size(); i++) {
                    final String column = columns.get(i);
                    assertEquals(props.get(i), propertyOf(beanInfo, all.apply(i)), type.getSimpleName() + " " + policy + " " + columns);
                    assertEquals(props.get(i), propertyOf(beanInfo, CqlColumns.of(type).resolver(1, k -> column, false).apply(0)),
                            type.getSimpleName() + " " + policy + " " + column);
                }
            }
        }

        assertTrue(checked >= 3, "checked " + checked);
    }

    private static String propertyOf(final BeanInfo beanInfo, final String name) {
        assertNotNull(name);
        final PropInfo prop = beanInfo.getPropInfo(name);
        return prop == null ? null : prop.name;
    }
}
