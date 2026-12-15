/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PLC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.SqlExpression;

/**
 * Tests for {@link CqlBuilder}: naming-policy normalization of a raw expression after a {@code $$...$$} string whose text
 * holds a quote, bracket, {@code #} or comment opener, and the CQL checks applied to a raw {@code append(String)} fragment.
 */
public class CqlBuilderFix11Test {

    private static String where(final String expr) {
        return PSC.select("a").from("t").where(expr).limit(1).build().query();
    }

    /**
     * A {@code $$} string is a string to CQL whatever it holds, so the identifiers after it are converted by the naming
     * policy like those before it; the string itself is kept as written.
     */
    @Test
    public void testIdentifiersAfterDollarStringHoldingSqlCharactersAreNormalized() {
        final String[] texts = { "it's", "a'b'c", "a\"b", "a`b", "a[b", "a#b", "a -- b", "a--b", "a /* b", "C:\\'" };

        for (final String text : texts) {
            assertEquals("SELECT a FROM t WHERE first_name = $$" + text + "$$ AND last_name = 1 LIMIT 1",
                    where("firstName = $$" + text + "$$ AND lastName = 1"), text);
        }

        assertAll(
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's$$ AND last_name = 'x' LIMIT 1", where("firstName = $$it's$$ AND lastName = 'x'")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's$$ AND last_name = $$a--b$$ AND middle_name = 2 LIMIT 1",
                        where("firstName = $$it's$$ AND lastName = $$a--b$$ AND middleName = 2")),
                () -> assertEquals("SELECT a FROM t WHERE first_name=$$it's$$AND last_name = 1 LIMIT 1", where("firstName=$$it's$$AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE token(first_name) > token($$it's$$) AND last_name = 1 LIMIT 1",
                        where("token(firstName) > token($$it's$$) AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = {$$it's$$: 1} AND last_name = 1 LIMIT 1",
                        where("firstName = {$$it's$$: 1} AND lastName = 1")),
                // neighbours that were already normalized stay so
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$plain$$ AND last_name = 1 LIMIT 1", where("firstName = $$plain$$ AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$a */ x$$ AND last_name = 1 LIMIT 1", where("firstName = $$a */ x$$ AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$a//b$$ AND last_name = 1 LIMIT 1", where("firstName = $$a//b$$ AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$$$ AND last_name = 1 LIMIT 1", where("firstName = $$$$ AND lastName = 1")));
    }

    /**
     * A {@code $$} inside a {@code '...'} literal, a quoted identifier or a comment is not a string opener and is not
     * touched; comments after a {@code $$} string are dropped as anywhere else, without a line break left behind.
     */
    @Test
    public void testDollarSignsOutsideDollarStringsAndCommentsAfterThem() {
        assertAll(
                () -> assertEquals("SELECT a FROM t WHERE first_name = '$$it''s$$' AND last_name = 1 LIMIT 1",
                        where("firstName = '$$it''s$$' AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE \"firstName$$'\" = 1 AND last_name = 1 LIMIT 1", where("\"firstName$$'\" = 1 AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = 1 AND last_name = 1 LIMIT 1", where("firstName = 1 /* $$it's$$ */ AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$abc -- firstName$$ AND last_name = 1 LIMIT 1",
                        where("firstName = $$abc -- firstName$$ AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$a /* firstName$$ AND last_name = 1 LIMIT 1",
                        where("firstName = $$a /* firstName$$ AND lastName = 1 /* */")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's$$ AND last_name = 1 LIMIT 1",
                        where("firstName = $$it's$$ AND lastName = 1 -- c")),
                () -> assertEquals("SELECT a FROM t WHERE x = $$it's$$ AND y = 1 LIMIT 1", where("x = $$it's$$ /* c */ AND y = 1")));
    }

    /** Every raw-expression entry point renders through the same path: onlyIf, Filters.expr, SqlExpression values, named DSLs. */
    @Test
    public void testOtherRawExpressionEntryPoints() {
        assertAll(
                () -> assertEquals("UPDATE t SET a = ? WHERE id = ? IF first_name = $$it's$$ AND last_name = 1",
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf("firstName = $$it's$$ AND lastName = 1").build().query()),
                () -> assertEquals("UPDATE t SET a = ? WHERE id = ? IF first_name = $$x -- y$$",
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf("firstName = $$x -- y$$").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's$$ AND last_name = 1 AND z = ?",
                        PSC.select("a")
                                .from("t")
                                .where(Filters.and(Filters.expr("firstName = $$it's$$ AND lastName = 1"), Filters.eq("z", 1)))
                                .build()
                                .query()),
                () -> assertEquals("SELECT a FROM t WHERE x = $$a -- b$$ AND z = ?",
                        PSC.select("a").from("t").where(Filters.and(Filters.expr("x = $$a -- b$$"), Filters.eq("z", 1))).build().query()),
                () -> assertEquals("UPDATE t SET first_name = concat($$it's$$, last_name) WHERE id = ?",
                        PSC.update("t").set(Map.of("firstName", SqlExpression.of("concat($$it's$$, lastName)"))).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's$$ AND last_name = :lastName",
                        NSC.select("a").from("t").where("firstName = $$it's$$ AND lastName = :lastName").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE firstName = $$it's$$ AND lastName = 1",
                        PLC.select("a").from("t").where("first_name = $$it's$$ AND last_name = 1").build().query()));
    }

    /**
     * The documented remaining trigger: from a quote preceded by a backslash ({@code 'C:\'}) on, the expression is emitted
     * as written. A {@code $$} string before it does not move that point.
     */
    @Test
    public void testBackslashQuoteRemainsTheOnlyAsWrittenTrigger() {
        assertAll(() -> assertEquals("SELECT a FROM t WHERE first_name = 'C:\\' AND lastName = 1 LIMIT 1", where("firstName = 'C:\\' AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's$$ AND last_name = 'C:\\' AND middleName = 1 LIMIT 1",
                        where("firstName = $$it's$$ AND lastName = 'C:\\' AND middleName = 1")));
    }

    /**
     * Text that already holds private-use characters, even ones shaped like a stand-in, gets stand-in delimiters it does not
     * hold: every literal is kept exactly as written and the names after a {@code $$} string are still converted.
     */
    @Test
    public void testStandInCharacterInInputKeepsLiteralsAsWritten() {
        assertAll(
                () -> assertEquals("SELECT a FROM t WHERE first_name = '\uE0000\uE001' AND last_name = $$it's$$ AND middle_name = 1 LIMIT 1",
                        where("firstName = '\uE0000\uE001' AND lastName = $$it's$$ AND middleName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's\uE000\uE002$$ AND last_name = $$\uE0010\uE003$$ AND middle_name = 1 LIMIT 1",
                        where("firstName = $$it's\uE000\uE002$$ AND lastName = $$\uE0010\uE003$$ AND middleName = 1")));
    }

    /**
     * A {@code $$} string glued to the character before it (a map or UDT literal {@code {k:$$v$$}}, after an identifier or
     * after a {@code .}) keeps its text byte for byte under every naming policy, whether or not another {@code $$} string
     * precedes it: runs of spaces and letter case are data.
     */
    @Test
    public void testGluedDollarStringTextIsPreservedUnderEveryNamingPolicy() {
        assertAll(
                () -> assertEquals("SELECT a FROM t WHERE m = {k:$$Hello  World$$} AND last_name = 1 LIMIT 1",
                        where("m = {k:$$Hello  World$$} AND lastName = 1")),
                () -> assertEquals("SELECT A AS \"a\" FROM t WHERE M = {k:$$Hello  World$$} AND LAST_NAME = 1",
                        CqlBuilder.Dsl.PAC.select("a").from("t").where("m = {k:$$Hello  World$$} AND lastName = 1").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE m = {k:$$Hello  World$$} AND lastName = 1",
                        PLC.select("a").from("t").where("m = {k:$$Hello  World$$} AND last_name = 1").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE m = {k:$$Hello  World$$} AND last_name = :lastName",
                        NSC.select("a").from("t").where("m = {k:$$Hello  World$$} AND lastName = :lastName").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE m = {'k':$$Hello  World$$} LIMIT 1", where("m = {'k':$$Hello  World$$}")),
                () -> assertEquals("SELECT a FROM t WHERE m = {$$k$$:$$Hello  World$$, $$K2$$:$$a'B  c$$} AND last_name = 1 LIMIT 1",
                        where("m = {$$k$$:$$Hello  World$$, $$K2$$:$$a'B  c$$} AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE m[$$a]B  c$$] = 1 AND last_name = 1 LIMIT 1", where("m[$$a]B  c$$] = 1 AND lastName = 1")));

        for (final CqlBuilder.Dsl dsl : new CqlBuilder.Dsl[] { PSC, CqlBuilder.Dsl.PAC, PLC, NSC }) {
            for (final String expr : new String[] { "firstName = abc$$Hello  World$$ AND lastName = 1", "firstName = x.$$Hello  World$$ AND lastName = 1",
                    "firstName = {k:$$Hello  World$$} AND lastName = 1" }) {
                final String cql = dsl.select("a").from("t").where(expr).build().query();

                assertTrue(cql.contains("$$Hello  World$$"), cql);
            }
        }
    }

    /** A non-trigger {@code $$} string after one holding a quote or comment opener keeps its text, in every entry point. */
    @Test
    public void testDollarStringAfterAnotherKeepsItsText() {
        assertAll(
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's$$ AND m = {'k':$$Hello  World$$} LIMIT 1",
                        where("firstName = $$it's$$ AND m = {'k':$$Hello  World$$}")),
                () -> assertEquals("UPDATE t SET addr = {note:$$it's$$, street:$$Main  St$$} WHERE id = ?",
                        PSC.update("t")
                                .set(Map.of("addr", SqlExpression.of("{note:$$it's$$, street:$$Main  St$$}")))
                                .where(Filters.eq("id", 1))
                                .build()
                                .query()),
                () -> assertEquals("UPDATE t SET a = ? WHERE id = ? IF note = $$it's$$ AND m = {'k':$$Hello  World$$}",
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf("note = $$it's$$ AND m = {'k':$$Hello  World$$}").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE x = $$a -- b$$ AND m = {k:$$Hello  World$$} AND z = ?",
                        PSC.select("a")
                                .from("t")
                                .where(Filters.and(Filters.expr("x = $$a -- b$$ AND m = {k:$$Hello  World$$}"), Filters.eq("z", 1)))
                                .build()
                                .query()),
                () -> assertEquals("SELECT A AS \"a\" FROM t WHERE M = {$$a'b$$:$$Hello  World$$} AND LAST_NAME = 1",
                        CqlBuilder.Dsl.PAC.select("a").from("t").where("m = {$$a'b$$:$$Hello  World$$} AND lastName = 1").build().query()));
    }

    /** A {@code $$} string as an UPDATE value, alone or inside an expression, is rendered byte for byte. */
    @Test
    public void testDollarStringAsUpdateValue() {
        assertAll(
                () -> assertEquals("UPDATE t SET note = $$Main  St$$ WHERE id = ?",
                        PSC.update("t").set(Map.of("note", SqlExpression.of("$$Main  St$$"))).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE t SET tags = tags + {$$Main  St$$, $$it's$$} WHERE id = ?",
                        PSC.update("t").set(Map.of("tags", SqlExpression.of("tags + {$$Main  St$$, $$it's$$}"))).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE t SET m = m + {k:$$Main  St$$} WHERE id = ?",
                        PSC.update("t").set(Map.of("m", SqlExpression.of("m + {k:$$Main  St$$}"))).where(Filters.eq("id", 1)).build().query()));
    }

    /** A raw append(String) fragment holding a top-level ';' is rejected before anything is written. */
    @Test
    public void testAppendRejectsStatementSeparator() {
        final CqlBuilder builder = PSC.select("a").from("t");

        assertThrows(IllegalArgumentException.class, () -> builder.append(" WHERE a = 1;"));
        assertThrows(IllegalArgumentException.class, () -> builder.append(" WHERE a = 1; DROP TABLE t"));
        assertThrows(IllegalArgumentException.class, () -> builder.appendIf(true, " WHERE a = 1;"));
        assertThrows(IllegalArgumentException.class, () -> builder.appendIfOrElse(false, " ALLOW FILTERING", " WHERE a = 1;"));
        assertEquals("SELECT a FROM t WHERE a = 2", builder.where("a = 2").build().query());

        final CqlBuilder update = PSC.update("t").set("a");
        assertThrows(IllegalArgumentException.class, () -> update.append(" WHERE id = 1;"));
        assertEquals("UPDATE t SET a = ? WHERE id = ?", update.where(Filters.eq("id", 1)).build().query());
    }

    /** A raw append(String) fragment ending inside an unclosed quote or $$ string is rejected; an unclosed block comment as before. */
    @Test
    public void testAppendRejectsUnclosedConstructs() {
        final CqlBuilder builder = PSC.select("a").from("t");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> builder.append(" WHERE a = 'x")),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.append(" WHERE \"a = 1")),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.append(" WHERE a = $$x")),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.append(" WHERE a = 'it''s")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> builder.append(" /* x")).getMessage().contains("block comment")),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.append((String) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.append(" ")));

        assertEquals("SELECT a FROM t LIMIT 1", builder.limit(1).build().query());
    }

    /** An incomplete statement prefix is reported first, as for every other append: the fragment's own error comes second. */
    @Test
    public void testAppendReportsIncompleteStatementFirst() {
        assertThrows(IllegalStateException.class, () -> PSC.insert("a").append(" x;"));
        assertThrows(IllegalStateException.class, () -> PSC.select("a").append(" WHERE a = 'x"));
    }

    /** Legitimate fragments are still appended as written. */
    @Test
    public void testAppendAcceptsCompleteFragments() {
        assertAll(
                () -> assertEquals("SELECT a FROM t WHERE a = 1 ALLOW FILTERING",
                        PSC.select("a").from("t").where("a = 1").append(" ALLOW FILTERING").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 10", PSC.insert("a").into("t").append(" USING TTL 10").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE a = 'x;y' AND b = $$p;q$$ AND c = \"d;e\" -- c;\n",
                        PSC.select("a").from("t").append("WHERE a = 'x;y' AND b = $$p;q$$ AND c = \"d;e\" -- c;\n").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE a = 'C:\\' AND b = 'it''s'",
                        PSC.select("a").from("t").append(" WHERE a = 'C:\\' AND b = 'it''s'").build().query()),
                () -> assertEquals("SELECT a FROM t /* note; */ LIMIT 1", PSC.select("a").from("t").append(" /* note; */").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE firstName = 1", PSC.select("a").from("t").append(" WHERE firstName = 1").build().query()));
    }
}
