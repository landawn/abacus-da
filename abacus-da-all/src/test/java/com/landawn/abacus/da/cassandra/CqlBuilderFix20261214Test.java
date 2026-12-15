/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.SCCB;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;

/**
 * {@link CqlBuilder#append(String)}: a fragment ending inside a {@code //} line comment is followed by a line break at once. A CQL
 * line comment ends only at a line break, so a statement that ended inside the comment was rejected by Cassandra ("mismatched
 * character '&lt;EOF&gt;'"), and text written after the comment on the same line was silently part of it: {@code set(a).append("// c")
 * .set(b)} rendered {@code SET a = ? // c, b = ?} and the server never wrote {@code b}. A raw expression ({@code where(String)},
 * {@code onlyIf(String)}, {@code Filters.expr(...)}, an expression value) whose rendered text ends inside a {@code --} comment the
 * parent builder does not see as one ({@code fl = [']'] -- c}) gets the line break too.
 */
public class CqlBuilderFix20261214Test {

    /** A statement built by a chain that appends a {@code //} fragment, and the CQL it must render. */
    record Case(String label, String expected, boolean validCql, Supplier<String> cql) {
    }

    private static Condition key() {
        return Filters.and(Filters.eq("id", 1), Filters.eq("ck", 1));
    }

    private static Map<String, Object> row(final int id) {
        final Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("ck", 1);
        row.put("a", 5);
        return row;
    }

    /**
     * Every statement kind ending in a {@code //} fragment, and every clause method called after one, on table {@code t} with
     * primary key {@code (id, ck)} and int columns {@code a}, {@code b}. Each one except the JOIN (Cassandra has no JOIN) is valid
     * CQL: it was executed or prepared on a live Cassandra 5 server.
     */
    static List<Case> statementsWithASlashSlashFragment() {
        final List<Case> cases = new ArrayList<>();

        // The fragment ends the statement.
        cases.add(new Case("select", "SELECT a FROM t // c\n", true, () -> PSC.select("a").from("t").append("// c").build().query()));
        cases.add(new Case("select where", "SELECT a FROM t WHERE id = ? // trace 42\n", true,
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).appendIf(true, "// trace 42").build().query()));
        cases.add(new Case("select distinct", "SELECT DISTINCT id FROM t // c\n", true,
                () -> PSC.select("id").selectModifier("DISTINCT").from("t").append("// c").build().query()));
        cases.add(new Case("insert", "INSERT INTO t (id, ck, a) VALUES (?, ?, ?) // c\n", true,
                () -> PSC.insert("id", "ck", "a").into("t").append("// c").build().query()));
        cases.add(new Case("update", "UPDATE t SET a = ? WHERE id = ? AND ck = ? // c\n", true,
                () -> PSC.update("t").set("a").where(key()).append("// c").build().query()));
        cases.add(new Case("delete", "DELETE FROM t WHERE id = ? AND ck = ? // c\n", true,
                () -> PSC.deleteFrom("t").where(key()).append("// c").build().query()));
        cases.add(new Case("batch insert",
                "BEGIN BATCH INSERT INTO t (id, ck, a) VALUES (?, ?, ?); INSERT INTO t (id, ck, a) VALUES (?, ?, ?); APPLY BATCH // c\n", true,
                () -> PSC.batchInsert(List.of(row(1), row(2))).into("t").append("// c").build().query()));
        cases.add(new Case("appendIfOrElse", "SELECT a FROM t // c\n", true,
                () -> PSC.select("a").from("t").appendIfOrElse(false, "LIMIT 1", "// c").build().query()));
        // USING of an UPDATE/DELETE goes after the table name, so the fragment still ends the statement.
        cases.add(new Case("update usingTTL", "UPDATE t USING TTL 5 SET a = ? WHERE id = ? AND ck = ? // c\n", true,
                () -> PSC.update("t").set("a").where(key()).append("// c").usingTTL(5).build().query()));
        cases.add(new Case("delete usingTimestamp", "DELETE FROM t USING TIMESTAMP 5000 WHERE id = ? AND ck = ? // c\n", true,
                () -> PSC.deleteFrom("t").where(key()).append("// c").usingTimestamp(5L).build().query()));

        // A clause method or fragment follows the fragment.
        cases.add(new Case("where(Condition)", "SELECT a FROM t // c\n WHERE id = ?", true,
                () -> PSC.select("a").from("t").append("// c").where(Filters.eq("id", 1)).build().query()));
        cases.add(new Case("where(String)", "SELECT a FROM t // c\n WHERE id = 1", true,
                () -> PSC.select("a").from("t").append("// c").where("id = 1").build().query()));
        cases.add(new Case("limit", "SELECT a FROM t WHERE id = ? // c\n LIMIT 5", true,
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).append("// c").limit(5).build().query()));
        cases.add(new Case("orderBy", "SELECT a FROM t WHERE id = ? // c\n ORDER BY ck", true,
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).append("// c").orderBy("ck").build().query()));
        cases.add(new Case("groupBy", "SELECT a FROM t WHERE id = ? // c\n GROUP BY id", true,
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).append("// c").groupBy("id").build().query()));
        cases.add(new Case("allowFiltering", "SELECT a FROM t WHERE a = ? // c\n ALLOW FILTERING", true,
                () -> PSC.select("a").from("t").where(Filters.eq("a", 1)).append("// c").allowFiltering().build().query()));
        cases.add(new Case("append(Condition)", "SELECT a FROM t WHERE id = ? // c\n LIMIT 5", true,
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).append("// c").append(Filters.limit(5)).build().query()));
        cases.add(new Case("append(String)", "SELECT a FROM t WHERE id = ? // c\n LIMIT 5", true,
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).append("// c").append("LIMIT 5").build().query()));
        cases.add(new Case("appendIf(String) twice", "SELECT a FROM t WHERE id = ? // c\n // d\n LIMIT 5", true,
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).appendIf(true, "// c").appendIf(true, "// d").limit(5).build().query()));
        cases.add(new Case("update set continued", "UPDATE t SET a = ? // c\n, b = ? WHERE id = ? AND ck = ?", true,
                () -> PSC.update("t").set(Map.of("a", 7)).append("// c").set(Map.of("b", 9)).where(key()).build().query()));
        cases.add(new Case("update where", "UPDATE t SET a = ? // c\n WHERE id = ? AND ck = ? IF b = ?", true,
                () -> PSC.update("t").set("a").append("// c").where(key()).onlyIf(Filters.eq("b", 2)).build().query()));
        cases.add(new Case("onlyIf(Condition)", "UPDATE t SET a = ? WHERE id = ? AND ck = ? // c\n IF b = ?", true,
                () -> PSC.update("t").set("a").where(key()).append("// c").onlyIf(Filters.eq("b", 1)).build().query()));
        cases.add(new Case("onlyIf(String)", "UPDATE t SET a = ? WHERE id = ? AND ck = ? // c\n IF b = 1", true,
                () -> PSC.update("t").set("a").where(key()).append("// c").onlyIf("b = 1").build().query()));
        cases.add(new Case("update ifExists", "UPDATE t SET a = ? WHERE id = ? AND ck = ? // c\n IF EXISTS", true,
                () -> PSC.update("t").set("a").where(key()).append("// c").ifExists().build().query()));
        cases.add(new Case("delete ifExists", "DELETE FROM t WHERE id = ? AND ck = ? // c\n IF EXISTS", true,
                () -> PSC.deleteFrom("t").where(key()).append("// c").ifExists().build().query()));
        cases.add(new Case("insert ifNotExists", "INSERT INTO t (id, ck, a) VALUES (?, ?, ?) // c\n IF NOT EXISTS", true,
                () -> PSC.insert("id", "ck", "a").into("t").append("// c").ifNotExists().build().query()));
        cases.add(new Case("insert usingTTL", "INSERT INTO t (id, ck, a) VALUES (?, ?, ?) // c\n USING TTL 5", true,
                () -> PSC.insert("id", "ck", "a").into("t").append("// c").usingTTL(5).build().query()));
        cases.add(new Case("insert usingTimestamp", "INSERT INTO t (id, ck, a) VALUES (?, ?, ?) // c\n USING TIMESTAMP 5000", true,
                () -> PSC.insert("id", "ck", "a").into("t").append("// c").usingTimestamp(5L).build().query()));
        cases.add(new Case("join on", "SELECT a FROM t // c\n JOIN u ON t.id = u.id", false,
                () -> PSC.select("a").from("t").append("// c").join("u").on("t.id = u.id").build().query()));

        return cases;
    }

    /**
     * Raw expressions ending in a {@code --} comment that the parent builder does not see as one, on table {@code t2} with
     * primary key {@code (id, fl)}, {@code fl frozen<list<text>>}, {@code a int}, {@code l list<text>}, {@code s text}. The
     * parent's tokenizer reads {@code [']']} as a bracket-quoted identifier that ends inside the string, so it emitted the
     * rest, the comment included, as written and without a line break: the LIMIT, IF, {@code AND} operand, next SET
     * assignment or VALUES item written next became comment text. Each one is valid CQL: it was executed or prepared on a live
     * Cassandra 5 server, and its LIMIT/IF was honoured.
     */
    static List<Case> rawExpressionsEndingInAHiddenComment() {
        final List<Case> cases = new ArrayList<>();
        final Map<String, Object> setList = new LinkedHashMap<>();
        setList.put("l", Filters.expr("[']'] -- c"));
        setList.put("a", 9);
        final Map<String, Object> insertRow = new LinkedHashMap<>();
        insertRow.put("id", 2);
        insertRow.put("fl", Filters.expr("[']'] -- c"));
        insertRow.put("a", 5);
        final Condition xRow = Filters.and(Filters.eq("id", 1), Filters.eq("fl", Filters.expr("['x']")));

        cases.add(new Case("where(String) limit", "SELECT a FROM t2 WHERE id = 1 AND fl >= [']'] -- c\n LIMIT 1", true,
                () -> SCCB.select("a").from("t2").where("id = 1 AND fl >= [']'] -- c").limit(1).build().query()));
        cases.add(new Case("where(expr) limit", "SELECT a FROM t2 WHERE id = 1 AND fl >= ['[a]'] -- c\n LIMIT 1", true,
                () -> SCCB.select("a").from("t2").where(Filters.expr("id = 1 AND fl >= ['[a]'] -- c")).limit(1).build().query()));
        cases.add(new Case("expression value limit", "SELECT a FROM t2 WHERE id = 1 AND fl >= [']'] -- c\n LIMIT 1", true,
                () -> SCCB.select("a")
                        .from("t2")
                        .where(Filters.and(Filters.eq("id", 1), Filters.ge("fl", Filters.expr("[']'] -- c"))))
                        .limit(1)
                        .build()
                        .query()));
        cases.add(new Case("orderBy", "SELECT a FROM t2 WHERE id = 1 AND fl >= [']'] -- c\n ORDER BY fl", true,
                () -> SCCB.select("a").from("t2").where("id = 1 AND fl >= [']'] -- c").orderBy("fl").build().query()));
        cases.add(new Case("allowFiltering", "SELECT a FROM t2 WHERE a = 0 AND fl = [']'] -- c\n ALLOW FILTERING", true,
                () -> SCCB.select("a").from("t2").where("a = 0 AND fl = [']'] -- c").allowFiltering().build().query()));
        cases.add(new Case("junction", "SELECT a FROM t2 WHERE fl >= [']'] -- c\n AND id = 1", true,
                () -> SCCB.select("a").from("t2").where(Filters.and(Filters.expr("fl >= [']'] -- c"), Filters.eq("id", 1))).build().query()));
        cases.add(new Case("delete onlyIf", "DELETE FROM t2 WHERE id = 1 AND fl = [']'] -- c\n IF a = 99 -- audit\n", true,
                () -> SCCB.deleteFrom("t2").where("id = 1 AND fl = [']'] -- c").onlyIf(Filters.eq("a", 99)).append("-- audit").build().query()));
        cases.add(new Case("delete ifExists", "DELETE FROM t2 WHERE id = 1 AND fl = ['q]'] -- c\n IF EXISTS", true,
                () -> SCCB.deleteFrom("t2").where("id = 1 AND fl = ['q]'] -- c").ifExists().build().query()));
        cases.add(new Case("update onlyIf", "UPDATE t2 SET a = ? WHERE id = 1 AND fl = [']'] -- c\n IF a = ?", true,
                () -> PSC.update("t2").set(Map.of("a", 7)).where("id = 1 AND fl = [']'] -- c").onlyIf(Filters.eq("a", 99)).build().query()));
        cases.add(new Case("set continued", "UPDATE t2 SET l = [']'] -- c\n, a = 9 WHERE id = 1 AND fl = ['x']", true,
                () -> SCCB.update("t2").set(setList).where(xRow).build().query()));
        cases.add(new Case("insert value", "INSERT INTO t2 (id, fl, a) VALUES (2, [']'] -- c\n, 5)", true,
                () -> SCCB.insert(insertRow).into("t2").build().query()));
        cases.add(new Case("onlyIf(String) ends the statement", "UPDATE t2 SET a = 7 WHERE id = 1 AND fl = ['x'] IF l = [']'] -- c\n", true,
                () -> SCCB.update("t2").set(Map.of("a", 7)).where(xRow).onlyIf("l = [']'] -- c").build().query()));
        // The parent already ends the comment after a backslash-ended literal: one line break, not two.
        cases.add(new Case("backslash literal", "SELECT a FROM t2 WHERE id = 1 AND s = 'C:\\' -- c\n LIMIT 1 ALLOW FILTERING", true,
                () -> SCCB.select("a").from("t2").where("id = 1 AND s = 'C:\\' -- c").limit(1).allowFiltering().build().query()));

        return cases;
    }

    @Test
    public void rawExpressionEndingInACommentTheParentDoesNotSeeIsEndedWithALineBreak() {
        final List<Executable> checks = new ArrayList<>();

        for (final Case c : rawExpressionsEndingInAHiddenComment()) {
            checks.add(() -> assertEquals(c.expected(), c.cql().get(), c.label()));
        }

        // A comment the parent's tokenizer reads as one is still dropped, as before.
        checks.add(() -> assertEquals("SELECT a FROM t2 WHERE id = 1 LIMIT 1", SCCB.select("a").from("t2").where("id = 1 -- c").limit(1).build().query()));

        assertAll(checks);
    }

    @Test
    public void everyStatementAndClauseAfterASlashSlashFragmentStartsAfterTheLineBreak() {
        final List<Executable> checks = new ArrayList<>();

        for (final Case c : statementsWithASlashSlashFragment()) {
            checks.add(() -> assertEquals(c.expected(), c.cql().get(), c.label()));
        }

        assertAll(checks);
    }

    /** {@code append("// c").build()}: the statement ends with the line break, under every SQL policy. */
    @Test
    public void statementEndingInASlashSlashFragmentEndsWithALineBreak() {
        assertAll(() -> assertEquals("SELECT a FROM t // c\n", PSC.select("a").from("t").append("// c").build().query()),
                () -> assertEquals("SELECT a FROM t // c\n", SCCB.select("a").from("t").append(" // c").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE id = :id // c\n",
                        CqlBuilder.Dsl.NSC.select("a").from("t").where(Filters.eq("id", 1)).append("// c").build().query()),
                () -> assertEquals("UPDATE t SET a = 7 WHERE id = 1 // c\n",
                        SCCB.update("t").set(Map.of("a", 7)).where(Filters.eq("id", 1)).append("// c").build().query()));
    }

    /** The continued SET list after the fragment keeps its assignment, and the CQL has a marker for every bound value. */
    @Test
    public void setContinuedAfterASlashSlashFragmentKeepsItsAssignment() {
        final SP sp = PSC.update("t").set(Map.of("a", 7)).append("// c").set(Map.of("b", 9)).where(key()).build();

        assertEquals("UPDATE t SET a = ? // c\n, b = ? WHERE id = ? AND ck = ?", sp.query());
        assertEquals(List.of(7, 9, 1, 1), sp.parameters());
        // What the executors prepare: the comment removed, a marker left for each of the four values.
        assertEquals(4, ParsedCql.parse(sp.query()).parameterCount());
        assertEquals("UPDATE t SET a = ? , b = ? WHERE id = ? AND ck = ?", ParsedCql.parse(sp.query()).parameterizedCql());

        assertEquals("UPDATE t SET a = 7 // c\n, b = 9 WHERE id = 1 AND ck = 1",
                SCCB.update("t").set(Map.of("a", 7)).append("// c").set(Map.of("b", 9)).where(key()).build().query());
        // the same shape the parent builder gives a '--' comment
        assertEquals("UPDATE t SET a = 7 -- c\n, b = 9 WHERE id = 1 AND ck = 1",
                SCCB.update("t").set(Map.of("a", 7)).append("-- c").set(Map.of("b", 9)).where(key()).build().query());
    }

    /** JOIN is not CQL, but its text is not swallowed by the comment either. */
    @Test
    public void joinAndOnAfterASlashSlashFragmentStartOnTheNextLine() {
        assertEquals("SELECT a FROM t // c\n JOIN u ON t.id = u.id WHERE id = ?",
                PSC.select("a").from("t").append("// c").join("u").on("t.id = u.id").where(Filters.eq("id", 1)).build().query());
        assertEquals("SELECT a FROM t // c\n LEFT JOIN u ON t.id = u.id",
                PSC.select("a").from("t").append("// c").leftJoin("u").on("t.id = u.id").build().query());
    }

    /** One line break after the comment, never two, whoever writes it; the clause after it is rendered as usual. */
    @Test
    public void slashSlashFragmentGetsExactlyOneLineBreak() {
        assertAll(() -> assertEquals("SELECT a FROM t // c\n ALLOW FILTERING", PSC.select("a").from("t").append("// c").allowFiltering().build().query()),
                () -> assertEquals("SELECT a FROM t // c -- d\n ALLOW FILTERING",
                        PSC.select("a").from("t").append("// c -- d").allowFiltering().build().query()),
                () -> assertEquals("SELECT a FROM t // c -- d\n LIMIT 1", PSC.select("a").from("t").append("// c -- d").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t -- c // d\n LIMIT 1", PSC.select("a").from("t").append("-- c // d").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t // c\n LIMIT 1", PSC.select("a").from("t").append("// c\n").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t // c\r LIMIT 1", PSC.select("a").from("t").append("// c\r").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t -- c\n", PSC.select("a").from("t").append("-- c").build().query()),
                // not a trailing comment: no line break
                () -> assertEquals("SELECT a FROM t /* // c */ LIMIT 1", PSC.select("a").from("t").append("/* // c */").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE u = 'http://x' LIMIT 1",
                        PSC.select("a").from("t").append("WHERE u = 'http://x'").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE u = $$a // b$$ LIMIT 1",
                        PSC.select("a").from("t").append("WHERE u = $$a // b$$").limit(1).build().query()));
    }

    /** No rendered statement leaves builder output on the line of a {@code //} comment, or ends inside one. */
    @Test
    public void noRenderedStatementContinuesTheLineOfASlashSlashComment() {
        for (final Case c : statementsWithASlashSlashFragment()) {
            final String cql = c.cql().get();

            for (int comment = cql.indexOf("//"); comment >= 0; comment = cql.indexOf("//", comment + 2)) {
                final int lineEnd = cql.indexOf('\n', comment);

                assertTrue(lineEnd > comment, c.label() + ": " + cql);

                final String commentText = cql.substring(comment, lineEnd);

                assertTrue(List.of("// c", "// d", "// trace 42").contains(commentText), c.label() + ": " + commentText);
            }

            assertFalse(cql.endsWith("// c"), c.label());
        }
    }
}
