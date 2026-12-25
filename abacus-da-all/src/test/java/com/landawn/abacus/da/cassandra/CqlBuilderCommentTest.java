/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PAC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PLC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.SCCB;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.query.condition.SqlExpression;

public class CqlBuilderCommentTest extends TestBase {

    private static final String BS = String.valueOf((char) 92);

    private static final List<Supplier<CqlBuilder>> USING_OPTION_TARGETS = List.of(() -> PSC.insert("a").into("t"),
            () -> PSC.batchInsert(List.of(Map.of("a", 1), Map.of("a", 2))).into("t"), () -> PSC.update("t").set("a").where(Filters.eq("id", 1)),
            () -> PSC.update("t").set("a"), () -> PSC.update(SampleEntity.class));

    private static final List<String> UNCLOSED_BLOCK_COMMENT_VALUES = List.of("5 /* x", "/*5", "5 /* a */ /* b", "5 -- a\n/* b", "'*/' /* x");

    private static final List<String> UNCLOSED_QUOTE_EXPRS = List.of("b = 'x", "b = 'it''", "\"b = 1", "b = $$x", "b = $$a$$ AND c = $$x");

    // ---- Dollar-quoted strings, quotes, lists & naming policy in raw expressions ----

    @Test
    public void identifiersAfterDollarStringHoldingSqlCharactersAreNormalized() {
        for (final String text : new String[] { "it's", "a'b'c", "a\"b", "a`b", "a[b", "a#b", "a -- b", "a--b", "a /* b", "C:\\'" }) {
            assertEquals("SELECT a FROM t WHERE first_name = $$" + text + "$$ AND last_name = 1 LIMIT 1",
                    whereLimit("firstName = $$" + text + "$$ AND lastName = 1"), text);
        }

        assertAll(
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's$$ AND last_name = 'x' LIMIT 1",
                        whereLimit("firstName = $$it's$$ AND lastName = 'x'")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's$$ AND last_name = $$a--b$$ AND middle_name = 2 LIMIT 1",
                        whereLimit("firstName = $$it's$$ AND lastName = $$a--b$$ AND middleName = 2")),
                () -> assertEquals("SELECT a FROM t WHERE first_name=$$it's$$AND last_name = 1 LIMIT 1", whereLimit("firstName=$$it's$$AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE token(first_name) > token($$it's$$) AND last_name = 1 LIMIT 1",
                        whereLimit("token(firstName) > token($$it's$$) AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = {$$it's$$: 1} AND last_name = 1 LIMIT 1",
                        whereLimit("firstName = {$$it's$$: 1} AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$plain$$ AND last_name = 1 LIMIT 1",
                        whereLimit("firstName = $$plain$$ AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$a */ x$$ AND last_name = 1 LIMIT 1",
                        whereLimit("firstName = $$a */ x$$ AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$a//b$$ AND last_name = 1 LIMIT 1",
                        whereLimit("firstName = $$a//b$$ AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$$$ AND last_name = 1 LIMIT 1", whereLimit("firstName = $$$$ AND lastName = 1")));
    }

    @Test
    public void dollarSignsOutsideDollarStringsAndCommentsAfterThem() {
        assertAll(
                () -> assertEquals("SELECT a FROM t WHERE first_name = '$$it''s$$' AND last_name = 1 LIMIT 1",
                        whereLimit("firstName = '$$it''s$$' AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE \"firstName$$'\" = 1 AND last_name = 1 LIMIT 1", whereLimit("\"firstName$$'\" = 1 AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = 1 AND last_name = 1 LIMIT 1",
                        whereLimit("firstName = 1 /* $$it's$$ */ AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$abc -- firstName$$ AND last_name = 1 LIMIT 1",
                        whereLimit("firstName = $$abc -- firstName$$ AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$a /* firstName$$ AND last_name = 1 LIMIT 1",
                        whereLimit("firstName = $$a /* firstName$$ AND lastName = 1 /* */")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's$$ AND last_name = 1 LIMIT 1",
                        whereLimit("firstName = $$it's$$ AND lastName = 1 -- c")),
                () -> assertEquals("SELECT a FROM t WHERE x = $$it's$$ AND y = 1 LIMIT 1", whereLimit("x = $$it's$$ /* c */ AND y = 1")));
    }

    @Test
    public void dollarStringsPreserveTextAcrossAllRawExpressionEntryPointsAndPolicies() {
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
                        PLC.select("a").from("t").where("first_name = $$it's$$ AND last_name = 1").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE m = {k:$$Hello  World$$} AND last_name = 1 LIMIT 1",
                        whereLimit("m = {k:$$Hello  World$$} AND lastName = 1")),
                () -> assertEquals("SELECT A AS \"a\" FROM t WHERE M = {k:$$Hello  World$$} AND LAST_NAME = 1",
                        PAC.select("a").from("t").where("m = {k:$$Hello  World$$} AND lastName = 1").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE m = {k:$$Hello  World$$} AND lastName = 1",
                        PLC.select("a").from("t").where("m = {k:$$Hello  World$$} AND last_name = 1").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE m = {k:$$Hello  World$$} AND last_name = :lastName",
                        NSC.select("a").from("t").where("m = {k:$$Hello  World$$} AND lastName = :lastName").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE m = {'k':$$Hello  World$$} LIMIT 1", whereLimit("m = {'k':$$Hello  World$$}")),
                () -> assertEquals("SELECT a FROM t WHERE m = {$$k$$:$$Hello  World$$, $$K2$$:$$a'B  c$$} AND last_name = 1 LIMIT 1",
                        whereLimit("m = {$$k$$:$$Hello  World$$, $$K2$$:$$a'B  c$$} AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE m[$$a]B  c$$] = 1 AND last_name = 1 LIMIT 1", whereLimit("m[$$a]B  c$$] = 1 AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's$$ AND m = {'k':$$Hello  World$$} LIMIT 1",
                        whereLimit("firstName = $$it's$$ AND m = {'k':$$Hello  World$$}")),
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
                        PAC.select("a").from("t").where("m = {$$a'b$$:$$Hello  World$$} AND lastName = 1").build().query()),
                () -> assertEquals("UPDATE t SET note = $$Main  St$$ WHERE id = ?",
                        PSC.update("t").set(Map.of("note", SqlExpression.of("$$Main  St$$"))).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE t SET tags = tags + {$$Main  St$$, $$it's$$} WHERE id = ?",
                        PSC.update("t").set(Map.of("tags", SqlExpression.of("tags + {$$Main  St$$, $$it's$$}"))).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE t SET m = m + {k:$$Main  St$$} WHERE id = ?",
                        PSC.update("t").set(Map.of("m", SqlExpression.of("m + {k:$$Main  St$$}"))).where(Filters.eq("id", 1)).build().query()));

        for (final CqlBuilder.Dsl dsl : new CqlBuilder.Dsl[] { PSC, PAC, PLC, NSC }) {
            for (final String expr : new String[] { "firstName = abc$$Hello  World$$ AND lastName = 1", "firstName = x.$$Hello  World$$ AND lastName = 1",
                    "firstName = {k:$$Hello  World$$} AND lastName = 1" }) {
                final String cql = dsl.select("a").from("t").where(expr).build().query();
                assertTrue(cql.contains("$$Hello  World$$"), cql);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "$$it's$$", "$$a /* b$$", "$$a -- b$$", "$$a // b$$" })
    public void dollarStringsInsideSubscriptsDoNotConsumeLaterIdentifiers(final String key) {
        final String clause = "mapKey[" + key + "] = 'v' AND lastName = 1";
        final String expected = "map_key[" + key + "] = 'v' AND last_name = 1";
        assertEquals("SELECT id FROM t WHERE " + expected, PSC.select("id").from("t").where(clause).build().query());
        assertEquals("DELETE FROM t WHERE id = 1 IF " + expected, PSC.deleteFrom("t").where("id = 1").onlyIf(clause).build().query());
    }

    @Test
    public void dollarStringsWithPrivateUseCharactersNeverOverwriteUserLiterals() {
        assertAll(
                () -> assertEquals("SELECT a FROM t WHERE first_name = '\uE0000\uE001' AND last_name = $$it's$$ AND middle_name = 1 LIMIT 1",
                        whereLimit("firstName = '\uE0000\uE001' AND lastName = $$it's$$ AND middleName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's\uE000\uE002$$ AND last_name = $$\uE0010\uE003$$ AND middle_name = 1 LIMIT 1",
                        whereLimit("firstName = $$it's\uE000\uE002$$ AND lastName = $$\uE0010\uE003$$ AND middleName = 1")));

        final StringBuilder allPrivateUse = new StringBuilder("$$");
        for (int ch = 0xe000; ch <= 0xf8ff; ch++) {
            allPrivateUse.append((char) ch);
        }
        allPrivateUse.append("$$");
        assertEquals("SELECT id FROM items WHERE v = " + allPrivateUse + " LIMIT 1",
                SCCB.select("id").from("items").where("v = " + allPrivateUse).limit(1).build().query());

        final String raw = "{k:$$Hello  World$$} AND v = " + allPrivateUse + " AND note = $$it's$$";
        assertEquals("SELECT id FROM items WHERE m = " + raw + " AND first_name = 1",
                PSC.select("id").from("items").where("m = " + raw + " AND firstName = 1").build().query());

        final String values = "'\uE000', '\uE000\uE000', $$One  Two$$, '\uE000\uE001', $$Three  Four$$, $$it's$$";
        assertEquals("SELECT id FROM items WHERE name IN (" + values + ") AND first_name = 1",
                PSC.select("id").from("items").where("name IN (" + values + ") AND firstName = 1").build().query());
    }

    @ParameterizedTest
    @ValueSource(strings = { "[[1, 2]]", "[['x]'], [$$a  b$$]]", "[1 -- ] in a comment\n]", "[['C:\\']]", "['C:\\']", "['C:\\', 'path']", "'C:\\'", "['a]']",
            "'a\\''b'", "\"A\\\"", "[']', 'C:\\', $$a  b$$]" })
    public void listLiteralsAndCqlQuotesPreserveNamingForLaterPredicates(final String literal) {
        final String expression = "firstName = " + literal + " AND lastName = 1";
        assertEquals("SELECT id FROM t WHERE first_name = " + literal + " AND last_name = 1 LIMIT 2",
                PSC.select("id").from("t").where(expression).limit(2).build().query());
    }

    @Test
    public void backslashQuoteAndBareHashPreservePredicates() {
        assertAll(() -> assertEquals("SELECT a FROM t WHERE first_name = 'C:\\' AND last_name = 1 LIMIT 1", whereLimit("firstName = 'C:\\' AND lastName = 1")),
                () -> assertEquals("SELECT a FROM t WHERE first_name = $$it's$$ AND last_name = 'C:\\' AND middle_name = 1 LIMIT 1",
                        whereLimit("firstName = $$it's$$ AND lastName = 'C:\\' AND middleName = 1")),
                () -> assertEquals("DELETE FROM t WHERE tenant_id = 1 # AND user_id = 2 IF EXISTS",
                        PSC.deleteFrom("t").where("tenantId = 1 # AND userId = 2").ifExists().build().query()),
                () -> assertEquals("SELECT id FROM t WHERE first_name = #{firstName} AND last_name = '#'",
                        PSC.select("id").from("t").where("firstName = #{firstName} AND lastName = '#'").build().query()));
    }

    @Test
    public void expressionEdgeCasesCoverBlankDoubleSlashCrStrayBracketStandInAndAppendErrors() {
        // appendStringExpr blank branch (L1900-1901)
        final CqlBuilder blankExprBuilder = PSC.select("id").from("t");
        assertThrows(IllegalArgumentException.class, () -> blankExprBuilder.appendStringExpr("   ", false));
        assertNotNull(blankExprBuilder.build().query());

        // stripCqlDoubleSlashComments with two // comments and \r terminator (L1866, L1872)
        assertEquals("SELECT id FROM t WHERE a = 1 AND b = 2", squash(PSC.select("id").from("t").where("a = 1 // c1\r AND b = 2 // c2").build().query()));

        // Stray ']' outside list, trailing lone '$', '-', '/', '*' at end of expression/column (L1198-1263, L1740-1780, L1989, L1997, L2004)
        assertAll(() -> assertTrue(PSC.select("id").from("t").where("a = 'x\\' AND b ] 1").build().query().contains("b ] 1")),
                () -> assertTrue(PSC.select("id").from("t").where("a = [1 # 2] AND b = #{p} AND c = $$x$$").build().query().contains("$$x$$")),
                () -> assertTrue(PSC.select("id").from("t").where("a = $$x$$ -- c\n AND b = 1").build().query().contains("$$x$$")),
                () -> assertTrue(PSC.select("id").from("t").where("a = 1 + $").build().query().endsWith("$")),
                () -> assertTrue(PSC.select("id").from("t").where("a = 1 -").build().query().endsWith("-")),
                () -> assertTrue(PSC.select("id").from("t").where("a = 1 /").build().query().endsWith("/")),
                () -> assertTrue(PSC.select("a$").from("t").build().query().contains("a$")),
                () -> assertTrue(PSC.select("a-").from("t").build().query().contains("a-")),
                () -> assertTrue(PSC.select("a/").from("t").build().query().contains("a/")),
                () -> assertTrue(PSC.select("a*").from("t").build().query().contains("a*")),
                // Non-EOF non-comment $, -, /, * in columns and expressions (L1198, L1261, L1263, L1740, L1772, L1780)
                () -> assertTrue(PSC.select("a$b", "a-b", "a/b", "a*b").from("t").build().query().contains("a$b")),
                () -> assertTrue(PSC.select("id").from("t").where("- 1").build().query().contains("- 1")),
                () -> assertTrue(PSC.select("id").from("t").where("/ 1").build().query().contains("/ 1")),
                () -> assertTrue(PSC.select("id").from("t").where("-").build().query().endsWith("-")),
                () -> assertTrue(PSC.select("id").from("t").where("/").build().query().endsWith("/")),
                () -> assertTrue(PSC.select("id").from("t").where("a = 1 $ b").build().query().contains("$")),
                // literalStandIn: '\uE000 at exact end of string (next == expr.length() L2063) + balance > 0 (L2068)
                () -> assertTrue(PSC.select("id").from("t").where("a = $$x$$ -- '\uE000").build().query().contains("$$x$$")),
                () -> assertTrue(
                        PSC.select("id").from("t").where("a = $$x$$ AND b = '\uE000\uE000\uE000' AND c = '\uE000\uE000'").build().query().contains("$$x$$")),
                () -> assertTrue(PSC.select("id").from("t").where("a = $$x$$ AND b = '\uE000\uE001' AND c = '\uE000'").build().query().contains("$$x$$")),
                // L2129: batchInsert().usingTTL(...) before into(...)
                () -> assertThrows(IllegalStateException.class, () -> PSC.batchInsert(List.of(Map.of("a", 1))).usingTTL(5)),
                // L3852: selectModifier on condition-only builder
                () -> assertThrows(IllegalStateException.class, () -> PSC.renderCondition(Filters.eq("a", 1), null).selectModifier("DISTINCT")),
                // append(String) with unclosed construct and top-level semicolon (L4004)
                () -> {
                    final CqlBuilder b = PSC.select("id").from("t");
                    assertThrows(IllegalArgumentException.class, () -> b.append(" WHERE a = 'unclosed"));
                    assertThrows(IllegalArgumentException.class, () -> b.append(" WHERE a = 1; DROP TABLE t"));
                    assertEquals("SELECT id FROM t", b.build().query());
                });
    }

    // ---- Comments, unclosed constructs & semicolons in raw expressions, columns & GROUP BY ----

    @ParameterizedTest
    @ValueSource(strings = { "x = 1 -- // remains a line comment\n", "x = 1 -- // remains a line comment\r\n", "x = 1 /* // and ' */ " })
    public void doubleSlashesInsideOtherCommentsDoNotHideLaterConditions(final String start) {
        assertEquals("SELECT id FROM items WHERE x = 1 AND y = 2 LIMIT 5", SCCB.select("id").from("items").where(start + "AND y = 2").limit(5).build().query());
    }

    @Test
    public void slashSlashCommentsAreStrippedFromStringConditionsAndExpressions() {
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
                () -> assertEquals("SELECT id FROM t WHERE url = 'http://x' AND \"col//x\" = 1",
                        PSC.select("id").from("t").where("url = 'http://x' AND \"col//x\" = 1").build().query()));
    }

    @Test
    public void rawExpressionCommentsClosedQuotesAndTrailingCommentsAfterBrackets() {
        final String path = "a = 'C:" + BS + "'";
        assertAll(() -> assertEquals("SELECT a FROM t WHERE " + path + " LIMIT 1", PSC.select("a").from("t").where(path).limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE " + path + " AND b = 1 LIMIT 1",
                        PSC.select("a").from("t").where(path + " /* x */ AND b = 1").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE " + path + " LIMIT 1", PSC.select("a").from("t").where(path + " -- x").limit(1).build().query()),
                () -> assertEquals("UPDATE t SET a = ? WHERE id = ? IF " + path,
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf(path + " -- x").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE a = 1 AND z = ?",
                        PSC.select("a").from("t").where(Filters.and(Filters.expr("a = 1 /* x */"), Filters.eq("z", 1))).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE a = '/*' AND b = $$/*$$ LIMIT 1",
                        PSC.select("a").from("t").where("a = '/*' AND b = $$/*$$").limit(1).build().query()),
                () -> assertEquals("UPDATE t USING TTL 3 SET a = ? WHERE id = ? IF b = 1",
                        squash(PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf("b = 1 -- c").usingTTL(3).build().query())),
                () -> assertEquals("DELETE FROM t WHERE id = ? IF b = 1",
                        squash(PSC.deleteFrom("t").where(Filters.eq("id", 1)).onlyIf("b = 1 /* c */").build().query())),
                () -> assertEquals("UPDATE t SET a = ? WHERE b = 1 IF c = ?",
                        squash(PSC.update("t").set("a").where("b = 1 /* 'x */").onlyIf(Filters.eq("c", 2)).build().query())),
                () -> assertEquals("UPDATE t SET a = ? WHERE id = ? IF b = 'a--b' AND \"q\"\"x\" = $$y$$",
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf("b = 'a--b' AND \"q\"\"x\" = $$y$$").build().query()),
                () -> assertEquals("SELECT id FROM t WHERE b = 'it''s' LIMIT 1", PSC.select("id").from("t").where("b = 'it''s'").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t ORDER BY a", PSC.select("a").from("t").append(Filters.orderBy("a /* c */")).build().query().trim()));

        final List<Executable> checks = new ArrayList<>();
        for (final Case c : rawExpressionsEndingInAComment()) {
            checks.add(() -> assertEquals(c.expected(), c.cql().get(), c.label()));
        }
        checks.add(() -> assertEquals("SELECT a FROM t2 WHERE id = 1 LIMIT 1", SCCB.select("a").from("t2").where("id = 1 -- c").limit(1).build().query()));
        assertAll(checks);
    }

    @Test
    public void rawExpressionsRejectUnclosedBlockCommentsUnclosedQuotesCommentsOnlyAndSemicolons() {
        for (final String expr : List.of("a = 'C:" + BS + "' /* x", "a = '" + BS + "' AND b = 'it''s' /* open", "a = 1 /* x", "a = 1 /* a */ /* b")) {
            assertAll(expr, () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where(expr).limit(1).build()),
                    () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf(expr).build()),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> PSC.select("a").from("t").where(Filters.and(Filters.expr(expr), Filters.eq("z", 1))).build()),
                    () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where(Filters.expr(expr)).limit(1).build()),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf(Filters.and(Filters.expr(expr), Filters.eq("z", 1))).build()));
        }
        assertThrows(IllegalArgumentException.class,
                () -> PSC.select("a").from("t").where(Filters.and(Filters.eq("a", Filters.expr("'C:" + BS + "' /* x")), Filters.eq("z", 1))).build());

        final CqlBuilder slashBlock = SCCB.select("id").from("items");
        final IllegalArgumentException slashError = assertThrows(IllegalArgumentException.class, () -> slashBlock.where("x = 1 /* // unfinished"));
        assertTrue(slashError.getMessage().contains("unclosed CQL block comment"), slashError::getMessage);
        assertEquals("SELECT id FROM items WHERE x = 2", slashBlock.where("x = 2").build().query());

        final CqlBuilder updateBlock = PSC.update("t").set("a").where(Filters.eq("id", 1));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> updateBlock.onlyIf("a = 'C:" + BS + "' /* x")).getMessage()
                .contains("unclosed CQL block comment"));
        assertEquals("UPDATE t SET a = ? WHERE id = ? IF b = 1", updateBlock.onlyIf("b = 1").build().query());

        for (final String expr : UNCLOSED_QUOTE_EXPRS) {
            final CqlBuilder update = PSC.update("t").set("a").where(Filters.eq("id", 1));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> update.onlyIf(expr), expr).getMessage().contains("unclosed CQL"));
            assertEquals("UPDATE t SET a = ? WHERE id = ? IF c = ?", update.onlyIf(Filters.eq("c", 2)).build().query());

            final CqlBuilder delete = PSC.deleteFrom("t").where(Filters.eq("id", 1));
            assertThrows(IllegalArgumentException.class, () -> delete.onlyIf(expr), expr);
            assertEquals("DELETE FROM t WHERE id = ? IF EXISTS", delete.ifExists().build().query());

            assertThrows(IllegalArgumentException.class,
                    () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf(Filters.and(Filters.expr(expr), Filters.eq("c", 2))), expr);
            assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a").where(expr).onlyIf(Filters.eq("c", 2)).build(), expr);
            assertThrows(IllegalArgumentException.class, () -> PSC.deleteFrom("t").where(expr).ifExists().build(), expr);
            assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").where(expr).limit(1).build(), expr);
            assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").where(Filters.and(Filters.expr(expr), Filters.eq("c", 1))).build(),
                    expr);
        }

        final CqlBuilder retryUpdate = PSC.update("t").set("a");
        assertThrows(IllegalArgumentException.class, () -> retryUpdate.where("b = 'x"));
        assertEquals("UPDATE t SET a = ? WHERE id = ?", retryUpdate.where(Filters.eq("id", 1)).build().query());

        final CqlBuilder retrySelect = PSC.select("id").from("t");
        assertThrows(IllegalArgumentException.class, () -> retrySelect.where(Filters.and(Filters.expr("b = $$x"), Filters.eq("c", 1))));
        assertEquals("SELECT id FROM t WHERE b = 1 LIMIT 1", retrySelect.where("b = 1").limit(1).build().query());

        for (final String expr : List.of("// x", "-- x", "/* x */", "/* a */ // b", "// a\n-- b", "/* open")) {
            final String expected = "CQL expression must contain more than comments: " + expr;
            assertAll(() -> assertEquals(expected, assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").where(expr)).getMessage()),
                    () -> {
                        final CqlBuilder update = PSC.update("t").set("a").where(Filters.eq("id", 1));
                        assertEquals(expected, assertThrows(IllegalArgumentException.class, () -> update.onlyIf(expr)).getMessage());
                        assertEquals("UPDATE t SET a = ? WHERE id = ? IF b = 1", update.onlyIf("b = 1").build().query());
                    });
        }
        for (final String expr : List.of("// x", " // a\n // b")) {
            assertEquals("CQL expression must contain more than comments: " + expr,
                    assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").where(Filters.and(Filters.expr(expr), Filters.eq("b", 1))))
                            .getMessage());
        }
        assertEquals("SELECT id FROM t WHERE a = 1 LIMIT 1", squash(PSC.select("id").from("t").where("// c\na = 1").limit(1).build().query()));

        final SqlExpression open = SqlExpression.of("'open");
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(Map.of("a", open)).into("t").ifNotExists().build()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.batchInsert(List.of(Map.of("a", open), Map.of("a", SqlExpression.of("1")))).into("t").build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(Map.of("a", open)).where(Filters.eq("id", 1)).build()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.update("t").set(Map.of("a", SqlExpression.of("$$x"))).where(Filters.eq("id", 1)).build()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.update("t").set(Map.of("a", SqlExpression.of("b + 1;"))).where(Filters.eq("id", 1))),
                () -> assertEquals("UPDATE t SET a = 'o''k' WHERE id = ?",
                        PSC.update("t").set(Map.of("a", SqlExpression.of("'o''k'"))).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES ($$x$$) IF NOT EXISTS",
                        PSC.insert(Map.of("a", SqlExpression.of("$$x$$"))).into("t").ifNotExists().build().query()));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where("a = 1; x").limit(1)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where("a = 1;")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where("a = 1 ;")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where(Filters.expr("a = 1; DROP TABLE t"))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.select("a").from("t").where(Filters.and(Filters.expr("a = 1;"), Filters.eq("b", 2)))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf("b = 1; x")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).onlyIf(Filters.expr("b = 1;"))));

        final CqlBuilder semiSelect = PSC.select("a").from("t");
        assertThrows(IllegalArgumentException.class, () -> semiSelect.where("a = 1; x"));
        assertEquals("SELECT a FROM t WHERE a = 1", semiSelect.where("a = 1").build().query());
    }

    @Test
    public void columnsOrderByAndGroupByRejectCommentsUnclosedQuotesAndSemicolons() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.insert("a//b").into("t").build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.delete("a//b").from("t").where(Filters.eq("id", 1)).build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").orderBy("id // c").build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").groupBy("id // c").limit(1).build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select(Map.of("a", "x//y")).from("t").build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a = a + 1 // c").where(Filters.eq("id", 1)).build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a*/2").from("t").build()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").append(Filters.orderBy("a;"))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").orderBy("a;")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").orderBy("a /* c */")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a;").from("t")));

        for (final String column : List.of("a 'x", "\"a", "a $$x")) {
            assertThrows(IllegalArgumentException.class,
                    () -> PSC.select("id").from("t").where(Filters.eq("k", 1)).orderBy(column).limit(1).allowFiltering().build(), column);
            assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").groupBy(column).limit(1).build(), column);
        }
        assertEquals("SELECT id FROM t WHERE k = ? ORDER BY \"A\" DESC LIMIT 1",
                PSC.select("id").from("t").where(Filters.eq("k", 1)).orderBy("\"A\" DESC").limit(1).build().query());

        final CqlBuilder query = PSC.select("id").from("items");
        final String sort = "rank($$alpha$$)";
        assertThrows(IllegalArgumentException.class, () -> query.orderBy(sort + " // trailing"));
        assertThrows(IllegalArgumentException.class, () -> query.orderBy("rank($$// unfinished)"));
        assertEquals("SELECT id FROM items ORDER BY " + sort, query.orderBy(sort).build().query());
    }

    @ParameterizedTest
    @ValueSource(strings = { "\"open(\" DESC", "col ASC /* tail */", "floor(ts, 1h)/*gap*/DESC", "col DESC // trailing",
            "floor(ts, 1h, $$value(with parens$$) DESC", "$$DESC$$ ASC" })
    public void groupByDirectionsAreRejectedBesideQuotesAndComments(final String expression) {
        final CqlBuilder select = PSC.select("id").from("items");
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> select.append(Filters.groupBy(Filters.expr(expression))));
        assertTrue(error.getMessage().contains("GROUP BY with a sort direction"), error::getMessage);
        assertEquals("SELECT id FROM items GROUP BY id", select.groupBy("id").build().query());
    }

    @ParameterizedTest
    @ValueSource(strings = { "\"foo DESC, bar\"", "floor(ts, 1h, $$) DESC, value($$)" })
    public void commasAndDirectionsInsideQuotesDoNotSplitGroupByItems(final String column) {
        assertEquals("SELECT id FROM items GROUP BY " + column, PSC.select("id").from("items").append(Filters.groupBy(Filters.expr(column))).build().query());
    }

    // ---- USING string option lexical validation & comment handling ----

    @Test
    public void usingOptionStringsRejectNullBlankCommentOnlyUnclosedAndSemicolonValues() {
        for (final String value : Arrays.asList(null, "", "  ")) {
            assertTrue(assertThrows(IllegalArgumentException.class, () -> PSC.insert("a").into("t").usingTTL(value)).getMessage()
                    .contains("can't be null or blank"));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> PSC.insert("a").into("t").usingTimestamp(value)).getMessage()
                    .contains("can't be null or blank"));
        }

        final List<Supplier<CqlBuilder>> timestampTargets = new ArrayList<>(USING_OPTION_TARGETS);
        timestampTargets.add(() -> PSC.deleteFrom("t").where(Filters.eq("id", 1)));
        timestampTargets.add(() -> PSC.deleteFrom("t"));

        for (final String value : UNCLOSED_BLOCK_COMMENT_VALUES) {
            for (final Supplier<CqlBuilder> target : USING_OPTION_TARGETS) {
                final CqlBuilder builder = target.get();
                assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> builder.usingTTL(value), value).getMessage().contains("unclosed CQL block comment"));
                assertFalse(builder.usingTTL(5).build().query().contains("/*"), value);
            }
            for (final Supplier<CqlBuilder> target : timestampTargets) {
                final CqlBuilder builder = target.get();
                assertTrue(assertThrows(IllegalArgumentException.class, () -> builder.usingTimestamp(value), value).getMessage()
                        .contains("unclosed CQL block comment"));
                assertFalse(builder.usingTimestampMicros(7).build().query().contains("/*"), value);
            }
        }

        final List<String[]> unclosedQuotes = List.of(new String[] { "5 'x", "string literal" }, new String[] { "'a''", "string literal" },
                new String[] { "5 \"x", "quoted identifier" }, new String[] { "5 $$x", "dollar-quoted string" },
                new String[] { "$$a$$ $$b", "dollar-quoted string" });
        for (final String[] c : unclosedQuotes) {
            for (final Supplier<CqlBuilder> target : USING_OPTION_TARGETS) {
                final CqlBuilder builder = target.get();
                assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> builder.usingTimestamp(c[0]), c[0]).getMessage().contains("unclosed CQL " + c[1]));
                assertFalse(builder.usingTTL(5).build().query().contains(c[0]), c[0]);
                assertThrows(IllegalArgumentException.class, () -> target.get().usingTTL(c[0]), c[0]);
            }
        }

        for (final String value : List.of("// c", "-- c", "/* c */", " /* a */ -- b\n ", "// a\n// b", "-- c\r\n")) {
            for (final Supplier<CqlBuilder> target : USING_OPTION_TARGETS) {
                final CqlBuilder builder = target.get();
                assertEquals("'TTL' value must contain more than comments: " + value,
                        assertThrows(IllegalArgumentException.class, () -> builder.usingTTL(value), value).getMessage());
                final String cql = builder.usingTTL(5).build().query();
                assertTrue(cql.contains("USING TTL 5") && !cql.contains("--") && !cql.contains("/"), cql);
            }
            for (final Supplier<CqlBuilder> target : timestampTargets) {
                final CqlBuilder builder = target.get();
                assertEquals("'TIMESTAMP' value must contain more than comments: " + value,
                        assertThrows(IllegalArgumentException.class, () -> builder.usingTimestamp(value), value).getMessage());
                final String cql = builder.usingTimestampMicros(7).build().query();
                assertTrue(cql.contains("USING TIMESTAMP 7") && !cql.contains("--") && !cql.contains("/"), cql);
            }
        }

        final List<Map<String, Object>> batchRows = List.of(Map.of("a", 1), Map.of("a", 2));
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.insert("a").into("t").usingTTL("5;")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert("a").into("t").usingTimestamp("1; DROP TABLE t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(batchRows).into("t").usingTTL("5;")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(batchRows).into("t").usingTimestamp("1;")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a").usingTTL("5 ;").where(Filters.eq("id", 1))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.deleteFrom("t").usingTimestamp(";1").where(Filters.eq("id", 1))));

        final CqlBuilder recoverable = PSC.batchInsert(batchRows).into("t");
        assertThrows(IllegalArgumentException.class, () -> recoverable.usingTTL("5;"));
        assertEquals(
                "BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TTL 5 AND TIMESTAMP 1000;"
                        + " INSERT INTO t (a) VALUES (?) USING TTL 5 AND TIMESTAMP 1000; APPLY BATCH",
                recoverable.usingTTL(5).usingTimestamp(1L).build().query());
    }

    @Test
    public void usingOptionStringsHandleValidCommentsQuotesAndSemicolonsInsideQuotes() {
        final List<Map<String, Object>> batchRows = List.of(Map.of("a", 1), Map.of("a", 2));
        assertAll(() -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 86400", PSC.insert("a").into("t").usingTTL("86400").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL ? AND TIMESTAMP :ts",
                        PSC.insert("a").into("t").usingTTL("?").usingTimestamp(":ts").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL -1", PSC.insert("a").into("t").usingTTL("-1").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TIMESTAMP 10 / 2 - 1",
                        PSC.insert("a").into("t").usingTimestamp("10 / 2 - 1").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL '/*' AND TIMESTAMP $$/*$$",
                        PSC.insert("a").into("t").usingTTL("'/*'").usingTimestamp("$$/*$$").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL \"q\"\"x\"", PSC.insert("a").into("t").usingTTL("\"q\"\"x\"").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL /* c */ 5", PSC.insert("a").into("t").usingTTL("/* c */ 5").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL -- c\n5", PSC.insert("a").into("t").usingTTL("-- c\n5").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL '--'", PSC.insert("a").into("t").usingTTL("'--'").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TIMESTAMP $$//$$", PSC.insert("a").into("t").usingTimestamp("$$//$$").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 5 /* x */ AND TIMESTAMP 7000",
                        PSC.insert("a").into("t").usingTTL("5 /* x */").usingTimestamp(7L).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 5 // x\n AND TIMESTAMP 7000",
                        PSC.insert("a").into("t").usingTTL("5 // x\n").usingTimestamp(7L).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 5 -- x\r\n", PSC.insert("a").into("t").usingTTL("5 -- x\r\n").build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 'a//b' AND TIMESTAMP $$--$$",
                        PSC.insert("a").into("t").usingTTL("'a//b'").usingTimestamp("$$--$$").build().query()),
                () -> assertEquals("UPDATE t USING TTL 5 /* x */ SET a = ? WHERE id = ?",
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).usingTTL("5 /* x */").build().query()),
                () -> assertEquals("UPDATE t USING TTL 5 // x\n SET a = ? WHERE id = ?",
                        PSC.update("t").set("a").where(Filters.eq("id", 1)).usingTTL("5 // x").build().query()),
                () -> assertEquals("UPDATE t USING TIMESTAMP 5 -- x\n AND TTL 6 SET a = ? WHERE id = ?",
                        PSC.update("t").set("a").usingTimestamp("5 -- x").usingTTL(6).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE t USING TTL 5 -- x\n SET a = ? WHERE id = ? IF b = ?",
                        PSC.update("t").set("a").usingTTL("5 -- x").where(Filters.eq("id", 1)).onlyIf(Filters.eq("b", 2)).build().query()),
                () -> assertEquals("UPDATE sample_entity USING TTL 5 // x\n SET first_name = ?, email = ? WHERE id = ?",
                        PSC.update(SampleEntity.class).usingTTL("5 // x").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("DELETE FROM t USING TIMESTAMP 5 -- x\n WHERE id = ?",
                        PSC.deleteFrom("t").where(Filters.eq("id", 1)).usingTimestamp("5 -- x").build().query()),
                () -> assertEquals("DELETE FROM t USING TIMESTAMP 5 // x\n WHERE id = ?",
                        PSC.deleteFrom("t").usingTimestamp("5 // x").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TIMESTAMP 5 // tail\n AND TTL 60",
                        PSC.insert("a").into("t").usingTimestamp("5 // tail").usingTTL(60).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) IF NOT EXISTS USING TTL 5 -- x\n",
                        PSC.insert("a").into("t").usingTTL("5 -- x").ifNotExists().build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) // c\n USING TTL 5 // x\n AND TIMESTAMP 7000",
                        PSC.insert("a").into("t").append(" // c").usingTTL("5 // x").usingTimestamp(7L).build().query()),
                () -> assertEquals(
                        "BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TIMESTAMP 'a''b' AND TTL $$x;y$$;"
                                + " INSERT INTO t (a) VALUES (?) USING TIMESTAMP 'a''b' AND TTL $$x;y$$; APPLY BATCH",
                        PSC.batchInsert(batchRows).into("t").usingTimestamp("'a''b'").usingTTL("$$x;y$$").build().query()),
                () -> assertEquals(
                        "BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TTL 86400 // one day\n AND TIMESTAMP ?;"
                                + " INSERT INTO t (a) VALUES (?) USING TTL 86400 // one day\n AND TIMESTAMP ?; APPLY BATCH",
                        PSC.batchInsert(batchRows).into("t").usingTTL("86400 // one day").usingTimestamp("?").build().query()),
                () -> assertEquals(
                        "BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TIMESTAMP 1 -- ts\n;"
                                + " INSERT INTO t (a) VALUES (?) USING TIMESTAMP 1 -- ts\n; APPLY BATCH",
                        PSC.batchInsert(batchRows).into("t").usingTimestamp("1 -- ts").build().query()),
                () -> assertEquals(
                        "BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TTL 5 /* ; */ AND TIMESTAMP 1000;"
                                + " INSERT INTO t (a) VALUES (?) USING TTL 5 /* ; */ AND TIMESTAMP 1000; APPLY BATCH",
                        PSC.batchInsert(batchRows).into("t").usingTTL("5 /* ; */").usingTimestamp(1L).build().query()),
                () -> assertEquals(
                        "BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TTL 5 -- ;\n AND TIMESTAMP 1000;"
                                + " INSERT INTO t (a) VALUES (?) USING TTL 5 -- ;\n AND TIMESTAMP 1000; APPLY BATCH",
                        PSC.batchInsert(batchRows).into("t").usingTTL("5 -- ;").usingTimestamp(1L).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE a = ';' LIMIT 1", PSC.select("a").from("t").where("a = ';'").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE a = $$x;y$$ LIMIT 1", PSC.select("a").from("t").where("a = $$x;y$$").limit(1).build().query()),
                () -> assertEquals("SELECT \"a;b\" FROM t", PSC.select("\"a;b\"").from("t").build().query()),
                () -> assertEquals("INSERT INTO t (\"a;b\") VALUES (?) USING TTL 5", PSC.insert("\"a;b\"").into("t").usingTTL(5).build().query()),
                () -> assertEquals("UPDATE items USING TTL 60 SET value = ? WHERE key = $$v$$",
                        PSC.update("items").set("value").where("key = $$v$$").usingTTL(60).build().query()),
                () -> assertEquals("UPDATE items USING TTL 60 SET value = ? WHERE key = 'it''s $$'",
                        PSC.update("items").set("value").append(" WHERE key = 'it''s $$'").usingTTL(60).build().query()),
                () -> assertEquals("UPDATE items USING TTL 60 SET value = ? WHERE key = 1",
                        PSC.update("items").set("value").where("key = 1 -- done").usingTTL(60).build().query()),
                () -> assertEquals("UPDATE items USING TTL 60 SET value = ? WHERE key = 1",
                        PSC.update("items").set("value").where("key = /* c */ 1").usingTTL(60).build().query()));
    }

    @ParameterizedTest
    @MethodSource("batchExpressions")
    public void batchClausesIgnoreQuotedAndCommentedSeparators(final String expression, final String expectedValue) {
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
    public void insertClausesIgnoreQuotedAndCommentedUsingTokens(final String expression, final String expectedValue) {
        final String query = SCCB.insert(Map.of("value", SqlExpression.of(expression))).into("items").usingTTL(60).ifNotExists().build().query();
        assertEquals("INSERT INTO items (value) VALUES (" + expectedValue + ") IF NOT EXISTS USING TTL 60", query);
    }

    @ParameterizedTest
    @ValueSource(strings = { "1 /* ; USING ignored */", "1 -- ; USING ignored\n", "1 // ; USING ignored\r\n" })
    public void rawTimestampCommentsDoNotSplitBatchStatementsOrHideLaterOptions(final String timestamp) {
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

    // ---- append(String) validation, trailing // comments & line breaks ----

    @Test
    public void appendValidatesSeparatorsAndUnclosedConstructsAndReportsIncompleteStatementFirst() {
        assertThrows(IllegalStateException.class, () -> PSC.insert("a").append(" x;"));
        assertThrows(IllegalStateException.class, () -> PSC.select("a").append(" WHERE a = 'x"));

        final CqlBuilder builder = PSC.select("a").from("t");
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> builder.append(" WHERE a = 1;")),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.append(" WHERE a = 1; DROP TABLE t")),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.appendIf(true, " WHERE a = 1;")),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.appendIfOrElse(false, " ALLOW FILTERING", " WHERE a = 1;")),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.append(" WHERE a = 'x")),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.append(" WHERE \"a = 1")),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.append(" WHERE a = $$x")),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.append(" WHERE a = 'it''s")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> builder.append(" /* x")).getMessage().contains("block comment")),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.append((String) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> builder.append(" ")));
        assertEquals("SELECT a FROM t WHERE a = 2", builder.where("a = 2").build().query());

        final CqlBuilder update = PSC.update("t").set("a");
        assertThrows(IllegalArgumentException.class, () -> update.append(" WHERE id = 1;"));
        assertEquals("UPDATE t SET a = ? WHERE id = ?", update.where(Filters.eq("id", 1)).build().query());

        final CqlBuilder quoteInsert = PSC.insert("x").into("t");
        assertThrows(IllegalArgumentException.class, () -> quoteInsert.append(" 'unterminated"));
        assertEquals("INSERT INTO t (x) VALUES (?) 'it''s USING' USING TTL 60", quoteInsert.append(" 'it''s USING'").usingTTL(60).build().query());

        final CqlBuilder dollarInsert = PSC.insert("x").into("t");
        assertThrows(IllegalArgumentException.class, () -> dollarInsert.append(" $$notclosed"));
        assertEquals("INSERT INTO t (x) VALUES (?) $$ USING $$ USING TTL 60", dollarInsert.append(" $$ USING $$").usingTTL(60).build().query());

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

    @Test
    public void trailingSlashSlashCommentStartsNextClauseOrFragmentOnNewLineAcrossAllStatements() {
        final List<Executable> checks = new ArrayList<>();
        for (final Case c : statementsWithASlashSlashFragment()) {
            checks.add(() -> {
                final String cql = c.cql().get();
                assertEquals(c.expected(), cql, c.label());
                for (int comment = cql.indexOf("//"); comment >= 0; comment = cql.indexOf("//", comment + 2)) {
                    final int lineEnd = cql.indexOf('\n', comment);
                    assertTrue(lineEnd > comment, c.label() + ": " + cql);
                    assertTrue(List.of("// c", "// d", "// trace 42").contains(cql.substring(comment, lineEnd)), c.label() + ": " + cql);
                }
                assertFalse(cql.endsWith("// c"), c.label());
            });
        }
        assertAll(checks);

        assertAll(
                () -> assertEquals("INSERT INTO t (a) VALUES (?) USING TTL 5 // c\n AND TIMESTAMP 7000",
                        PSC.insert("a").into("t").usingTTL(5).append(" // c").usingTimestamp(7).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) // c\n USING TTL 5 AND TIMESTAMP 7000",
                        PSC.insert("a").into("t").append(" // c").usingTTL(5).usingTimestamp(7).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) // c\n IF NOT EXISTS USING TTL 5",
                        PSC.insert("a").into("t").append(" // c").ifNotExists().usingTTL(5).build().query()),
                () -> assertEquals("INSERT INTO t (a) VALUES (?) -- c\n USING TTL 5", PSC.insert("a").into("t").append(" -- c").usingTTL(5).build().query()),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (a) VALUES (?) USING TTL 5; INSERT INTO t (a) VALUES (?) USING TTL 5; APPLY BATCH // c\n",
                        PSC.batchInsert(List.of(Map.of("a", 1), Map.of("a", 2))).into("t").append(" // c").usingTTL(5).build().query()),
                () -> assertEquals("SELECT a FROM t // c\n", SCCB.select("a").from("t").append(" // c").build().query()),
                () -> assertEquals("SELECT a FROM t WHERE id = :id // c\n",
                        NSC.select("a").from("t").where(Filters.eq("id", 1)).append("// c").build().query()),
                () -> assertEquals("UPDATE t SET a = 7 WHERE id = 1 // c\n",
                        SCCB.update("t").set(Map.of("a", 7)).where(Filters.eq("id", 1)).append("// c").build().query()),
                () -> assertEquals("SELECT a FROM t // c\n ALLOW FILTERING",
                        PSC.select("a").from("t").appendIf(true, "// c").appendIf(true, "ALLOW FILTERING").build().query()),
                () -> assertEquals("SELECT a FROM t // c\n LIMIT 5",
                        PSC.select("a").from("t").appendIfOrElse(true, "// c", "x").append("LIMIT 5").build().query()),
                () -> assertEquals("SELECT a FROM t // c\n LIMIT 5",
                        PSC.select("a").from("t").appendIfOrElse(false, "x", "// c").appendIfOrElse(true, "LIMIT 5", "y").build().query()),
                () -> assertEquals("SELECT a FROM t // a\n // b\n LIMIT 1",
                        PSC.select("a").from("t").append("// a").append("// b").append("LIMIT 1").build().query()),
                () -> assertEquals("SELECT a FROM t -- c\n LIMIT 5", PSC.select("a").from("t").append("-- c").append("LIMIT 5").build().query()),
                () -> assertEquals("SELECT a FROM t // c -- d\n ALLOW FILTERING",
                        PSC.select("a").from("t").append("// c -- d").allowFiltering().build().query()),
                () -> assertEquals("SELECT a FROM t // c -- d\n LIMIT 1", PSC.select("a").from("t").append("// c -- d").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t -- c // d\n LIMIT 1", PSC.select("a").from("t").append("-- c // d").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t // c\n LIMIT 1", PSC.select("a").from("t").append("// c\n").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t // c\r LIMIT 1", PSC.select("a").from("t").append("// c\r").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t -- c\n", PSC.select("a").from("t").append("-- c").build().query()),
                () -> assertEquals("SELECT a FROM t /* // c */ LIMIT 1", PSC.select("a").from("t").append("/* // c */").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE u = 'http://x' LIMIT 1",
                        PSC.select("a").from("t").append("WHERE u = 'http://x'").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE u = $$a // b$$ LIMIT 1",
                        PSC.select("a").from("t").append("WHERE u = $$a // b$$").limit(1).build().query()),
                () -> assertEquals("SELECT a FROM t // c\n LEFT JOIN u ON t.id = u.id",
                        PSC.select("a").from("t").append("// c").leftJoin("u").on("t.id = u.id").build().query()));

        final SP continuedSet = PSC.update("t").set(Map.of("a", 7)).append("// c").set(Map.of("b", 9)).where(compositeKey()).build();
        assertEquals("UPDATE t SET a = ? // c\n, b = ? WHERE id = ? AND ck = ?", continuedSet.query());
        assertEquals(List.of(7, 9, 1, 1), continuedSet.parameters());
        assertEquals(4, ParsedCql.parse(continuedSet.query()).parameterCount());
        assertEquals("UPDATE t SET a = ? , b = ? WHERE id = ? AND ck = ?", ParsedCql.parse(continuedSet.query()).parameterizedCql());
        assertEquals("UPDATE t SET a = 7 // c\n, b = 9 WHERE id = 1 AND ck = 1",
                SCCB.update("t").set(Map.of("a", 7)).append("// c").set(Map.of("b", 9)).where(compositeKey()).build().query());
        assertEquals("UPDATE t SET a = 7 -- c\n, b = 9 WHERE id = 1 AND ck = 1",
                SCCB.update("t").set(Map.of("a", 7)).append("-- c").set(Map.of("b", 9)).where(compositeKey()).build().query());

        for (final String rejected : List.of("LIMIT 5;", "WHERE a = 'x", "/* open", " ", "")) {
            final CqlBuilder builder = PSC.select("a").from("t").append("// c");
            try {
                assertThrows(IllegalArgumentException.class, () -> builder.append(rejected), rejected);
                assertThrows(IllegalArgumentException.class, () -> builder.appendIf(true, rejected), rejected);
            } finally {
                assertEquals("SELECT a FROM t // c\n", builder.build().query(), rejected);
            }
        }
        final CqlBuilder reusable = PSC.select("a").from("t").append("// c");
        assertThrows(IllegalArgumentException.class, () -> reusable.append((String) null));
        assertThrows(IllegalArgumentException.class, () -> reusable.append("LIMIT 5;"));
        assertEquals("SELECT a FROM t // c\n LIMIT 5", reusable.append("LIMIT 5").build().query());
    }

    // ---- Helpers & fixtures ----

    record Case(String label, String expected, Supplier<String> cql) {
    }

    private static String whereLimit(final String expr) {
        return PSC.select("a").from("t").where(expr).limit(1).build().query();
    }

    private static String squash(final String cql) {
        return cql.replaceAll("\\s+", " ").trim();
    }

    private static Condition compositeKey() {
        return Filters.and(Filters.eq("id", 1), Filters.eq("ck", 1));
    }

    private static Map<String, Object> batchRow(final int id) {
        final Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("ck", 1);
        row.put("a", 5);
        return row;
    }

    private static List<Case> statementsWithASlashSlashFragment() {
        final List<Case> cases = new ArrayList<>();
        cases.add(new Case("select", "SELECT a FROM t // c\n", () -> PSC.select("a").from("t").append("// c").build().query()));
        cases.add(new Case("select where", "SELECT a FROM t WHERE id = ? // trace 42\n",
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).appendIf(true, "// trace 42").build().query()));
        cases.add(new Case("select distinct", "SELECT DISTINCT id FROM t // c\n",
                () -> PSC.select("id").selectModifier("DISTINCT").from("t").append("// c").build().query()));
        cases.add(new Case("insert", "INSERT INTO t (id, ck, a) VALUES (?, ?, ?) // c\n",
                () -> PSC.insert("id", "ck", "a").into("t").append("// c").build().query()));
        cases.add(new Case("update", "UPDATE t SET a = ? WHERE id = ? AND ck = ? // c\n",
                () -> PSC.update("t").set("a").where(compositeKey()).append("// c").build().query()));
        cases.add(new Case("delete", "DELETE FROM t WHERE id = ? AND ck = ? // c\n",
                () -> PSC.deleteFrom("t").where(compositeKey()).append("// c").build().query()));
        cases.add(new Case("batch insert",
                "BEGIN BATCH INSERT INTO t (id, ck, a) VALUES (?, ?, ?); INSERT INTO t (id, ck, a) VALUES (?, ?, ?); APPLY BATCH // c\n",
                () -> PSC.batchInsert(List.of(batchRow(1), batchRow(2))).into("t").append("// c").build().query()));
        cases.add(
                new Case("appendIfOrElse", "SELECT a FROM t // c\n", () -> PSC.select("a").from("t").appendIfOrElse(false, "LIMIT 1", "// c").build().query()));
        cases.add(new Case("update usingTTL", "UPDATE t USING TTL 5 SET a = ? WHERE id = ? AND ck = ? // c\n",
                () -> PSC.update("t").set("a").where(compositeKey()).append("// c").usingTTL(5).build().query()));
        cases.add(new Case("delete usingTimestamp", "DELETE FROM t USING TIMESTAMP 5000 WHERE id = ? AND ck = ? // c\n",
                () -> PSC.deleteFrom("t").where(compositeKey()).append("// c").usingTimestamp(5L).build().query()));
        cases.add(new Case("where(Condition)", "SELECT a FROM t // c\n WHERE id = ?",
                () -> PSC.select("a").from("t").append("// c").where(Filters.eq("id", 1)).build().query()));
        cases.add(new Case("where(String)", "SELECT a FROM t // c\n WHERE id = 1",
                () -> PSC.select("a").from("t").append("// c").where("id = 1").build().query()));
        cases.add(new Case("limit", "SELECT a FROM t WHERE id = ? // c\n LIMIT 5",
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).append("// c").limit(5).build().query()));
        cases.add(new Case("orderBy", "SELECT a FROM t WHERE id = ? // c\n ORDER BY ck",
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).append("// c").orderBy("ck").build().query()));
        cases.add(new Case("groupBy", "SELECT a FROM t WHERE id = ? // c\n GROUP BY id",
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).append("// c").groupBy("id").build().query()));
        cases.add(new Case("allowFiltering", "SELECT a FROM t WHERE a = ? // c\n ALLOW FILTERING",
                () -> PSC.select("a").from("t").where(Filters.eq("a", 1)).append("// c").allowFiltering().build().query()));
        cases.add(new Case("append(Condition)", "SELECT a FROM t WHERE id = ? // c\n LIMIT 5",
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).append("// c").append(Filters.limit(5)).build().query()));
        cases.add(new Case("append(String)", "SELECT a FROM t WHERE id = ? // c\n LIMIT 5",
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).append("// c").append("LIMIT 5").build().query()));
        cases.add(new Case("appendIf(String) twice", "SELECT a FROM t WHERE id = ? // c\n // d\n LIMIT 5",
                () -> PSC.select("a").from("t").where(Filters.eq("id", 1)).appendIf(true, "// c").appendIf(true, "// d").limit(5).build().query()));
        cases.add(new Case("update set continued", "UPDATE t SET a = ? // c\n, b = ? WHERE id = ? AND ck = ?",
                () -> PSC.update("t").set(Map.of("a", 7)).append("// c").set(Map.of("b", 9)).where(compositeKey()).build().query()));
        cases.add(new Case("update where", "UPDATE t SET a = ? // c\n WHERE id = ? AND ck = ? IF b = ?",
                () -> PSC.update("t").set("a").append("// c").where(compositeKey()).onlyIf(Filters.eq("b", 2)).build().query()));
        cases.add(new Case("onlyIf(Condition)", "UPDATE t SET a = ? WHERE id = ? AND ck = ? // c\n IF b = ?",
                () -> PSC.update("t").set("a").where(compositeKey()).append("// c").onlyIf(Filters.eq("b", 1)).build().query()));
        cases.add(new Case("onlyIf(String)", "UPDATE t SET a = ? WHERE id = ? AND ck = ? // c\n IF b = 1",
                () -> PSC.update("t").set("a").where(compositeKey()).append("// c").onlyIf("b = 1").build().query()));
        cases.add(new Case("update ifExists", "UPDATE t SET a = ? WHERE id = ? AND ck = ? // c\n IF EXISTS",
                () -> PSC.update("t").set("a").where(compositeKey()).append("// c").ifExists().build().query()));
        cases.add(new Case("delete ifExists", "DELETE FROM t WHERE id = ? AND ck = ? // c\n IF EXISTS",
                () -> PSC.deleteFrom("t").where(compositeKey()).append("// c").ifExists().build().query()));
        cases.add(new Case("insert ifNotExists", "INSERT INTO t (id, ck, a) VALUES (?, ?, ?) // c\n IF NOT EXISTS",
                () -> PSC.insert("id", "ck", "a").into("t").append("// c").ifNotExists().build().query()));
        cases.add(new Case("insert usingTTL", "INSERT INTO t (id, ck, a) VALUES (?, ?, ?) // c\n USING TTL 5",
                () -> PSC.insert("id", "ck", "a").into("t").append("// c").usingTTL(5).build().query()));
        cases.add(new Case("insert usingTimestamp", "INSERT INTO t (id, ck, a) VALUES (?, ?, ?) // c\n USING TIMESTAMP 5000",
                () -> PSC.insert("id", "ck", "a").into("t").append("// c").usingTimestamp(5L).build().query()));
        cases.add(new Case("join on", "SELECT a FROM t // c\n JOIN u ON t.id = u.id",
                () -> PSC.select("a").from("t").append("// c").join("u").on("t.id = u.id").build().query()));
        return cases;
    }

    private static List<Case> rawExpressionsEndingInAComment() {
        final List<Case> cases = new ArrayList<>();
        final Map<String, Object> setList = new LinkedHashMap<>();
        setList.put("l", Filters.expr("[']'] -- c"));
        setList.put("a", 9);
        final Map<String, Object> insertRow = new LinkedHashMap<>();
        insertRow.put("id", 2);
        insertRow.put("fl", Filters.expr("[']'] -- c"));
        insertRow.put("a", 5);
        final Condition xRow = Filters.and(Filters.eq("id", 1), Filters.eq("fl", Filters.expr("['x']")));

        cases.add(new Case("where(String) limit", "SELECT a FROM t2 WHERE id = 1 AND fl >= [']'] LIMIT 1",
                () -> SCCB.select("a").from("t2").where("id = 1 AND fl >= [']'] -- c").limit(1).build().query()));
        cases.add(new Case("where(expr) limit", "SELECT a FROM t2 WHERE id = 1 AND fl >= ['[a]'] LIMIT 1",
                () -> SCCB.select("a").from("t2").where(Filters.expr("id = 1 AND fl >= ['[a]'] -- c")).limit(1).build().query()));
        cases.add(new Case("expression value limit", "SELECT a FROM t2 WHERE id = 1 AND fl >= [']'] LIMIT 1",
                () -> SCCB.select("a")
                        .from("t2")
                        .where(Filters.and(Filters.eq("id", 1), Filters.ge("fl", Filters.expr("[']'] -- c"))))
                        .limit(1)
                        .build()
                        .query()));
        cases.add(new Case("orderBy", "SELECT a FROM t2 WHERE id = 1 AND fl >= [']'] ORDER BY fl",
                () -> SCCB.select("a").from("t2").where("id = 1 AND fl >= [']'] -- c").orderBy("fl").build().query()));
        cases.add(new Case("allowFiltering", "SELECT a FROM t2 WHERE a = 0 AND fl = [']'] ALLOW FILTERING",
                () -> SCCB.select("a").from("t2").where("a = 0 AND fl = [']'] -- c").allowFiltering().build().query()));
        cases.add(new Case("junction", "SELECT a FROM t2 WHERE fl >= [']'] AND id = 1",
                () -> SCCB.select("a").from("t2").where(Filters.and(Filters.expr("fl >= [']'] -- c"), Filters.eq("id", 1))).build().query()));
        cases.add(new Case("delete onlyIf", "DELETE FROM t2 WHERE id = 1 AND fl = [']'] IF a = 99 -- audit\n",
                () -> SCCB.deleteFrom("t2").where("id = 1 AND fl = [']'] -- c").onlyIf(Filters.eq("a", 99)).append("-- audit").build().query()));
        cases.add(new Case("delete ifExists", "DELETE FROM t2 WHERE id = 1 AND fl = ['q]'] IF EXISTS",
                () -> SCCB.deleteFrom("t2").where("id = 1 AND fl = ['q]'] -- c").ifExists().build().query()));
        cases.add(new Case("update onlyIf", "UPDATE t2 SET a = ? WHERE id = 1 AND fl = [']'] IF a = ?",
                () -> PSC.update("t2").set(Map.of("a", 7)).where("id = 1 AND fl = [']'] -- c").onlyIf(Filters.eq("a", 99)).build().query()));
        cases.add(new Case("set continued", "UPDATE t2 SET l = [']'], a = 9 WHERE id = 1 AND fl = ['x']",
                () -> SCCB.update("t2").set(setList).where(xRow).build().query()));
        cases.add(new Case("insert value", "INSERT INTO t2 (id, fl, a) VALUES (2, [']'], 5)", () -> SCCB.insert(insertRow).into("t2").build().query()));
        cases.add(new Case("onlyIf(String) ends the statement", "UPDATE t2 SET a = 7 WHERE id = 1 AND fl = ['x'] IF l = [']']",
                () -> SCCB.update("t2").set(Map.of("a", 7)).where(xRow).onlyIf("l = [']'] -- c").build().query()));
        cases.add(new Case("backslash literal", "SELECT a FROM t2 WHERE id = 1 AND s = 'C:\\' LIMIT 1 ALLOW FILTERING",
                () -> SCCB.select("a").from("t2").where("id = 1 AND s = 'C:\\' -- c").limit(1).allowFiltering().build().query()));
        return cases;
    }

    static Stream<Arguments> batchExpressions() {
        return Stream.of(Arguments.of("1 /* ; USING fake */", "1"), Arguments.of("1 -- ; USING fake\n", "1"), Arguments.of("$$a;b$$", "$$a;b$$"),
                Arguments.of("'O''Brien; USING fake'", "'O''Brien; USING fake'"));
    }

    static Stream<Arguments> insertExpressions() {
        return Stream.of(Arguments.of("1 /* USING fake */", "1"), Arguments.of("1 -- USING fake\n", "1"),
                Arguments.of("'a''b USING fake'", "'a''b USING fake'"));
    }

    public static class SampleEntity {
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
}
