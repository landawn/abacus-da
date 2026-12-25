/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.SqlParameter;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Positional parameter rewriting, binding order, coalesce ({@code ??}) and ternary ({@code ? :})
 * disambiguation, bound {@code IS ?} predicates, and SQL comment stripping in raw subqueries.
 */
public class CosmosQueryParameterTest extends MockitoTestBase {

    private static final String SUB_QUERY = "SELECT VALUE 1 FROM t IN c.tags WHERE ";

    @Mock
    private CosmosContainer container;

    private ArgumentCaptor<SqlQuerySpec> query;
    private CosmosContainerExecutor snakeExecutor;
    private CosmosContainerExecutor camelExecutor;

    @BeforeEach
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void setUp() {
        final CosmosPagedIterable<Object> rows = mock(CosmosPagedIterable.class);
        query = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(rows.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        when(container.queryItems(query.capture(), any(), any())).thenReturn(rows);
        snakeExecutor = new CosmosContainerExecutor(container, NamingPolicy.SNAKE_CASE);
        camelExecutor = new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE);
    }

    // ---- Positional placeholder rewriting and count validation ----

    @ParameterizedTest(name = "{0}")
    @MethodSource("literalCases")
    void rewritePreservesLiteralsAndBindsPlaceholders(final String scenario, final String sql, final int count, final String expected) throws Exception {
        assertEquals(expected, rewriteMethod().invoke(null, sql, count));
    }

    @ParameterizedTest(name = "{0} with {1} parameters")
    @MethodSource("mismatchedCounts")
    void rewriteRejectsParameterCountMismatch(final String sql, final int count, final String message) throws Exception {
        final Method method = rewriteMethod();
        final InvocationTargetException wrapper = assertThrows(InvocationTargetException.class, () -> method.invoke(null, sql, count));
        final IllegalArgumentException error = assertInstanceOf(IllegalArgumentException.class, wrapper.getCause());
        assertTrue(error.getMessage().contains(message), error.getMessage());
    }

    @Test
    void moreThan32ParametersAreNamedInOrder() {
        final List<String> values = new ArrayList<>();
        final StringBuilder placeholders = new StringBuilder();

        for (int i = 0; i < 40; i++) {
            values.add("v" + i);
            placeholders.append(i == 0 ? "" : ", ").append("@p").append(i);
        }

        camelExecutor.streamItems(Filters.in("id", values), ParamItem.class).toList();

        final SqlQuerySpec spec = query.getValue();
        assertEquals("SELECT * FROM paramItem c WHERE c.id IN (" + placeholders + ")", spec.getQueryText());
        assertEquals(40, spec.getParameters().size());

        for (int i = 0; i < 40; i++) {
            final SqlParameter parameter = spec.getParameters().get(i);
            assertEquals("@p" + i, parameter.getName());
            assertEquals("v" + i, parameter.getValue(Object.class));
        }
    }

    // ---- Coalesce (??) and placeholder pairing ----

    @Test
    void coalesceOperatorIsNotCountedAsPlaceholders() throws Exception {
        final List<String> rendered = new ArrayList<>();

        for (final Condition condition : List.of(Filters.and(Filters.eq("id", "1"), Filters.expr("(score ?? 0) > 1")),
                Filters.and(Filters.expr("(score ?? 0) > 1"), Filters.eq("id", "1")),
                Filters.and(Filters.expr("(score ?? 0) > 1"), Filters.in("name", List.of("a", "b"))),
                Filters.and(Filters.eq("id", "1"), Filters.expr("(score ?? bonus ?? 0) > 1")),
                Filters.and(Filters.eq("id", "1"), Filters.expr("(score??0) > 1")),
                Filters.and(Filters.between("id", "a", "b"), Filters.expr("(name ?? '') != ''"), Filters.in("name", List.of("x", "y"))),
                Filters.expr("(score ?? 0) > 1"))) {
            snakeExecutor.streamItems(condition, TestItem.class).toList();
            final SqlQuerySpec spec = query.getValue();
            rendered.add(spec.getQueryText() + " " + spec.getParameters().stream().map(p -> p.getValue(Object.class)).toList());
        }

        assertEquals(List.of("SELECT * FROM test_item c WHERE (c.id = @p0) AND ((c.score ?? 0) > 1) [1]",
                "SELECT * FROM test_item c WHERE ((c.score ?? 0) > 1) AND (c.id = @p0) [1]",
                "SELECT * FROM test_item c WHERE ((c.score ?? 0) > 1) AND (c.name IN (@p0, @p1)) [a, b]",
                "SELECT * FROM test_item c WHERE (c.id = @p0) AND ((c.score ?? c.bonus ?? 0) > 1) [1]",
                "SELECT * FROM test_item c WHERE (c.id = @p0) AND ((c.score??0) > 1) [1]",
                "SELECT * FROM test_item c WHERE (c.id BETWEEN @p0 AND @p1) AND ((c.name ?? '') != '') AND (c.name IN (@p2, @p3)) [a, b, x, y]",
                "SELECT * FROM test_item c WHERE (c.score ?? 0) > 1 []"), rendered);

        assertEquals("SELECT * FROM c WHERE c.a = @p0 AND (c.b??c.d) > @p1",
                rewriteMethod().invoke(null, "SELECT * FROM c WHERE c.a = ? AND (c.b??c.d) > ?", 2));
    }

    @Test
    void coalesceNextToRawSubQueryBindingAndRawTernary() {
        snakeExecutor.streamItems(
                Filters.and(Filters.eq("id", "1"), Filters.in("name", Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE (t ???) = 1", List.of("a")))),
                TestItem.class).toList();

        final SqlQuerySpec spec = query.getValue();
        assertTrue(spec.getQueryText().startsWith("SELECT * FROM test_item c WHERE (c.id = @p0) AND "), spec.getQueryText());
        assertTrue(spec.getQueryText().contains("??@p1) = 1"), spec.getQueryText());
        assertEquals(List.of("@p0", "@p1"), spec.getParameters().stream().map(SqlParameter::getName).toList());
        assertEquals(List.of("1", "a"), spec.getParameters().stream().map(p -> p.getValue(String.class)).toList());

        snakeExecutor.streamItems(Filters.and(Filters.eq("id", "1"), Filters.expr("(score > 0 ? score ?? 0 : 1) > 0")), TestItem.class).toList();

        final SqlQuerySpec ternary = query.getValue();
        assertEquals("SELECT * FROM test_item c WHERE (c.id = @p0) AND ((c.score > 0 ? c.score ?? 0 : 1) > 0)", ternary.getQueryText());
        assertEquals(List.of("1"), ternary.getParameters().stream().map(p -> p.getValue(String.class)).toList());
    }

    @Test
    void coalescePairingAndPlaceholderCountingEdgeCases() throws Exception {
        final Method method = rewriteMethod();

        assertAll(() -> assertEquals("(c.t ??@p0) = 1", method.invoke(null, "(c.t ???) = 1", 1)),
                () -> assertEquals("(c.t ????) = @p0", method.invoke(null, "(c.t ????) = ?", 1)),
                () -> assertEquals("c.a ?? @p0 ?? c.b", method.invoke(null, "c.a ?? ? ?? c.b", 1)),
                () -> assertEquals("@p0 @p1", method.invoke(null, "? ?", 2)), () -> assertEquals("(@p0,@p1)", method.invoke(null, "(?,?)", 2)),
                () -> assertEquals("c.n = 'a''??' AND c.d = \"x\\\"??\" AND c.a = @p0",
                        method.invoke(null, "c.n = 'a''??' AND c.d = \"x\\\"??\" AND c.a = ?", 1)));

        final InvocationTargetException e = assertThrows(InvocationTargetException.class, () -> method.invoke(null, "c.a = ??", 1));
        assertInstanceOf(IllegalArgumentException.class, e.getCause());
        assertEquals("Query parameter count mismatch: expected 1 placeholders but found 0", e.getCause().getMessage());
    }

    // ---- Ternary (? :) vs. positional placeholder ----

    @Test
    void ternaryInRawExpressionIsNotCountedAsPlaceholder() {
        assertAll(
                () -> assertTernaryQuery("SELECT * FROM ternaryItem c WHERE (c.name = @p0) AND (c.flag ? c.a : c.b)", List.of(":"),
                        Filters.and(Filters.eq("name", ":"), Filters.expr("flag ? a : b"))),
                () -> assertTernaryQuery("SELECT * FROM ternaryItem c WHERE (c.name = @p0) AND (c.flag?c.a:c.b)", List.of("x"),
                        Filters.and(Filters.eq("name", "x"), Filters.expr("flag?a:b"))),
                () -> assertTernaryQuery("SELECT * FROM ternaryItem c WHERE (c.id = @p0) AND (c.a ?? c.b ? 'x?' : \"y:\")", List.of("1"),
                        Filters.and(Filters.eq("id", "1"), Filters.expr("a ?? b ? 'x?' : \"y:\""))),
                () -> assertTernaryQuery("SELECT * FROM ternaryItem c WHERE (c.id = @p0) AND (((c.score > 0) ? 1 : 0) = 1)", List.of("1"),
                        Filters.and(Filters.eq("id", "1"), Filters.expr("((score > 0) ? 1 : 0) = 1"))),
                () -> assertTernaryQuery("SELECT * FROM ternaryItem c WHERE (c.id = @p0) AND ({k: c.flag ? c.a : c.b} = c.meta)", List.of("1"),
                        Filters.and(Filters.eq("id", "1"), Filters.expr("{k: flag ? a : b} = meta"))),
                () -> assertTernaryQuery(
                        "SELECT * FROM ternaryItem c WHERE (c.name IN (@p0, @p1)) AND (c.flag ? c.a : c.b) AND (c.score BETWEEN @p2 AND @p3) AND (c.a LIKE @p4)",
                        List.of("x", "y", 1, 2, "z%"), Filters.and(Filters.in("name", Arrays.asList("x", "y")), Filters.expr("flag ? a : b"),
                                Filters.between("score", 1, 2), Filters.like("a", "z%"))));
    }

    @Test
    void ternaryInRawSubqueryIsNotCountedAsPlaceholder() {
        assertAll(
                () -> assertTernaryQuery(
                        "SELECT * FROM ternaryItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t = @p1 AND (t ? 1 : 0) = 1))",
                        List.of("x", "q"),
                        Filters.and(Filters.eq("id", "x"),
                                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t = ? AND (t ? 1 : 0) = 1", List.of("q"))))),
                () -> assertTernaryQuery(
                        "SELECT * FROM ternaryItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE (t ? @p1 : 0) = 1))",
                        List.of("x", "q"),
                        Filters.and(Filters.eq("id", "x"),
                                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE (t ? ? : 0) = 1", List.of("q"))))),
                () -> assertTernaryQuery(
                        "SELECT * FROM ternaryItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE (t.f ? IS_NULL(@p1) : false)))",
                        List.of("x", "q"), Filters.and(Filters.eq("id", "x"),
                                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE (t.f ? ? IS NULL : false)", List.of("q"))))));
    }

    @Test
    void positionalRewriteTellsPlaceholderFromTernary() throws Exception {
        final Method method = rewriteMethod();

        assertAll(() -> assertEquals("c.f ? @p0 : @p1", method.invoke(null, "c.f ? ? : ?", 2)),
                () -> assertEquals("c.f ? c.a : @p0", method.invoke(null, "c.f ? c.a : ?", 1)), () -> assertEquals("@p0 @p1", method.invoke(null, "? ?", 2)),
                () -> assertEquals("(c.t ??@p0) ? 1 : 0", method.invoke(null, "(c.t ???) ? 1 : 0", 1)),
                () -> assertEquals("SELECT DISTINCT @p0 FROM t", method.invoke(null, "SELECT DISTINCT ? FROM t", 1)),
                () -> assertEquals("SELECT VALUE @p0 FROM t WHERE NOT @p1 AND t.a ESCAPE @p2",
                        method.invoke(null, "SELECT VALUE ? FROM t WHERE NOT ? AND t.a ESCAPE ?", 3)),
                () -> assertEquals("c.and ? @p0 : 1", method.invoke(null, "c.and ? ? : 1", 1)),
                () -> assertEquals("(t.a XOR @p0) = true", method.invoke(null, "(t.a XOR ?) = true", 1)),
                () -> assertEquals("(t.a xor @p0) ? 1 : 0", method.invoke(null, "(t.a xor ?) ? 1 : 0", 1)));

        final InvocationTargetException e = assertThrows(InvocationTargetException.class, () -> method.invoke(null, "c.f ? c.a : c.b", 1));
        assertInstanceOf(IllegalArgumentException.class, e.getCause());
        assertEquals("Query parameter count mismatch: expected 1 placeholders but found 0", e.getCause().getMessage());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', value = { "? 'x:y' | false", "? ['x:y', 1] : 2 | true", "? [1, 2], other : 3 | false",
            "? x] : other | false", "? {'k':1} : other | true", "? x} : other | false", "? field | false", "? f(x, y) : other | true" })
    void ternaryColonMustBeOutsideTrueBranchAndInSameExpression(final String expression, final boolean expected) throws Exception {
        final Method match = CosmosContainerExecutor.class.getDeclaredMethod("hasMatchingTernaryColon", String.class, int.class);
        match.setAccessible(true);
        assertEquals(expected, match.invoke(null, expression, 0));
    }

    // ---- Bound subquery predicates and compact syntax ----

    @Test
    void subqueryTextWithParametersIsBound() {
        snakeExecutor.streamItems(Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE t = ?", List.of("x"))), TestItem.class).toList();

        final SqlQuerySpec spec = query.getValue();
        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE t = @p0)", spec.getQueryText());
        assertEquals(List.of("x"), spec.getParameters().stream().map(p -> p.getValue(Object.class)).toList());
    }

    @Test
    void boundIsPlaceholderBecomesEqualityButCoalesceStays() {
        assertQuery(NamingPolicy.CAMEL_CASE, ParamItem.class, null,
                Filters.and(Filters.eq("id", "1"),
                        Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.a IS ? AND t.b IS NOT ? AND (t.c IS ?? 1)", List.of(7, 8))),
                        Filters.expr("flag IS ?? true")),
                "SELECT * FROM paramItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t.a = @p1 AND t.b != @p2"
                        + " AND (t.c IS ?? 1))) AND (c.flag IS ?? true)",
                List.of("1", 7, 8));
    }

    @Test
    void boundIsTestsPreserveQuotedLiteralsAndParameterOrder() {
        final String text = "SELECT VALUE 1 FROM t IN c.tags WHERE\n(t.x)\tis not\t? AND t.y IS ? AND t.z = 'IS NULL ?'";
        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE\n(t.x) != @p0 AND t.y = @p1 AND t.z = 'IS NULL ?')",
                parameterizedSubquery(text, List.of(1, 2)));
    }

    @Test
    void compactBoundPredicatesKeepParameterNamesSeparateFromKeywords() {
        camelExecutor
                .streamItems(Filters.exists(Filters.subQuery("SELECT VALUE? FROM t IN c.tags WHERE t.score IS NOT?AND (t.active)IS? OR t.id=?OR t.other = ?",
                        List.of("label", 2, true, 7, 9))), ParamItem.class)
                .toList();
        final SqlQuerySpec spec = query.getValue();
        assertTrue(
                spec.getQueryText()
                        .endsWith(" WHERE EXISTS (SELECT VALUE @p0 FROM t IN c.tags WHERE t.score != @p1 AND (t.active) = @p2 OR t.id=@p3 OR t.other = @p4)"),
                spec.getQueryText());
        assertEquals(List.of("@p0", "@p1", "@p2", "@p3", "@p4"), spec.getParameters().stream().map(SqlParameter::getName).toList());
    }

    @Test
    void compactBoundTestsRespectUnaryNotAndSkipQuotedTextAndConditionalOperators() {
        camelExecutor.streamItems(
                Filters.exists(
                        Filters.subQuery("SELECT VALUE [t.flag? 'IS?' : 'IS NOT?', t.cost ?? 0] FROM t IN c.tags WHERE NOT(t.active)IS NOT?", List.of(true))),
                ParamItem.class).toList();
        final SqlQuerySpec spec = query.getValue();
        assertTrue(
                spec.getQueryText()
                        .endsWith(" WHERE EXISTS (SELECT VALUE [t.flag? 'IS?' : 'IS NOT?', t.cost ?? 0] FROM t IN c.tags WHERE NOT((t.active) != @p0))"),
                spec.getQueryText());
        assertEquals(List.of("@p0"), spec.getParameters().stream().map(SqlParameter::getName).toList());
    }

    @Test
    void compactConditionalAfterAliasNamedIsDoesNotConsumeOuterParameter() {
        final Condition conditional = Filters.expr("EXISTS (SELECT VALUE is?1:0 FROM is IN c.flags)");
        camelExecutor.streamItems(conditional, ParamItem.class).toList();
        final SqlQuerySpec standalone = query.getValue();
        assertTrue(standalone.getQueryText().contains(" is?1:0 FROM is IN c.flags"), standalone.getQueryText());

        camelExecutor.streamItems(Filters.and(conditional, Filters.eq("id", "root")), ParamItem.class).toList();
        final SqlQuerySpec combined = query.getValue();
        assertTrue(combined.getQueryText().contains(" is?1:0 FROM is IN c.flags"), combined.getQueryText());
        assertTrue(combined.getQueryText().contains("c.id = @p0"), combined.getQueryText());
        assertEquals(1, combined.getParameters().size());
    }

    @Test
    void adjacentProjectionParameterKeepsPositionAndQualifiedValuesRemainOperands() {
        final String subquery = "SELECT TOP ? VALUE? + t.value-1 IS NULL FROM t IN c.tags WHERE t.x = ?";
        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT TOP @p0 VALUE IS_NULL(@p1 + t[\"value\"]-1) FROM t IN c.tags WHERE t.x = @p2)",
                parameterizedSubquery(subquery, List.of(1, 2, 3)));
        assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT TOP @p0 IS_NULL((t.x)) FROM t IN c.tags)",
                parameterizedSubquery("SELECT TOP ?(t.x) IS NULL FROM t IN c.tags", List.of(1)));
    }

    // ---- Comments in raw subqueries ----

    @Test
    void questionMarkInsideSubQueryCommentIsNoPlaceholder() {
        assertAll(() -> assertSubQuery("t.h = ? /* was t.h = ? */", List.of("a"), "t.h = @p0  "),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ParamItem.class, null,
                        Filters.and(Filters.eq("id", 1), Filters.exists(Filters.subQuery(SUB_QUERY + "t.h = ? /* was t.h = ? */", List.of("a")))),
                        "SELECT * FROM paramItem c WHERE (c.id = @p0) AND (EXISTS (" + SUB_QUERY + "t.h = @p1  ))", List.of(1, "a")),
                () -> assertSubQuery("t.h = ? -- or t.g = ?\n", List.of("a"), "t.h = @p0  \n"),
                () -> assertSubQuery("t.h = ? /* ? */ AND t.g = ?", List.of("a", "b"), "t.h = @p0   AND t.g = @p1"),
                () -> assertSubQuery("t.h = ? -- ? ?\nAND t.g = ?", List.of("a", "b"), "t.h = @p0  \nAND t.g = @p1"),
                () -> assertSubQuery("t.h = ?/*?*/AND t.g = ?", List.of("a", "b"), "t.h = @p0 AND t.g = @p1"), () -> {
                    try {
                        assertSubQuery("t.h = ? --?\r AND t.g = ?", List.of("a", "b"), "t.h = @p0  \r AND t.g = @p1\n");
                    } catch (final IllegalArgumentException e) {
                        assertTrue(e.getMessage().contains("Ambiguous '--' line comment ended by a lone carriage return"), e.getMessage());
                    }
                }, () -> assertSubQuery("t.h = ? --?\r\n AND t.g = ?", List.of("a", "b"), "t.h = @p0  \r\n AND t.g = @p1"),
                () -> assertSubQuery("t.h = ? -- the end", List.of("a"), "t.h = @p0  \n"),
                () -> assertSubQuery("t.h --1\n AND t.g = ?", List.of("b"), "t.h  \n AND t.g = @p0"));
    }

    @Test
    void commentsAreRemovedBeforeEveryRewrite() {
        assertAll(() -> assertSubQuery("t.h = ? -- don't\n AND t.y IS NULL AND t.g = ?", List.of("a", "b"), "t.h = @p0  \n AND IS_NULL(t.y) AND t.g = @p1"),
                () -> assertSubQuery("t.h = ? /* it's */ AND t.y IS NULL AND t.g = ?", List.of("a", "b"), "t.h = @p0   AND IS_NULL(t.y) AND t.g = @p1"),
                () -> assertSubQuery("t.h = ? /* it's */ AND t.value = ?", List.of("a", "b"), "t.h = @p0   AND t[\"value\"] = @p1"),
                () -> assertSubQuery("t.h = ? -- \"q\n AND t.order = ?", List.of("a", "b"), "t.h = @p0  \n AND t[\"order\"] = @p1"),
                () -> assertSubQuery("t.h = ? /* x IS NULL */ AND t.g = ?", List.of("a", "b"), "t.h = @p0   AND t.g = @p1"),
                () -> assertSubQuery("t.h = ? -- t.x IS NULL\n AND t.g = ?", List.of("a", "b"), "t.h = @p0  \n AND t.g = @p1"),
                () -> assertSubQuery("t.a = ? AND (t.f /* x */ ? 1 : 0) = 1", List.of("a"), "t.a = @p0 AND (t.f   ? 1 : 0) = 1"),
                () -> assertSubQuery("t.a = ? AND (t.f ? -- c\n 1 : 0) = 1", List.of("a"), "t.a = @p0 AND (t.f ?  \n 1 : 0) = 1"),
                () -> assertSubQuery("t.h = ? /* IS NaN */ AND t.g = ?", List.of("a", "b"), "t.h = @p0   AND t.g = @p1"));
    }

    @Test
    void commentMarkersThatAreNoCommentAreKept() {
        assertAll(
                () -> assertSubQuery("t.h = '-- x' AND t[\"a--b\"] = ? AND t.g = \"/* y */\"", List.of("a"),
                        "t.h = '-- x' AND t[\"a--b\"] = @p0 AND t.g = \"/* y */\""),
                () -> assertSubQuery("t.h = 'it''s -- ?' AND t.g = 'x\\'-- ?' AND t.k = ?", List.of("a"),
                        "t.h = 'it''s -- ?' AND t.g = 'x\\'-- ?' AND t.k = @p0\n"),
                () -> assertSubQuery("t.h - ? / ? = 1 AND t.g = - -1", List.of(1, 2), "t.h - @p0 / @p1 = 1 AND t.g = - -1"),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, CommentColumnItem.class, List.of("ab", "pq", "x"),
                        Filters.and(Filters.eq("ab", "q"), Filters.in("pq", List.of(1, 2))),
                        "SELECT VALUE { \"ab\": c[\"a--b\"], \"pq\": c[\"p/*q\"], \"x\": c.x } FROM commentColumnItem c"
                                + " WHERE (c[\"a--b\"] = @p0) AND (c[\"p/*q\"] IN (@p1, @p2))",
                        List.of("q", 1, 2)),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ParamItem.class, List.of("CONCAT(name, \"--\")", "x"), Filters.eq("x", "1"),
                        "SELECT VALUE { \"CONCAT(name, \\\"--\\\")\": CONCAT(c.name, \"--\"), \"x\": c.x } FROM paramItem c WHERE c.x = @p0", List.of("1")));
    }

    @Test
    void columnNamePassRemovesComments() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("rewriteCosmosColumnNames", String.class, List.class, String.class, boolean.class,
                boolean.class);
        method.setAccessible(true);

        assertAll(() -> assertEquals("a = ?  ", method.invoke(null, "a = ? /* ? */", null, null, false, true)),
                () -> assertEquals("a = ?  ", method.invoke(null, "a = ? /* ? ", null, null, false, true)),
                () -> assertEquals("a = ?  ", method.invoke(null, "a = ? -- ?", null, null, false, true)),
                () -> assertEquals("a = ?   AND b = ?", method.invoke(null, "a = ? /**/ AND b = ?", null, null, false, true)),
                () -> assertEquals("a = ?   ? */ AND b = ?", method.invoke(null, "a = ? /* /* ? */ ? */ AND b = ?", null, null, false, true)),
                () -> assertEquals("SELECT * FROM a--b c WHERE c[\"x-1\"] = 1  ",
                        method.invoke(null, "SELECT * FROM a--b c WHERE x-1 = 1 -- x-1", List.of("x-1"), " FROM a--b c", false, true)),
                () -> assertEquals("a = ? /* ? */", method.invoke(null, "a = ? /* ? */", null, null, false, false)));
    }

    // ---- Helpers and fixtures ----

    private static Stream<Arguments> literalCases() {
        return Stream.of(Arguments.of("NoPlaceholders", "SELECT * FROM c WHERE c.id = 'static'", 0, "SELECT * FROM c WHERE c.id = 'static'"),
                Arguments.of("MultiPlaceholder", "SELECT * FROM c WHERE c.a = ? AND c.b = ? AND c.c = ?", 3,
                        "SELECT * FROM c WHERE c.a = @p0 AND c.b = @p1 AND c.c = @p2"),
                Arguments.of("QuestionMarkInsideSingleQuotes", "SELECT * FROM c WHERE c.name = 'a?b' AND c.id = ?", 1,
                        "SELECT * FROM c WHERE c.name = 'a?b' AND c.id = @p0"),
                Arguments.of("QuestionMarkInsideDoubleQuotes", "SELECT * FROM c WHERE c.name = \"a?b\" AND c.id = ?", 1,
                        "SELECT * FROM c WHERE c.name = \"a?b\" AND c.id = @p0"),
                Arguments.of("BackslashEscapedQuote", "SELECT * FROM c WHERE c.name = \"a\\\"?b\" AND c.id = ?", 1,
                        "SELECT * FROM c WHERE c.name = \"a\\\"?b\" AND c.id = @p0"),
                Arguments.of("EscapedSingleQuote", "SELECT * FROM c WHERE c.name = 'O''Brien' AND c.id = ?", 1,
                        "SELECT * FROM c WHERE c.name = 'O''Brien' AND c.id = @p0"));
    }

    private static Stream<Arguments> mismatchedCounts() {
        return Stream.of(Arguments.of("SELECT * FROM c WHERE c.id = ? AND c.name = ?", 1, "expected 1 placeholders but found 2"),
                Arguments.of("SELECT * FROM c WHERE a=? AND b=? AND c=?", 2, "expected 2 placeholders but found 3"),
                Arguments.of("SELECT * FROM c", 1, "expected 1 placeholders but found 0"));
    }

    private static Method rewriteMethod() throws NoSuchMethodException {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("rewritePositionalParameters", String.class, int.class);
        method.setAccessible(true);
        return method;
    }

    private String parameterizedSubquery(final String text, final List<?> values) {
        snakeExecutor.streamItems(null, Filters.exists(Filters.subQuery(text, values)), TestItem.class).toList();
        final SqlQuerySpec spec = query.getValue();
        final List<SqlParameter> parameters = spec.getParameters();
        assertEquals(values.size(), parameters.size());
        for (int i = 0; i < values.size(); i++) {
            assertEquals("@p" + i, parameters.get(i).getName());
            assertEquals(values.get(i), parameters.get(i).getValue(Object.class));
        }
        return spec.getQueryText();
    }

    private void assertSubQuery(final String where, final List<?> parameters, final String expectedWhere) {
        assertQuery(NamingPolicy.CAMEL_CASE, ParamItem.class, null, Filters.exists(Filters.subQuery(SUB_QUERY + where, parameters)),
                "SELECT * FROM paramItem c WHERE EXISTS (" + SUB_QUERY + expectedWhere + ")", parameters);
    }

    private void assertTernaryQuery(final String expectedQuery, final List<?> expectedParameters, final Condition condition) {
        assertQuery(NamingPolicy.CAMEL_CASE, TernaryItem.class, null, condition, expectedQuery, expectedParameters);
    }

    private void assertQuery(final NamingPolicy namingPolicy, final Class<?> type, final List<String> selectPropNames, final Condition condition,
            final String expectedQuery, final List<?> expectedParameters) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(selectPropNames, condition, type).toList();

        final SqlQuerySpec spec = query.getValue();
        assertEquals(expectedQuery, spec.getQueryText());
        assertEquals(expectedParameters, spec.getParameters().stream().map(p -> p.getValue(Object.class)).toList());
    }

    public static class TestItem {
        public String id;
        public String name;
    }

    public static class TernaryItem {
        public String id;
        public String name;
        public int score;
    }

    public static class ParamItem {
        public String id;
        public String name;
        public boolean flag;
        public int bits;
        public String x;
        public Map<String, Object> meta;
        public List<String> tags;
    }

    public static class CommentColumnItem {
        public String id;
        public String x;
        @Column("a--b")
        public String ab;
        @Column("p/*q")
        public String pq;
    }
}
