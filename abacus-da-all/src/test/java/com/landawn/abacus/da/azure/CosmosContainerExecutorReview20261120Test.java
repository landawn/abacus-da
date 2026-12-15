package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Regression tests for a set of 2026-11-20 fixes: Cosmos DB's conditional operator {@code ?} is not a positional placeholder, and a
 * selected expression is qualified and rewritten like the condition (also one the SQL builder emits without an alias).
 */
public class CosmosContainerExecutorReview20261120Test extends MockitoTestBase {

    @Mock
    private CosmosContainer container;

    private ArgumentCaptor<SqlQuerySpec> query;

    private CosmosContainerExecutor executor;

    @BeforeEach
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void setUp() {
        final CosmosPagedIterable<Object> rows = mock(CosmosPagedIterable.class);
        query = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(rows.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        when(container.queryItems(query.capture(), any(), any())).thenReturn((CosmosPagedIterable) rows);
        executor = new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE);
    }

    /**
     * Regression: a ternary {@code ?} in a raw expression was counted as a positional placeholder, so every condition that also
     * carried a parameter value failed with "Query parameter count mismatch: expected 1 placeholders but found 2".
     */
    @Test
    public void testTernaryInRawExpressionIsNotCountedAsPlaceholder() {
        assertAll(
                () -> assertQuery("SELECT * FROM ternaryItem c WHERE (c.name = @p0) AND (c.flag ? c.a : c.b)", List.of(":"),
                        Filters.and(Filters.eq("name", ":"), Filters.expr("flag ? a : b"))),
                // glued: abacus-query reads ":b" as a named parameter and leaves it bare; it is still qualified
                () -> assertQuery("SELECT * FROM ternaryItem c WHERE (c.name = @p0) AND (c.flag?c.a:c.b)", List.of("x"),
                        Filters.and(Filters.eq("name", "x"), Filters.expr("flag?a:b"))),
                // after a literal, a closing parenthesis, a coalesce chain; quoted question marks and colons are text
                () -> assertQuery("SELECT * FROM ternaryItem c WHERE (c.id = @p0) AND (c.a ?? c.b ? 'x?' : \"y:\")", List.of("1"),
                        Filters.and(Filters.eq("id", "1"), Filters.expr("a ?? b ? 'x?' : \"y:\""))),
                () -> assertQuery("SELECT * FROM ternaryItem c WHERE (c.id = @p0) AND (((c.score > 0) ? 1 : 0) = 1)", List.of("1"),
                        Filters.and(Filters.eq("id", "1"), Filters.expr("((score > 0) ? 1 : 0) = 1"))),
                () -> assertQuery("SELECT * FROM ternaryItem c WHERE (c.id = @p0) AND ({k: c.flag ? c.a : c.b} = c.meta)", List.of("1"),
                        Filters.and(Filters.eq("id", "1"), Filters.expr("{k: flag ? a : b} = meta"))),
                // generated placeholders after operators, IN, BETWEEN and LIKE are still bound in order around a ternary
                () -> assertQuery(
                        "SELECT * FROM ternaryItem c WHERE (c.name IN (@p0, @p1)) AND (c.flag ? c.a : c.b) AND (c.score BETWEEN @p2 AND @p3) AND (c.a LIKE @p4)",
                        List.of("x", "y", 1, 2, "z%"), Filters.and(Filters.in("name", Arrays.asList("x", "y")), Filters.expr("flag ? a : b"),
                                Filters.between("score", 1, 2), Filters.like("a", "z%"))));
    }

    /**
     * A raw subquery's ternary is not a binding either, and a placeholder right after a ternary delimiter (its true branch) is one:
     * before, {@code (t ? ? : 0)} counted both question marks.
     */
    @Test
    public void testTernaryInRawSubqueryIsNotCountedAsPlaceholder() {
        assertAll(
                () -> assertQuery(
                        "SELECT * FROM ternaryItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t = @p1 AND (t ? 1 : 0) = 1))",
                        List.of("x", "q"),
                        Filters.and(Filters.eq("id", "x"),
                                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t = ? AND (t ? 1 : 0) = 1", List.of("q"))))),
                () -> assertQuery("SELECT * FROM ternaryItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE (t ? @p1 : 0) = 1))",
                        List.of("x", "q"),
                        Filters.and(Filters.eq("id", "x"),
                                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE (t ? ? : 0) = 1", List.of("q"))))),
                // the IS NULL operand scan applies the same rule: the true-branch placeholder is the operand, not a delimiter
                () -> assertQuery(
                        "SELECT * FROM ternaryItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE (t.f ? IS_NULL(@p1) : false)))",
                        List.of("x", "q"), Filters.and(Filters.eq("id", "x"),
                                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE (t.f ? ? IS NULL : false)", List.of("q"))))));
    }

    /** Edge cases of the placeholder counter itself. */
    @Test
    public void testPositionalRewriteTellsPlaceholderFromTernary() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("rewritePositionalParameters", String.class, int.class);
        method.setAccessible(true);

        assertAll(() -> assertEquals("c.f ? @p0 : @p1", method.invoke(null, "c.f ? ? : ?", 2)),
                () -> assertEquals("c.f ? c.a : @p0", method.invoke(null, "c.f ? c.a : ?", 1)), () -> assertEquals("@p0 @p1", method.invoke(null, "? ?", 2)), // a trailing '?' is never a delimiter
                () -> assertEquals("(c.t ??@p0) ? 1 : 0", method.invoke(null, "(c.t ???) ? 1 : 0", 1)),
                () -> assertEquals("SELECT DISTINCT @p0 FROM t", method.invoke(null, "SELECT DISTINCT ? FROM t", 1)),
                () -> assertEquals("SELECT VALUE @p0 FROM t WHERE NOT @p1 AND t.a ESCAPE @p2",
                        method.invoke(null, "SELECT VALUE ? FROM t WHERE NOT ? AND t.a ESCAPE ?", 3)),
                () -> assertEquals("c.and ? @p0 : 1", method.invoke(null, "c.and ? ? : 1", 1)),
                // XOR introduces an operand, as abacus-query's raw-binding validation reads it
                () -> assertEquals("(t.a XOR @p0) = true", method.invoke(null, "(t.a XOR ?) = true", 1)),
                () -> assertEquals("(t.a xor @p0) ? 1 : 0", method.invoke(null, "(t.a xor ?) ? 1 : 0", 1)));

        final InvocationTargetException e = assertThrows(InvocationTargetException.class, () -> method.invoke(null, "c.f ? c.a : c.b", 1));
        assertInstanceOf(IllegalArgumentException.class, e.getCause());
        assertEquals("Query parameter count mismatch: expected 1 placeholders but found 0", e.getCause().getMessage());
    }

    /**
     * Regression: a selected expression the SQL builder emits unchanged, without an alias (no property of the entity, or a leading
     * {@code [}), failed with "Unexpected generated projection"; it is now a VALUE member keyed by its text and qualified like the
     * condition. An aliased {@code x IS NULL} was sent as {@code c.x IS NULL}, which Cosmos DB rejects.
     */
    @Test
    public void testProjectionAcceptsTernaryBracketAndIsNull() {
        assertAll(() -> assertEquals("SELECT VALUE { \"flag ? a : b\": c.flag ? c.a : c.b } FROM ternaryItem c", select("flag ? a : b")),
                () -> assertEquals("SELECT VALUE { \"[name IS NULL]\": [IS_NULL(c.name)] } FROM ternaryItem c", select("[name IS NULL]")),
                () -> assertEquals("SELECT VALUE { \"[name IS NOT NULL]\": [NOT IS_NULL(c.name)] } FROM ternaryItem c", select("[name IS NOT NULL]")),
                () -> assertEquals("SELECT VALUE { \"name IS NULL\": IS_NULL(c.name) } FROM ternaryItem c", select("name IS NULL")),
                () -> assertEquals("SELECT VALUE { \"id\": c.id, \"x ? y : z\": c.x ? c.y : c.z, \"[1, name]\": [1, c.name] } FROM ternaryItem c",
                        select("id", "x ? y : z", "[1, name]")),
                () -> assertEquals("SELECT VALUE { \"flag ? value : order\": c.flag ? c[\"value\"] : c[\"order\"] } FROM ternaryItem c",
                        select("flag ? value : order")),
                () -> assertEquals("SELECT VALUE { \"flag ? name IS NULL : false\": c.flag ? IS_NULL(c.name) : false } FROM ternaryItem c",
                        select("flag ? name IS NULL : false")),
                () -> assertEquals("SELECT VALUE { \"ARRAY_LENGTH(tags)\": ARRAY_LENGTH(c.tags) } FROM ternaryItem c", select("ARRAY_LENGTH(tags)")),
                // the SQL builder leaves names that are not properties, and a name glued to ':', bare inside an aliased expression
                () -> assertEquals("SELECT VALUE { \"name + other\": c.name + c.other } FROM ternaryItem c", select("name + other")),
                () -> assertEquals("SELECT VALUE { \"name?id:score\": c.name?c.id:c.score } FROM ternaryItem c", select("name?id:score")),
                () -> assertEquals("SELECT VALUE { \"flag?a:b\": c.flag?c.a:c.b } FROM ternaryItem c", select("flag?a:b")),
                // the key is the selected text as a JSON string
                () -> assertEquals("SELECT VALUE { \"[name, 'a\\\"b']\": [c.name, 'a\"b'] } FROM ternaryItem c", select("[name, 'a\"b']")));
    }

    /** A ternary in the projection is not a placeholder either, so a parameterized condition still lines up. */
    @Test
    public void testProjectionTernaryWithParameterizedCondition() {
        executor.streamItems(List.of("flag ? a : b"), Filters.eq("id", "x"), TernaryItem.class).toList();

        assertEquals("SELECT VALUE { \"flag ? a : b\": c.flag ? c.a : c.b } FROM ternaryItem c WHERE c.id = @p0", query.getValue().getQueryText());
        assertEquals(List.of("x"), query.getValue().getParameters().stream().map(p -> p.getValue(Object.class)).toList());
    }

    /**
     * A name inside an array literal is converted by the naming policy like the same name outside the brackets (here a name that is
     * no property of the entity), in a selected expression and in a condition alike; the selection is keyed by its text as selected.
     */
    @Test
    public void testProjectionBracketExpressionUnderSnakeCase() {
        final CosmosContainerExecutor snake = new CosmosContainerExecutor(container, NamingPolicy.SNAKE_CASE);

        snake.streamItems(List.of("[firstName IS NULL]"), Filters.expr("[firstName IS NULL] = [true]"), TernaryItem.class).toList();

        assertEquals("SELECT VALUE { \"[firstName IS NULL]\": [IS_NULL(c.first_name)] } FROM ternary_item c WHERE [IS_NULL(c.first_name)] = [true]",
                query.getValue().getQueryText());

        // the same name outside the brackets
        snake.streamItems(List.of("firstName IS NULL"), Filters.expr("firstName IS NULL"), TernaryItem.class).toList();

        assertEquals("SELECT VALUE { \"firstName IS NULL\": IS_NULL(c.first_name) } FROM ternary_item c WHERE IS_NULL(c.first_name)",
                query.getValue().getQueryText());
    }

    /**
     * A wildcard next to other selections and an inline alias still cannot be VALUE members, and neither can the unaliased part of one
     * selected text holding a top-level comma ({@code "id, name"} renders {@code c.id, c.name AS "id, name"}), which would otherwise
     * be keyed by its rendered text {@code c.id}.
     */
    @Test
    public void testProjectionStillRejectsWildcardAndInlineAlias() {
        assertAll(() -> assertEquals("Unexpected generated projection: *", assertThrows(IllegalStateException.class, () -> select("id", "*")).getMessage()),
                () -> assertEquals("Unexpected generated projection: c.id", assertThrows(IllegalStateException.class, () -> select("id, name")).getMessage()),
                () -> assertEquals("Unexpected generated projection: c.*", assertThrows(IllegalStateException.class, () -> select("id", "c.*")).getMessage()),
                () -> assertEquals("Unexpected generated projection: c.id AS label",
                        assertThrows(IllegalStateException.class, () -> select("id AS label")).getMessage()));
    }

    /**
     * Selecting a bean-typed (sub-entity) property, or a path through one, is rejected with a pointer to the {@code @Column} and
     * bracket-accessor workarounds. Before the projection was qualified, its table-named path ({@code address.city}) reached Cosmos DB
     * unqualified and failed there; qualified, it silently yielded no value. A {@code @Column}-annotated bean property and the bracket
     * accessor still work, and the WHERE side addresses the document path ({@code c.home.city}; it was the table-named
     * {@code c.homeAddress.city} before 2026-11-21).
     */
    @Test
    public void testProjectionRejectsSubEntityPath() {
        assertAll(() -> assertSubEntityRejected("home.city", "id", "home.city"), () -> assertSubEntityRejected("home", "home"),
                () -> assertSubEntityRejected(" home.zip ", "id", " home.zip "),
                () -> assertEquals("SELECT VALUE { \"id\": c.id, \"home\": c.home } FROM columnHomeItem c", selectFrom(ColumnHomeItem.class, "id", "home")),
                () -> assertEquals("SELECT VALUE { \"home.city\": c.home.city } FROM columnHomeItem c", selectFrom(ColumnHomeItem.class, "home.city")),
                () -> assertEquals("SELECT VALUE { \"id\": c.id, \"c[\\\"home\\\"][\\\"city\\\"]\": c[\"home\"][\"city\"] } FROM subEntityHomeItem c",
                        selectFrom(SubEntityHomeItem.class, "id", "c[\"home\"][\"city\"]")),
                () -> assertEquals("SELECT * FROM subEntityHomeItem c WHERE c.home.city = @p0", whereOf(Filters.eq("home.city", "x"))));
    }

    private void assertSubEntityRejected(final String selected, final String... selectPropNames) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> executor.streamItems(Arrays.asList(selectPropNames), null, SubEntityHomeItem.class));

        assertEquals(
                "Cannot select '" + selected + "': property 'home' of SubEntityHomeItem is a bean-typed (sub-entity) property, which the SQL builder"
                        + " renders through the sub-entity class's table name, so the projection would silently yield no value. Annotate 'home' with @Column"
                        + " (without a name) to map it as an ordinary property, or select the path with the bracket accessor, for example c[\"home\"]",
                e.getMessage());
    }

    private String selectFrom(final Class<?> type, final String... selectPropNames) {
        executor.streamItems(Arrays.asList(selectPropNames), null, type).toList();
        return query.getValue().getQueryText();
    }

    private String whereOf(final Condition condition) {
        executor.streamItems(condition, SubEntityHomeItem.class).toList();
        return query.getValue().getQueryText();
    }

    private String select(final String... selectPropNames) {
        executor.streamItems(Arrays.asList(selectPropNames), null, TernaryItem.class).toList();
        return query.getValue().getQueryText();
    }

    private void assertQuery(final String expectedQuery, final List<?> expectedParameters, final Condition condition) {
        executor.streamItems(condition, TernaryItem.class).toList();

        final SqlQuerySpec spec = query.getValue();
        assertEquals(expectedQuery, spec.getQueryText());
        assertEquals(expectedParameters, spec.getParameters().stream().map(p -> p.getValue(Object.class)).toList());
    }

    public static class TernaryItem {
        public String id;
        public String name;
        public int score;
    }

    public static class HomeAddress {
        public String city;
        public String zip;
    }

    public static class SubEntityHomeItem {
        public String id;
        public HomeAddress home;
    }

    public static class ColumnHomeItem {
        public String id;
        @Column
        public HomeAddress home;
    }
}
