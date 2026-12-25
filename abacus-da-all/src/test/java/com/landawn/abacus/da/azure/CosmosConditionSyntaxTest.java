package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.NamingPolicy;

class CosmosConditionSyntaxTest {

    @ParameterizedTest(name = "{0}")
    @MethodSource("predicates")
    void nullPredicatesPreserveQuotedPropertiesAndNestedExpressions(final String input, final String expected) {
        final String actual = capture(Filters.expr(input)).getQueryText();
        assertTrue(actual.endsWith(" WHERE " + expected), actual);
    }

    @Test
    void compactBoundPredicatesKeepTheirParameterNamesSeparateFromKeywords() {
        final var spec = capture(Filters.exists(Filters
                .subQuery("SELECT VALUE? FROM t IN c.tags WHERE t.score IS NOT?AND (t.active)IS? OR t.id=?OR t.other = ?", List.of("label", 2, true, 7, 9))));
        assertTrue(spec.getQueryText()
                .endsWith(" WHERE EXISTS (SELECT VALUE @p0 FROM t IN c.tags WHERE t.score != @p1 AND (t.active) = @p2" + " OR t.id=@p3 OR t.other = @p4)"),
                spec.getQueryText());
        assertEquals(List.of("@p0", "@p1", "@p2", "@p3", "@p4"), spec.getParameters().stream().map(parameter -> parameter.getName()).toList());
    }

    @Test
    void compactBoundTestsRespectUnaryNotAndSkipQuotedTextAndConditionalOperators() {
        final var spec = capture(Filters
                .exists(Filters.subQuery("SELECT VALUE [t.flag? 'IS?' : 'IS NOT?', t.cost ?? 0] FROM t IN c.tags WHERE NOT(t.active)IS NOT?", List.of(true))));
        assertTrue(
                spec.getQueryText()
                        .endsWith(" WHERE EXISTS (SELECT VALUE [t.flag? 'IS?' : 'IS NOT?', t.cost ?? 0]" + " FROM t IN c.tags WHERE NOT((t.active) != @p0))"),
                spec.getQueryText());
        assertEquals(List.of("@p0"), spec.getParameters().stream().map(parameter -> parameter.getName()).toList());
    }

    @Test
    void compactConditionalAfterAnAliasNamedIsDoesNotConsumeAnOuterParameter() {
        final var conditional = Filters.expr("EXISTS (SELECT VALUE is?1:0 FROM is IN c.flags)");
        final var standalone = capture(conditional);
        assertTrue(standalone.getQueryText().contains(" is?1:0 FROM is IN c.flags"), standalone.getQueryText());
        final var combined = capture(Filters.and(conditional, Filters.eq("id", "root")));
        assertTrue(combined.getQueryText().contains(" is?1:0 FROM is IN c.flags"), combined.getQueryText());
        assertTrue(combined.getQueryText().contains("c.id = @p0"), combined.getQueryText());
        assertEquals(1, combined.getParameters().size());
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "CAMEL_CASE", "SNAKE_CASE", "SCREAMING_SNAKE_CASE" })
    void objectLiteralMembersKeepTheSpellingOfTheirKeysUnderEveryNamingPolicy(final NamingPolicy policy) {
        final String id = policy.convert("id");
        final String name = policy.convert("firstName");
        final Map<String, String> expected = new LinkedHashMap<>();
        for (final String dot : List.of(".", " .", ". ", " . ")) {
            expected.put("{\"order\": id}" + dot + "order = 1", "{\"order\": c." + id + "}[\"order\"] = 1");
            expected.put("{\"firstName\": id}" + dot + "firstName = 1", "{\"firstName\": c." + id + "}" + dot + "firstName = 1");
            // a path of members, and the same expression inside an array literal
            expected.put("{\"a\": {\"firstName\": id}}" + dot + "a" + dot + "firstName = 1",
                    "{\"a\": {\"firstName\": c." + id + "}}" + dot + "a" + dot + "firstName = 1");
            expected.put("[{\"firstName\": id}" + dot + "firstName] = [firstName]", "[{\"firstName\": c." + id + "}" + dot + "firstName] = [c." + name + "]");
        }
        // The builder writes a line break as a space.
        expected.put("{\"firstName\": id}\n.\nfirstName = 1", "{\"firstName\": c." + id + "} . firstName = 1");
        // A subscript ends the path, as it does without spaces.
        expected.put("{\"a\": [id]} . a[0] . firstName = 1", "{\"a\": [c." + id + "]} . a[0] . " + name + " = 1");
        // A name after the literal's members, a member of a property, and a '}' in quotes follow the policy.
        expected.put("{\"firstName\": id} . firstName = firstName", "{\"firstName\": c." + id + "} . firstName = c." + name);
        expected.put("id = 1 ? {\"firstName\": 1} . firstName : firstName", "c." + id + " = 1 ? {\"firstName\": 1} . firstName : c." + name);
        expected.put("firstName . firstName = 1", "c." + name + " . " + name + " = 1");
        expected.put("id = '}' AND firstName . firstName = 1", "c." + id + " = '}' AND c." + name + " . " + name + " = 1");
        expected.forEach((input, output) -> {
            final String actual = capture(Filters.expr(input), policy).getQueryText();
            assertTrue(actual.endsWith(" WHERE " + output), () -> input + " => " + actual);
        });
    }

    @Test
    void consecutiveReservedMembersAreEscapedInConditionsAndSelections() {
        final String literal = "{\"order\": {\"order\": id}}";
        final String expected = "{\"order\": {\"order\": c.id}}[\"order\"][\"order\"]";
        for (final String dot : List.of(".", " .", ". ", " . ")) {
            final String path = literal + dot + "order . order";
            final String actual = capture(Filters.expr(path + " = 1")).getQueryText();
            assertTrue(actual.endsWith(" WHERE " + expected + " = 1"), actual);
            final String array = capture(Filters.expr("[" + path + "] = [1]")).getQueryText();
            assertTrue(array.endsWith(" WHERE [" + expected + "] = [1]"), array);
            final String selection = capture(List.of(path), null, NamingPolicy.CAMEL_CASE).getQueryText();
            assertTrue(selection.contains(expected), selection);
        }
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "CAMEL_CASE", "SNAKE_CASE", "SCREAMING_SNAKE_CASE" })
    void membersOfAPropertySelectedFromAnObjectLiteralFollowTheNamingPolicy(final NamingPolicy policy) {
        final String profile = "c." + policy.convert("profile");
        final String name = policy.convert("firstName");
        for (final String dot : List.of(".", " .", ". ", " . ")) {
            final String input = "{\"p\": profile}" + dot + "p" + dot + "firstName";
            final String expected = "{\"p\": " + profile + "}" + dot + "p" + dot + name;
            final String actual = capture(Filters.expr(input + " = profile . firstName"), policy).getQueryText();
            assertTrue(actual.endsWith(" WHERE " + expected + " = " + profile + " . " + name), actual);
            final String selection = capture(List.of(input), null, policy).getQueryText();
            assertTrue(selection.contains(expected), selection);
        }

        final String nested = "{other: ['}', {p: {firstName: id}}], a: {'p': profile}}.a.p . firstName";
        final String result = capture(Filters.expr(nested + " = 1"), policy).getQueryText();
        assertTrue(result.endsWith("'p': " + profile + "}}.a.p . " + name + " = 1"), result);
    }

    private static SqlQuerySpec capture(final Condition condition) {
        return capture(condition, NamingPolicy.CAMEL_CASE);
    }

    private static SqlQuerySpec capture(final Condition condition, final NamingPolicy namingPolicy) {
        return capture(null, condition, namingPolicy);
    }

    @SuppressWarnings("unchecked")
    private static SqlQuerySpec capture(final List<String> selections, final Condition condition, final NamingPolicy namingPolicy) {
        final CosmosContainer container = mock(CosmosContainer.class);
        final CosmosPagedIterable<Item> rows = mock(CosmosPagedIterable.class);
        when(rows.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final ArgumentCaptor<SqlQuerySpec> query = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(container.queryItems(query.capture(), any(), eq(Item.class))).thenReturn(rows);
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, namingPolicy);
        try (var stream = executor.streamItems(selections, condition, Item.class)) {
            assertTrue(stream.toList().isEmpty());
        }
        return query.getValue();
    }

    static Stream<Arguments> predicates() {
        return Stream.of(Arguments.of("c['a b'] IS NULL", "IS_NULL(c['a b'])"),
                Arguments.of("c[\"parent\"][\"child\"] IS NOT NULL", "NOT IS_NULL(c[\"parent\"][\"child\"])"),
                Arguments.of("c[\"a\\\"b\"] IS NULL", "IS_NULL(c[\"a\\\"b\"])"),
                Arguments.of("COALESCE(c['x'], c['y']) IS NULL", "IS_NULL(COALESCE(c['x'], c['y']))"),
                Arguments.of("name = 'O''Brien' AND c['a b'] IS NULL", "c.name = 'O''Brien' AND IS_NULL(c['a b'])"),
                Arguments.of("name = \"a\\\"b\" AND value IS NULL", "c.name = \"a\\\"b\" AND IS_NULL(c[\"value\"])"),
                Arguments.of("'literal' IS NULL", "IS_NULL('literal')"), Arguments.of("{\"order\": id}.order IS NULL", "IS_NULL({\"order\": c.id}[\"order\"])"),
                Arguments.of("{\"order\": id} . order IS NULL", "IS_NULL({\"order\": c.id}[\"order\"])"),
                Arguments.of("c[0] IS NULL OR c[1] IS NOT NULL", "IS_NULL(c[0]) OR NOT IS_NULL(c[1])"));
    }

    public static class Item {
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }
}
