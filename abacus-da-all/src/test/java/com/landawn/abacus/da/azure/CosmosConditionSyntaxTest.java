package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;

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

    @SuppressWarnings("unchecked")
    private static SqlQuerySpec capture(final Condition condition) {
        final CosmosContainer container = mock(CosmosContainer.class);
        final CosmosPagedIterable<Item> rows = mock(CosmosPagedIterable.class);
        when(rows.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        final ArgumentCaptor<SqlQuerySpec> query = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(container.queryItems(query.capture(), any(), eq(Item.class))).thenReturn(rows);
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container);
        try (var stream = executor.streamItems(condition, Item.class)) {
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
                Arguments.of("'literal' IS NULL", "IS_NULL('literal')"),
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
