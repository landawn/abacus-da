/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.AbstractSet;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.EnumSource.Mode;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.ReadOnly;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Cosmos DB SQL generation tests for {@code FROM} source validation, {@code SELECT VALUE} projections,
 * {@code IS NULL}/{@code IS TRUE}/{@code IS NAN} rewriting, keyword qualification, unary {@code NOT},
 * {@code LIKE ... ESCAPE}, literals, {@code udf.} calls, and identifier/JSON escaping.
 */
public class CosmosQuerySqlTest extends MockitoTestBase {

    private static final NamingPolicy CAMEL = NamingPolicy.CAMEL_CASE;
    private static final NamingPolicy SNAKE = NamingPolicy.SNAKE_CASE;
    private static final NamingPolicy SCREAMING = NamingPolicy.SCREAMING_SNAKE_CASE;
    private static final String SUB_QUERY = "SELECT VALUE 1 FROM t IN c.tags WHERE ";
    private static final String SUPPLEMENTARY_LETTER = "𠀀";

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
        snakeExecutor = new CosmosContainerExecutor(container, SNAKE);
        camelExecutor = new CosmosContainerExecutor(container, CAMEL);
    }

    // ---- 1. FROM clause and @Table source validation ----

    @Test
    void reservedOrNonIdentifierTableNamesAreDroppedFromFromClause() {
        assertAll(() -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(SNAKE, Order.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM c", where(SNAKE, Order.class, null)),
                () -> assertEquals("SELECT * FROM c WHERE c.ID = @p0", where(SCREAMING, Order.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT VALUE { \"id\": c.id } FROM c WHERE c.id = @p0",
                        queryText(SNAKE, Value.class, List.of("id"), Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(SNAKE, DottedTableItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(SNAKE, DashedTableItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.id = @p0", where(SNAKE, TestItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM TEST_ITEM c", where(SCREAMING, TestItem.class, null)));
    }

    @Test
    void spacedCallParenAndInvalidTableNamesAreDropped() {
        assertAll(() -> assertQuery(SNAKE, SpacedTableItem.class, null, Filters.eq("id", "1"), "SELECT * FROM c WHERE c.id = @p0", List.of("1")),
                () -> assertQuery(CAMEL, SpacedTableItem.class, null, Filters.eq("id", "1"), "SELECT * FROM c WHERE c.id = @p0", List.of("1")),
                () -> assertQuery(CAMEL, SpacedTableItem.class, List.of("id"), null, "SELECT VALUE { \"id\": c.id } FROM c", List.of()),
                () -> assertQuery(SNAKE, SpacedTableItem.class, null, null, "SELECT * FROM c", List.of()),
                () -> assertQuery(CAMEL, CallTableItem.class, null, Filters.eq("id", "1"), "SELECT * FROM c WHERE c.id = @p0", List.of("1")),
                () -> assertQuery(CAMEL, ParenTableItem.class, null, Filters.eq("id", "1"), "SELECT * FROM c WHERE c.id = @p0", List.of("1")),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(CAMEL, WhereTableItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM c WHERE c.active = true", where(CAMEL, WhereTableItem.class, Filters.expr("active = true"))),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(CAMEL, UnbalancedParenTableItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM c WHERE c.active", where(CAMEL, UnbalancedParenTableItem.class, Filters.expr("active"))),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(CAMEL, IsNanTableItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(CAMEL, ReservedTableItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM valid_items c WHERE c.id = @p0", where(CAMEL, ValidTableItem.class, Filters.eq("id", "1"))));
    }

    @Test
    void parenthesizedSubqueryTableSourceIsKeptIncludingStringLiterals() {
        assertAll(
                () -> assertQuery(CAMEL, SubqueryTableItem.class, null, Filters.eq("id", "1"),
                        "SELECT * FROM (SELECT VALUE t FROM t IN c.tags) c WHERE c.id = @p0", List.of("1")),
                () -> assertQuery(SNAKE, SpacedSubqueryTableItem.class, null, null, "SELECT * FROM ( select VALUE t FROM t IN c.tags) c", List.of()),
                () -> assertEquals("SELECT * FROM (SELECT VALUE t FROM t IN c.items WHERE t.kind = 'x') c WHERE c.id = @p0",
                        where(CAMEL, QuotedSubqueryItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM (SELECT VALUE t FROM t IN c.items WHERE t.kind = ')' OR t.kind = \"a'b\") c WHERE c.id = @p0",
                        where(CAMEL, ParenInLiteralSubqueryItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT VALUE { \"id\": c.id } FROM (SELECT VALUE t FROM t IN c.items WHERE t.kind = 'x') c",
                        select(CAMEL, QuotedSubqueryItem.class, "id")),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(CAMEL, QuoteTableItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(CAMEL, UnclosedLiteralSubqueryItem.class, Filters.eq("id", "1"))));
    }

    @Test
    void isParenthesizedCosmosSourceAndEscapedQuotes() throws Exception {
        final Method source = CosmosContainerExecutor.class.getDeclaredMethod("isParenthesizedCosmosSource", String.class);
        final Method balanced = CosmosContainerExecutor.class.getDeclaredMethod("closesCosmosQuotes", String.class);
        source.setAccessible(true);
        balanced.setAccessible(true);

        for (final String valid : List.of("(SELECT VALUE t FROM t IN c.tags)", "(select 1)", "(\n\tSelect (a) (b))")) {
            assertEquals(Boolean.TRUE, source.invoke(null, valid), valid);
        }

        for (final String invalid : List.of("", "(", "()", "()x", "(a)", "( orders )", "((a))", "((SELECT 1))", "(a FROM b)", "(SELECTx)", "a(1)",
                "(SELECT 1) (SELECT 2)", "(SELECT 1))", "((SELECT 1)", "sales orders")) {
            assertEquals(Boolean.FALSE, source.invoke(null, invalid), invalid);
        }

        final String escapedQuoteSource = "(SELECT * FROM t WHERE t.name = 'a\\')b')";
        assertEquals(Boolean.TRUE, balanced.invoke(null, escapedQuoteSource));
        assertEquals(Boolean.TRUE, source.invoke(null, escapedQuoteSource));
        assertEquals(Boolean.FALSE, balanced.invoke(null, "'a\\'"));
        assertEquals(Boolean.FALSE, source.invoke(null, "(SELECT 'a\\')"));
        assertEquals(Boolean.FALSE, source.invoke(null, escapedQuoteSource + " (SELECT 1)"));
    }

    @Test
    void toCosmosFromSourceLeavesQueryUnchangedWhenAliasIsNotAtEndOrNoFromClause() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("toCosmosFromSource", SP.class);
        method.setAccessible(true);
        final SP withLimit = new SP("SELECT * FROM item c LIMIT 1", ImmutableList.empty());
        final SP aliasOnly = new SP("SELECT * FROM c", ImmutableList.empty());
        final SP noFrom = new SP("SELECT 1", ImmutableList.empty());

        assertSame(withLimit, method.invoke(null, withLimit));
        assertSame(aliasOnly, method.invoke(null, aliasOnly));
        assertSame(noFrom, method.invoke(null, noFrom));
    }

    // ---- 2. VALUE-object projections ----

    @Test
    void projectionAcceptsTernaryBracketAndIsNull() {
        assertAll(
                () -> assertEquals("SELECT VALUE { \"flag ? a : b\": c.flag ? c.a : c.b } FROM ternaryItem c",
                        select(CAMEL, TernaryItem.class, "flag ? a : b")),
                () -> assertEquals("SELECT VALUE { \"[name IS NULL]\": [IS_NULL(c.name)] } FROM ternaryItem c",
                        select(CAMEL, TernaryItem.class, "[name IS NULL]")),
                () -> assertEquals("SELECT VALUE { \"[name IS NOT NULL]\": [NOT IS_NULL(c.name)] } FROM ternaryItem c",
                        select(CAMEL, TernaryItem.class, "[name IS NOT NULL]")),
                () -> assertEquals("SELECT VALUE { \"name IS NULL\": IS_NULL(c.name) } FROM ternaryItem c", select(CAMEL, TernaryItem.class, "name IS NULL")),
                () -> assertEquals("SELECT VALUE { \"a IS NULL\": IS_NULL(c.a) } FROM item c", select(SNAKE, Item.class, "a IS NULL")),
                () -> assertEquals("SELECT VALUE { \"id\": c.id, \"x ? y : z\": c.x ? c.y : c.z, \"[1, name]\": [1, c.name] } FROM ternaryItem c",
                        select(CAMEL, TernaryItem.class, "id", "x ? y : z", "[1, name]")),
                () -> assertEquals("SELECT VALUE { \"flag ? value : order\": c.flag ? c[\"value\"] : c[\"order\"] } FROM ternaryItem c",
                        select(CAMEL, TernaryItem.class, "flag ? value : order")),
                () -> assertEquals("SELECT VALUE { \"flag ? name IS NULL : false\": c.flag ? IS_NULL(c.name) : false } FROM ternaryItem c",
                        select(CAMEL, TernaryItem.class, "flag ? name IS NULL : false")),
                () -> assertEquals("SELECT VALUE { \"ARRAY_LENGTH(tags)\": ARRAY_LENGTH(c.tags) } FROM ternaryItem c",
                        select(CAMEL, TernaryItem.class, "ARRAY_LENGTH(tags)")),
                () -> assertEquals("SELECT VALUE { \"name + other\": c.name + c.other } FROM ternaryItem c", select(CAMEL, TernaryItem.class, "name + other")),
                () -> assertEquals("SELECT VALUE { \"name?id:score\": c.name?c.id:c.score } FROM ternaryItem c",
                        select(CAMEL, TernaryItem.class, "name?id:score")),
                () -> assertEquals("SELECT VALUE { \"flag?a:b\": c.flag?c.a:c.b } FROM ternaryItem c", select(CAMEL, TernaryItem.class, "flag?a:b")),
                () -> assertEquals("SELECT VALUE { \"[name, 'a\\\"b']\": [c.name, 'a\"b'] } FROM ternaryItem c",
                        select(CAMEL, TernaryItem.class, "[name, 'a\"b']")));
    }

    @Test
    void projectionTernaryWithParameterizedCondition() {
        camelExecutor.streamItems(List.of("flag ? a : b"), Filters.eq("id", "x"), TernaryItem.class).toList();

        assertEquals("SELECT VALUE { \"flag ? a : b\": c.flag ? c.a : c.b } FROM ternaryItem c WHERE c.id = @p0", query.getValue().getQueryText());
        assertEquals(List.of("x"), parameterValues());
    }

    @Test
    void projectionBracketExpressionUnderSnakeCase() {
        snakeExecutor.streamItems(List.of("[firstName IS NULL]"), Filters.expr("[firstName IS NULL] = [true]"), TernaryItem.class).toList();
        assertEquals("SELECT VALUE { \"[firstName IS NULL]\": [IS_NULL(c.first_name)] } FROM ternary_item c WHERE [IS_NULL(c.first_name)] = [true]",
                query.getValue().getQueryText());

        snakeExecutor.streamItems(List.of("firstName IS NULL"), Filters.expr("firstName IS NULL"), TernaryItem.class).toList();
        assertEquals("SELECT VALUE { \"firstName IS NULL\": IS_NULL(c.first_name) } FROM ternary_item c WHERE IS_NULL(c.first_name)",
                query.getValue().getQueryText());
    }

    @Test
    void projectionSplitsOnlyAtTopLevelCommas() {
        assertEquals("SELECT VALUE { \"concat(name, id)\": concat(c.name, c.id), \"id\": c.id } FROM test_item c",
                select(SNAKE, TestItem.class, "concat(name, id)", "id"));
        assertEquals(
                "SELECT VALUE { \"name\": c.name, \"(SELECT VALUE COUNT(1) FROM t IN c.tags WHERE t > 1)\": "
                        + "(SELECT value COUNT(1) FROM t IN c.tags WHERE t > 1) } FROM test_item c",
                select(SNAKE, TestItem.class, "name", "(SELECT VALUE COUNT(1) FROM t IN c.tags WHERE t > 1)"));
    }

    @Test
    void projectionAndClauseBoundariesIgnoreQuotedKeywordsCommasAndQuotes() {
        assertAll(() -> assertEquals(
                "SELECT VALUE { \"whereNote\": c[\"ship WHERE available\"], \"fromStore\": c[\"ship FROM store\"], \"fullName\": c[\"last, first\"], \"asProp\": c[\"a AS b\"] } FROM quoted_column_item c WHERE c.score > 1",
                queryText(SNAKE, QuotedColumnItem.class, List.of("whereNote", "fromStore", "fullName", "asProp"), Filters.expr("score > 1"))),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.id = @p0", queryText(SNAKE, TestItem.class, List.of("*"), Filters.eq("id", "1"))));
    }

    @Test
    void selectionWithSeveralSpacesOrLineBreaksIsKeyedByItsText() {
        for (final NamingPolicy policy : List.of(CAMEL, SNAKE)) {
            final String from = " } FROM " + policy.convert("plainItem") + " c";

            assertAll(policy.name(),
                    () -> assertEquals("SELECT VALUE { \"c.score\\u000a  * 2\": c.score * 2" + from, select(policy, PlainItem.class, "c.score\n  * 2")),
                    () -> assertEquals("SELECT VALUE { \"c.flag ?  'a  b'\\u0009: 'c'\": c.flag ? 'a  b' : 'c'" + from,
                            select(policy, PlainItem.class, " c.flag ?  'a  b'\t: 'c' ")),
                    () -> assertEquals("SELECT VALUE { \"c.score  > 1\": c.score > 1, \"c.score > 1\": c.score > 1, \"1  + 2\": 1 + 2" + from,
                            select(policy, PlainItem.class, "c.score  > 1", "c.score > 1", "1  + 2")),
                    // a name inside an array literal is mapped, and the selection still keyed by its own text
                    () -> assertEquals("SELECT VALUE { \"[score]  = [1]\": [c.score] = [1]" + from, select(policy, PlainItem.class, "[score]  = [1]")),
                    // the column-name pass writes c.unit-price with the bracket accessor
                    () -> assertEquals("SELECT VALUE { \"c.unit-price  * 2\": c[\"unit-price\"] * 2 } FROM " + policy.convert("hyphenItem") + " c",
                            select(policy, HyphenItem.class, "c.unit-price  * 2")));
        }

        assertEquals("SELECT VALUE { \"{a:  1}\": {a: 1} } FROM PLAIN_ITEM c", select(SCREAMING, PlainItem.class, "{a:  1}"));

        // a no-break space at the ends is dropped by the SQL builder and is not part of the key
        assertEquals("SELECT VALUE { \"c.score * 2\": c.score * 2, \"score\": c.score, \"[score]  = [1]\": [c.score] = [1] } FROM plainItem c",
                select(CAMEL, PlainItem.class, "\u00a0c.score * 2 \u00a0", "\u00a0score", "\u00a0[score]  = [1]\u00a0"));

        for (final String rejected : List.of("id,  name", "c.  *", "c.id  AS  label", "xx,\nyy")) {
            assertAll(List.of(CAMEL, SNAKE, SCREAMING)
                    .stream()
                    .map(policy -> () -> assertThrows(IllegalStateException.class, () -> select(policy, PlainItem.class, rejected), rejected)));
        }
    }

    @Test
    void projectionAliasIsJsonEscaped() {
        assertEquals("SELECT VALUE { \"{\\\"a\\\": name}\": {\"a\": c.name} } FROM test_item c", select(SNAKE, TestItem.class, "{\"a\": name}"));
        assertEquals("SELECT VALUE { \"{\\\"a\\\\b\\\": name}\": {\"a\\b\": c.name} } FROM test_item c", select(SNAKE, TestItem.class, "{\"a\\b\": name}"));
    }

    @Test
    void backslashInsideQuotedAliasKeepsScannersInSync() throws Exception {
        assertAll(
                () -> assertQuery(CAMEL, PlainItem.class, List.of("CONCAT(name,\"\\\"\")"), null,
                        "SELECT VALUE { \"CONCAT(name,\\\"\\\\\\\"\\\")\": CONCAT(c.name,\"\\\"\") } FROM plainItem c", List.of()),
                () -> assertQuery(CAMEL, PlainItem.class, List.of("CONCAT(name,\"\\\"\")", "x"), Filters.eq("x", "1"),
                        "SELECT VALUE { \"CONCAT(name,\\\"\\\\\\\"\\\")\": CONCAT(c.name,\"\\\"\"), \"x\": c.x } FROM plainItem c WHERE c.x = @p0",
                        List.of("1")),
                () -> assertQuery(CAMEL, PlainItem.class, List.of("REPLACE(name, \"\\\"\", \"\")", "x"), null,
                        "SELECT VALUE { \"REPLACE(name, \\\"\\\\\\\"\\\", \\\"\\\")\": REPLACE(c.name, \"\\\"\", \"\"), \"x\": c.x } FROM plainItem c",
                        List.of()),
                () -> assertQuery(CAMEL, PlainItem.class, List.of("CONCAT(name,\"\\\\\")"), null,
                        "SELECT VALUE { \"CONCAT(name,\\\"\\\\\\\\\\\")\": CONCAT(c.name,\"\\\\\") } FROM plainItem c", List.of()),
                () -> assertQuery(CAMEL, PlainItem.class, List.of("CONCAT(name,\"a\\b\")"), null,
                        "SELECT VALUE { \"CONCAT(name,\\\"a\\\\b\\\")\": CONCAT(c.name,\"a\\b\") } FROM plainItem c", List.of()),
                () -> assertQuery(CAMEL, DashItem.class, List.of("CONCAT(name,\"\\\"\")", "fn"), Filters.eq("fn", "q"),
                        "SELECT VALUE { \"CONCAT(name,\\\"\\\\\\\"\\\")\": CONCAT(c.name,\"\\\"\"), \"fn\": c[\"first-name\"] } FROM dashItem c"
                                + " WHERE c[\"first-name\"] = @p0",
                        List.of("q")));

        final IllegalArgumentException isNanError = assertThrows(IllegalArgumentException.class,
                () -> camelExecutor.streamItems(List.of("CONCAT(name,\"\\\"\")"), Filters.isNaN("bits"), PlainItem.class));
        assertTrue(isNanError.getMessage().startsWith("Cosmos DB for NoSQL has no 'IS NAN' test"), isNanError.getMessage());

        final Method rewrite = CosmosContainerExecutor.class.getDeclaredMethod("rewriteCosmosColumnNames", String.class, List.class, String.class,
                boolean.class, boolean.class);
        rewrite.setAccessible(true);
        final String sql = "SELECT CONCAT(c.name,\"\\\"\") AS \"CONCAT(name,\"\"\\\"\"\"\")\", c.first-name AS \"fn\" FROM dashItem c";
        assertEquals("SELECT CONCAT(c.name,\"\\\"\") AS \"CONCAT(name,\"\"\\\"\"\"\")\", c[\"first-name\"] AS \"fn\" FROM dashItem c",
                rewrite.invoke(null, sql, List.of("first-name"), " FROM dashItem c", false, true));
        assertEquals("SELECT c.x AS \"x\\\"\"--\" FROM dashItem c",
                rewrite.invoke(null, "SELECT c.x AS \"x\\\"\"--\" FROM dashItem c", null, null, false, true));
    }

    @Test
    void controlCharactersAreEscapedInKeysColumnNamesAndBracketAccessors() throws Exception {
        assertAll(
                () -> assertQuery(CAMEL, PlainItem.class, List.of("CONCAT(name, \"\\t\")"), null,
                        "SELECT VALUE { \"CONCAT(name, \\\"\\\\t\\\")\": CONCAT(c.name, \"\\t\") } FROM plainItem c", List.of()),
                () -> assertQuery(CAMEL, ControlColumnItem.class, List.of("tabbed", "lined"), Filters.eq("tabbed", "q"),
                        "SELECT VALUE { \"tabbed\": c[\"a\\u0009b\"], \"lined\": c[\"x\\u000ay\\u0001z\"] } FROM controlColumnItem c WHERE c[\"a\\u0009b\"] = @p0",
                        List.of("q")),
                () -> assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE t[\"a\\u0001b\"] = 1)",
                        where(SNAKE, Item.class, Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE t.a\001b = 1")))));

        final Method appendJson = CosmosContainerExecutor.class.getDeclaredMethod("appendCosmosJsonStringContent", StringBuilder.class, String.class, int.class,
                int.class, boolean.class);
        appendJson.setAccessible(true);

        final StringBuilder sb = new StringBuilder();
        appendJson.invoke(null, sb, "a\tb\n\u0000\u001f \u007f\"\\", 0, 10, false);
        assertEquals("a\\u0009b\\u000a\\u0000\\u001f \u007f\\\"\\\\", sb.toString());

        final StringBuilder unescaped = new StringBuilder();
        appendJson.invoke(null, unescaped, "\"a\"\"\tb\"", 1, 6, true);
        assertEquals("a\\\"\\u0009b", unescaped.toString());
    }

    @Test
    void projectionUsesOneEncounterOrderEvenForUnorderedSet() {
        final Collection<String> selections = new AbstractSet<>() {
            private boolean reversed;

            @Override
            public Iterator<String> iterator() {
                final List<String> values = List.of("ABS(1)", "ABS(2)");
                reversed = !reversed;
                return (reversed ? values : values.reversed()).iterator();
            }

            @Override
            public int size() {
                return 2;
            }
        };

        assertEquals("SELECT VALUE { \"ABS(1)\": ABS(1), \"ABS(2)\": ABS(2) } FROM item c", queryText(SNAKE, Item.class, selections, null));
    }

    @Test
    void projectionsKeepRequestedOrderAndCasingOfSwappedAndCaseDistinctAliases() {
        assertEquals("SELECT VALUE { \"label\": c.id, \"id\": c.label, \"legacy\": c.UPC, \"code\": c.upc } FROM aliases c WHERE c.upc = @p0",
                queryText(SNAKE, Aliases.class, List.of("label", "id", "legacy", "code"), Filters.eq("code", "sku")));
    }

    @Test
    void wildcardAndInlineAliasProjectionsAreRejectedAcrossPoliciesAndSpacing() {
        assertAll(() -> assertQuery(CAMEL, PlainItem.class, List.of("*"), null, "SELECT * FROM plainItem c", List.of()),
                () -> assertEquals("Unexpected generated projection: *",
                        assertThrows(IllegalStateException.class, () -> select(CAMEL, TernaryItem.class, "id", "*")).getMessage()),
                () -> assertEquals("Unexpected generated projection: c.id",
                        assertThrows(IllegalStateException.class, () -> select(CAMEL, TernaryItem.class, "id, name")).getMessage()),
                () -> assertEquals("Unexpected generated projection: c.*",
                        assertThrows(IllegalStateException.class, () -> select(CAMEL, TernaryItem.class, "id", "c.*")).getMessage()),
                () -> assertEquals("Unexpected generated projection: c.*",
                        assertThrows(IllegalStateException.class, () -> select(CAMEL, PlainItem.class, "c.*")).getMessage()),
                () -> assertEquals("Unexpected generated projection: c.id AS label",
                        assertThrows(IllegalStateException.class, () -> select(CAMEL, TernaryItem.class, "id AS label")).getMessage()),
                () -> assertEquals("Unexpected generated projection: c.id AS label",
                        assertThrows(IllegalStateException.class, () -> select(SNAKE, Item.class, "id AS label")).getMessage()),
                () -> assertEquals("SELECT VALUE { \"score * 2\": c.score * 2, \"COUNT(*)\": COUNT(*) } FROM plainItem c",
                        select(CAMEL, PlainItem.class, "score * 2", "COUNT(*)")));

        for (final NamingPolicy policy : List.of(CAMEL, SNAKE, SCREAMING)) {
            final CosmosContainerExecutor current = new CosmosContainerExecutor(container, policy);
            assertAll(policy.name(), () -> assertThrows(IllegalStateException.class, () -> current.streamItems(List.of("C.*"), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> current.streamItems(List.of("c.*"), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> current.streamItems(List.of(" c.* "), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> current.streamItems(List.of("c . *"), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> current.streamItems(List.of("c. *"), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> current.streamItems(List.of("id", "C.*"), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> current.streamItems(List.of("id", "c . *"), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> current.streamItems(List.of("id", " * "), null, PlainItem.class)));
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = { "c.id | id, name", "id, name | c.id", "ABS(1) | ABS(1), name" })
    void splitProjectionCannotBorrowAnotherSelectionsKey(final String first, final String second) {
        final CosmosContainer unused = mock(CosmosContainer.class);
        final CosmosContainerExecutor strict = new CosmosContainerExecutor(unused);
        assertThrows(IllegalStateException.class, () -> strict.streamItems(List.of(first, second), null, TestItem.class));
        verifyNoInteractions(unused);
    }

    @Test
    void splitProjectionCannotReuseSeveralSiblings() {
        final CosmosContainer unused = mock(CosmosContainer.class);
        final CosmosContainerExecutor strict = new CosmosContainerExecutor(unused);
        assertThrows(IllegalStateException.class, () -> strict.streamItems(List.of("c.id", "c.id, c.name", "c.name"), null, TestItem.class));
        verifyNoInteractions(unused);
    }

    @Test
    void blankOrNullSelectionIsRejectedLikeSqlBuilder() {
        assertAll(
                () -> assertEquals(
                        assertThrows(IllegalArgumentException.class, () -> camelExecutor.streamItems(Arrays.asList("id", " "), null, Item.class)).getMessage(),
                        assertThrows(IllegalArgumentException.class, () -> camelExecutor.streamItems(Arrays.asList("id", " "), null, DashItem.class))
                                .getMessage()),
                () -> assertEquals(
                        assertThrows(IllegalArgumentException.class, () -> camelExecutor.streamItems(Arrays.asList(null, "id"), null, Item.class)).getMessage(),
                        assertThrows(IllegalArgumentException.class, () -> camelExecutor.streamItems(Arrays.asList(null, "id"), null, DashItem.class))
                                .getMessage()),
                () -> assertEquals("propOrColumnNames[1] must not be null, empty, or blank",
                        assertThrows(IllegalArgumentException.class, () -> camelExecutor.streamItems(Arrays.asList("id", ""), null, DashItem.class))
                                .getMessage()),
                () -> assertQuery(CAMEL, DashItem.class, List.of(), null, "SELECT * FROM dashItem c", List.of()),
                () -> assertQuery(CAMEL, Item.class, null, null, "SELECT * FROM item c", List.of()));
    }

    @Test
    void toCosmosProjectionHelperEdgeCases() throws Exception {
        final Method project = CosmosContainerExecutor.class.getDeclaredMethod("toCosmosProjection", SP.class, Collection.class, List.class,
                NamingPolicy.class);
        project.setAccessible(true);

        final InvocationTargetException noFrom = assertThrows(InvocationTargetException.class,
                () -> project.invoke(null, new SP("SELECT 1", ImmutableList.empty()), List.of("1"), null, CAMEL));
        assertEquals("Unexpected generated SELECT query: SELECT 1", assertInstanceOf(IllegalStateException.class, noFrom.getCause()).getMessage());

        final SP wildcard = new SP("SELECT   *   FROM users c", ImmutableList.empty());
        assertSame(wildcard, project.invoke(null, wildcard, List.of("*"), null, CAMEL));

        final SP named = new SP("SELECT   id  ,  name   FROM users c WHERE c.id = ?", ImmutableList.of(7));
        final SP actual = (SP) project.invoke(null, named, List.of("id", "name"), null, CAMEL);
        assertEquals("SELECT VALUE { \"id\": c.id, \"name\": c.name } FROM users c WHERE c.id = ?", actual.query());
        assertEquals(List.of(7), actual.parameters());

        final InvocationTargetException extra = assertThrows(InvocationTargetException.class, () -> project.invoke(null, named, List.of("id"), null, CAMEL));
        assertEquals("Unexpected generated projection:  name  ", assertInstanceOf(IllegalStateException.class, extra.getCause()).getMessage());

        final InvocationTargetException missing = assertThrows(InvocationTargetException.class,
                () -> project.invoke(null, named, List.of("id", "name", "email"), null, CAMEL));
        assertEquals("Missing generated projection: email", assertInstanceOf(IllegalStateException.class, missing.getCause()).getMessage());

        final Method single = CosmosContainerExecutor.class.getDeclaredMethod("isSingleSqlQuotedIdentifier", String.class, int.class, int.class);
        final Method quoteEnd = CosmosContainerExecutor.class.getDeclaredMethod("sqlQuotedIdentifierEnd", String.class, int.class, int.class);
        final Method nameEnd = CosmosContainerExecutor.class.getDeclaredMethod("sqlNameEnd", String.class, int.class, int.class);
        single.setAccessible(true);
        quoteEnd.setAccessible(true);
        nameEnd.setAccessible(true);

        final String malformed = "\"one\"two\"";
        assertEquals(Boolean.FALSE, single.invoke(null, malformed, 0, malformed.length()));
        final String unfinished = "\"one\"\"two";
        assertEquals(unfinished.length(), quoteEnd.invoke(null, unfinished, 0, unfinished.length()));
        for (final String text : List.of("col.[id]", "col.\"id\"", "col.`id`", "col${name}")) {
            assertEquals(3, nameEnd.invoke(null, text, 0, text.length()));
        }
    }

    // ---- 3. Blank conditions and IS NULL / IS TRUE / IS NAN syntax ----

    @Test
    void blankOrCommentOnlyExpressionConditionIsRejectedBeforeQuerying() {
        final CosmosContainer unused = mock(CosmosContainer.class);
        final CosmosContainerExecutor strict = new CosmosContainerExecutor(unused);
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> strict.streamItems(Filters.expr("  "), TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> strict.streamItems(Filters.expr("/* only a comment */"), TestItem.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> strict.streamItems(List.of("id"), Filters.expr("/* only a comment */"), TestItem.class)));
        verifyNoInteractions(unused);
    }

    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.MethodSource("nullPredicates")
    void nullPredicatesPreserveQuotedPropertiesAndNestedExpressions(final String input, final String expected) {
        final String actual = where(CAMEL, Item.class, Filters.expr(input));
        assertTrue(actual.endsWith(" WHERE " + expected), actual);
    }

    @Test
    void isNullInFunctionArgumentArithmeticAndFunctionExpressions() {
        assertAll(
                () -> assertEquals("SELECT * FROM test_item c WHERE IIF(c.flag, IS_NULL(c[\"value\"]), false)",
                        where(SNAKE, TestItem.class, Filters.expr("IIF(flag, value IS NULL, false)"))),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.price + c.tax)",
                        where(SNAKE, TestItem.class, Filters.expr("price + tax IS NULL"))),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL(c.price + c.tax)",
                        where(SNAKE, TestItem.class, Filters.expr("price + tax IS NOT NULL"))),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(ARRAY_LENGTH(c.tags))",
                        where(SNAKE, TestItem.class, Filters.isNull("ARRAY_LENGTH(tags)"))));
    }

    @Test
    void isNullOperandScanHonoursLowercaseKeywordsAndNot() {
        final List<String> queries = captureConditions(snakeExecutor, Filters.expr("score = 1 or group IS NULL"),
                Filters.expr("score is null or group is null"), Filters.expr("score is null And group is null"), Filters.expr("NOT group IS NULL"),
                Filters.expr("score > 1 AND NOT group IS NULL"), Filters.expr("group IS NOT NULL"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.score = 1 or IS_NULL(c[\"group\"])", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.score) or IS_NULL(c[\"group\"])", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.score) and IS_NULL(c[\"group\"])", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL(c[\"group\"])", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score > 1 AND NOT IS_NULL(c[\"group\"])", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL(c[\"group\"])", queries.get(5)));
    }

    @Test
    void isNullOperandScanStopsAtGluedLogicalKeywords() {
        final List<String> queries = captureConditions(snakeExecutor, Filters.expr("(score = 1)AND name IS NULL"),
                Filters.expr("(score = 1)or name IS NOT NULL"), Filters.expr("score = 'a'AND name IS NULL"), Filters.expr("IS_DEFINED(score)AND name IS NULL"),
                Filters.expr("NOT(name) IS NULL"), Filters.expr("score = 1 AND NOT(name) IS NOT NULL"), Filters.expr("band IS NULL AND notes IS NULL"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE (c.score = 1)AND IS_NULL(c.name)", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE (c.score = 1)or NOT IS_NULL(c.name)", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = 'a'AND IS_NULL(c.name)", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_DEFINED(c.score)AND IS_NULL(c.name)", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL((c.name))", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = 1 AND NOT NOT IS_NULL((c.name))", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.band) AND IS_NULL(c.notes)", queries.get(6)));
    }

    @Test
    void isNullOperandKeepsShiftOperatorsButStopsAtComparisons() {
        final List<String> queries = captureConditions(snakeExecutor, Filters.expr("x >> 1 IS NULL"), Filters.expr("x << 2 IS NOT NULL"),
                Filters.expr("x >>> 3 IS NULL"), Filters.expr("x >> 1 IS NOT NULL"), Filters.expr("a > b IS NULL"), Filters.expr("a <= b IS NOT NULL"),
                Filters.expr("a <> b >> 1 IS NULL"), Filters.expr("(a > b) IS NULL"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.x >> 1)", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL(c.x << 2)", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.x >>> 3)", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL(c.x >> 1)", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.a > IS_NULL(c.b)", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.a <= NOT IS_NULL(c.b)", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.a <> IS_NULL(c.b >> 1)", queries.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL((c.a > c.b))", queries.get(7)));
    }

    @Test
    void isNullDistinguishesPredicateNegationFromUnaryNotAndSeparatesBetweenBounds() {
        assertAll(
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.name NOT LIKE 'a%')",
                        where(SNAKE, TestItem.class, Filters.expr("name NOT LIKE 'a%' IS NULL"))),
                () -> assertSubQuery("t.x nOt in (?, ?) IS NOT NULL", List.of(1, 2), "NOT IS_NULL(t.x nOt in (@p0, @p1))"),
                () -> assertSubQuery("t.x NOT BETWEEN t.lo IS NULL AND t.hi IS NOT NULL", List.of(), "t.x NOT BETWEEN IS_NULL(t.lo) AND NOT IS_NULL(t.hi)"),
                () -> assertSubQuery("(t.x BETWEEN 1 AND 2) IS NULL", List.of(), "IS_NULL((t.x BETWEEN 1 AND 2))"),
                () -> assertSubQuery("NOT inside IS NULL", List.of(), "NOT IS_NULL(inside)"),
                () -> assertSubQuery("NOT likely IS NULL", List.of(), "NOT IS_NULL(likely)"));
    }

    @Test
    void isNullOperandStopsAtEnclosingBracketsAndBraces() {
        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE [IS_NULL(c.x)]", where(SNAKE, TestItem.class, Filters.expr("[x IS NULL]"))),
                () -> assertEquals("SELECT * FROM test_item c WHERE ARRAY_CONTAINS([IS_NULL(c.x)], true)",
                        where(SNAKE, TestItem.class, Filters.expr("ARRAY_CONTAINS([x IS NULL], true)"))),
                () -> assertEquals("SELECT * FROM test_item c WHERE [1, NOT IS_NULL(c.x)] = c.tags",
                        where(SNAKE, TestItem.class, Filters.expr("[1, x IS NOT NULL] = tags"))),
                () -> assertEquals("SELECT * FROM test_item c WHERE {\"a\": [IS_NULL(c.x)]} = c.meta",
                        where(SNAKE, TestItem.class, Filters.expr("{\"a\": [x IS NULL]} = meta"))),
                () -> assertEquals("SELECT * FROM test_item c WHERE (IS_NULL(c.x))", where(SNAKE, TestItem.class, Filters.expr("(x IS NULL)"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.tags[IS_NULL(c.name)]", where(SNAKE, Item.class, Filters.expr("tags[name IS NULL]"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.tags[NOT IS_NULL(c.name)]", where(SNAKE, Item.class, Filters.expr("tags[name IS NOT NULL]"))),
                () -> assertEquals("SELECT * FROM item c WHERE {IS_NULL(c.id)}", where(SNAKE, Item.class, Filters.expr("{id IS NULL}"))));
    }

    @Test
    void isNullOperandKeepsPlaceholderButStopsAtTernaryDelimiter() {
        final List<String> queries = captureConditions(snakeExecutor,
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE ? IS NULL", List.of("a"))),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE (? IS NULL OR t = ?)", List.of("a", "a"))),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.a + ? IS NULL", List.of("a"))),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.a ?? ? IS NOT NULL", List.of("a"))),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.b = 1 AND ? + t.a IS NULL", List.of("a"))),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.a ??? IS NULL", List.of("a"))),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE (t.flag ? t.a IS NULL : false)")),
                Filters.expr("flag ? x ?? y IS NULL : false"), Filters.expr("(flag) ? x IS NOT NULL : false"),
                Filters.expr("flag ?? other ? x IS NULL : false"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE IS_NULL(@p0))", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE (IS_NULL(@p0) OR t = @p1))", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE IS_NULL(t.a + @p0))", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE NOT IS_NULL(t.a ?? @p0))", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t.b = 1 AND IS_NULL(@p0 + t.a))",
                        queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE IS_NULL(t.a ??@p0))", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE (t.flag ? IS_NULL(t.a) : false))",
                        queries.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag ? IS_NULL(c.x ?? c.y) : false", queries.get(7)),
                () -> assertEquals("SELECT * FROM test_item c WHERE (c.flag) ? NOT IS_NULL(c.x) : false", queries.get(8)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag ?? c.other ? IS_NULL(c.x) : false", queries.get(9)));
    }

    @Test
    void isNullAndIsPlaceholderBoundariesInComplexExpressions() {
        final List<String> queries = captureConditions(snakeExecutor, Filters.expr("x IS nullIf(y)"),
                Filters.exists(Filters.subQuery("SELECT VALUE is ?? 'none' FROM is IN c.tags")), Filters.expr("flag ? x IS NULL : false"),
                Filters.expr("{\"missing\": x IS NULL} = meta"), Filters.expr("{\"a\": 1} IS NULL"), Filters.expr("flag = x IS NULL"),
                Filters.expr("x ?? y IS NULL"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.x IS nullIf(c.y)", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE EXISTS (SELECT VALUE is ?? 'none' FROM is IN c.tags)", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag ? IS_NULL(c.x) : false", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE {\"missing\": IS_NULL(c.x)} = c.meta", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL({\"a\": 1})", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag = IS_NULL(c.x)", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.x ?? c.y)", queries.get(6)));
    }

    @Test
    void isNullInSubqueryProjectionWhereOrderByAndGroupBy() {
        assertAll(
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS(SELECT value IS_NULL(t.x) FROM t IN c.tags)",
                        where(CAMEL, PlainItem.class, Filters.expr("EXISTS(SELECT VALUE t.x IS NULL FROM t IN c.tags)"))),
                () -> assertEquals(
                        "SELECT VALUE { \"ARRAY(SELECT VALUE t.x IS NULL FROM t IN c.tags)\": ARRAY(SELECT value IS_NULL(t.x) FROM t IN c.tags) } FROM plainItem c",
                        select(CAMEL, PlainItem.class, "ARRAY(SELECT VALUE t.x IS NULL FROM t IN c.tags)")),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE NOT IS_NULL(t.x) FROM t IN c.tags)",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT VALUE t.x IS NOT NULL FROM t IN c.tags")))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT DISTINCT VALUE IS_NULL(t.a + t.b) FROM t IN c.tags)",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT DISTINCT VALUE t.a + t.b IS NULL FROM t IN c.tags")))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT TOP 2 IS_NULL(t.x) FROM t IN c.tags)",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT TOP 2 t.x IS NULL FROM t IN c.tags")))),
                () -> assertQuery(CAMEL, PlainItem.class, null, Filters.exists(Filters.subQuery("SELECT TOP ? VALUE t.x IS NULL FROM t IN c.tags", List.of(3))),
                        "SELECT * FROM plainItem c WHERE EXISTS (SELECT TOP @p0 VALUE IS_NULL(t.x) FROM t IN c.tags)", List.of(3)),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE IS_NULL(t[\"value\"]) FROM t IN c.tags)",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT VALUE t.value IS NULL FROM t IN c.tags")))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE IS_NULL(t.x))",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.x IS NULL")))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE LOWER(IS_NULL(t.x)) FROM t IN c.tags)",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT VALUE LOWER(t.x IS NULL) FROM t IN c.tags")))),
                () -> assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE\tIS_NULL(t.x))",
                        where(SNAKE, Item.class, Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE\tt.x IS NULL")))),
                () -> assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE NOT IS_NULL((t.x)))",
                        where(SNAKE, Item.class, Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE(t.x)IS NOT NULL")))),
                () -> assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags where\n  IS_NULL(t[\"where\"]))",
                        where(SNAKE, Item.class, Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags where\n  t.where IS NULL")))),
                () -> assertEquals(
                        "SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE IS_NULL(t[\"where\"]) AND IS_NULL(t[\"WHERE\"][3]) OR IS_NULL(t.x + t[\"not\"]))",
                        where(SNAKE, Item.class,
                                Filters.exists(Filters.subQuery(
                                        "SELECT VALUE 1 FROM t IN c.tags WHERE t . where IS NULL AND t. WHERE[3] IS NULL OR t.x + t . not IS NULL")))),
                () -> assertEquals(
                        "SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE t.x = 1. OR IS_NULL(t.wherever) AND IS_NULL(t.isNotNull))",
                        where(SNAKE, Item.class,
                                Filters.exists(
                                        Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE t.x = 1. OR t.wherever IS NULL AND t.isNotNull IS NULL")))),
                () -> assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE IS_NULL((t.x)) FROM t IN c.tags WHERE IS_NULL(t.y))",
                        where(SNAKE, Item.class, Filters.exists(Filters.subQuery("SELECT VALUE(t.x)IS NULL FROM t IN c.tags WHERE t.y IS NULL")))),
                () -> assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE {is: t.id, names: [t.name]} FROM t IN c.tags WHERE NOT IS_NULL(t.name))",
                        where(SNAKE, Item.class,
                                Filters.exists(Filters.subQuery("SELECT VALUE {is: t.id, names: [t.name]} FROM t IN c.tags WHERE t.name IS NOT NULL")))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags ORDER BY IS_NULL(t.x))",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags ORDER BY t.x IS NULL")))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags GROUP BY NOT IS_NULL(t.x))",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags GROUP BY t.x IS NOT NULL")))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags ORDER\t\nBY IS_NULL((t.x)))",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags ORDER\t\nBY(t.x) IS NULL")))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags GROUP BY t.x = true)",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags GROUP BY t.x IS TRUE")))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags ORDER BY NOT (t.x = true))",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags ORDER BY NOT t.x IS TRUE")))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE IS_NULL(t[\"by\"]))",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.by IS NULL")))));

        for (final String literal : List.of("[t.x]", "{x: t.x}", "'IS NULL'", "\"quoted\"", "-1", "+1", "~(t.x)")) {
            final String subquery = "SELECT VALUE" + literal + " IS NOT NULL FROM t IN c.tags";
            assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE NOT IS_NULL(" + literal + ") FROM t IN c.tags)",
                    where(SNAKE, Item.class, Filters.exists(Filters.subQuery(subquery))));
        }
    }

    @Test
    void isTestGluedToOperandAndWithOtherWhitespaceIsRewritten() {
        assertAll(() -> assertEquals("SELECT * FROM plainItem c WHERE IS_NULL((c.x))", where(CAMEL, PlainItem.class, Filters.expr("(x)IS NULL"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE IS_NULL(LOWER(c.x))", where(CAMEL, PlainItem.class, Filters.expr("LOWER(x)IS NULL"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE NOT IS_NULL((c.x))", where(CAMEL, PlainItem.class, Filters.expr("(x)IS NOT NULL"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE IS_NULL(c.tags[0])", where(CAMEL, PlainItem.class, Filters.expr("tags[0]IS NULL"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE IS_NULL((c.x)) AND c.bits > 0",
                        where(CAMEL, PlainItem.class, Filters.expr("(x)is null AND bits > 0"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.flag) = true", where(CAMEL, PlainItem.class, Filters.expr("(flag)IS TRUE"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.flag) = false", where(CAMEL, PlainItem.class, Filters.expr("(flag)IS FALSE"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.flag) != true", where(CAMEL, PlainItem.class, Filters.expr("(flag)IS NOT TRUE"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.flag) != false", where(CAMEL, PlainItem.class, Filters.expr("(flag)IS NOT FALSE"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.flag) = ?", where(CAMEL, PlainItem.class, Filters.expr("(flag)IS ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.flag) != ?", where(CAMEL, PlainItem.class, Filters.expr("(flag)IS NOT ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE IS_NULL((c.x))", where(CAMEL, PlainItem.class, Filters.expr("(x) IS NULL"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.flag) = true", where(CAMEL, PlainItem.class, Filters.expr("(flag) IS TRUE"))),
                () -> assertSubQuery("t.h\tIS NULL", List.of(), "IS_NULL(t.h)"), () -> assertSubQuery("t.h\nIS NULL", List.of(), "IS_NULL(t.h)"),
                () -> assertSubQuery("(t.h)\nIS NULL", List.of(), "IS_NULL((t.h))"), () -> assertSubQuery("t.h IS\tNULL", List.of(), "IS_NULL(t.h)"),
                () -> assertSubQuery("t.h IS  NULL", List.of(), "IS_NULL(t.h)"), () -> assertSubQuery("t.h  IS NULL", List.of(), "IS_NULL(t.h)"),
                () -> assertSubQuery("t.h IS NOT\nNULL", List.of(), "NOT IS_NULL(t.h)"),
                () -> assertSubQuery("t.h IS\r\n NOT \t NULL AND t.g = 1", List.of(), "NOT IS_NULL(t.h) AND t.g = 1"),
                () -> assertSubQuery("t.f\tIS\tTRUE AND t.g IS  NOT\tFALSE", List.of(), "t.f = true AND t.g != false"),
                () -> assertSubQuery("t.f IS\t? AND t.g IS NOT\n?", List.of(true, false), "t.f = @p0 AND t.g != @p1"),
                () -> assertSubQuery("t.thisIS NULL", List.of(), "t.thisIS null"), () -> assertSubQuery("t.axis IS NULL", List.of(), "IS_NULL(t.axis)"),
                () -> assertSubQuery("ISNULL(t.x) AND t.x IS NULLX", List.of(), "ISNULL(t.x) AND t.x IS NULLX"),
                () -> assertSubQuery("t.x IS ?? 1", List.of(), "t.x IS ?? 1"), () -> assertSubQuery("t.x = 'a\tIS\tNULL'", List.of(), "t.x = 'a\tIS\tNULL'"),
                () -> assertEquals("Cosmos DB for NoSQL has no 'IS\tNAN' test",
                        assertThrows(IllegalArgumentException.class,
                                () -> camelExecutor.streamItems(Filters.exists(Filters.subQuery(SUB_QUERY + "t.x IS\tNAN")), PlainItem.class)).getMessage()
                                        .substring(0, 40)));
    }

    @Test
    void isQuestionMarkPredicatesBecomeComparisons() {
        assertAll(() -> assertEquals("SELECT * FROM item c WHERE c.active = ?", where(SNAKE, Item.class, Filters.is("active", Filters.expr("?")))),
                () -> assertEquals("SELECT * FROM item c WHERE c.active != ?", where(SNAKE, Item.class, Filters.isNot("active", Filters.expr("?")))),
                () -> assertEquals("SELECT * FROM item c WHERE c.active != ?", where(SNAKE, Item.class, Filters.expr("active IS NOT ?"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.active = ?", where(SNAKE, Item.class, Filters.expr("active IS ?"))));
    }

    @Test
    void booleanIsPredicatesUseCosmosComparisonSyntax() {
        final List<String> queries = captureConditions(snakeExecutor, Filters.isTrue("active"), Filters.isFalse("active"), Filters.is("active", true),
                Filters.isNot("active", true), Filters.isNot("active", false), Filters.and(Filters.isTrue("active"), Filters.eq("id", "1")));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.active = true", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = false", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = true", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active != true", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active != false", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE (c.active = true) AND (c.id = @p0)", queries.get(5)));
    }

    @Test
    void isTrueTestAfterNotIsParenthesised() {
        assertAll(() -> assertEquals("SELECT * FROM b c WHERE NOT (c.x = true)", where(CAMEL, B.class, Filters.expr("NOT x IS TRUE"))),
                () -> assertEquals("SELECT * FROM B c WHERE NOT (c.X = false)", where(SCREAMING, B.class, Filters.expr("NOT x IS FALSE"))),
                () -> assertEquals("SELECT * FROM b c WHERE c.a > 1 AND NOT (c.x != true) OR not (c.x != false)",
                        where(SNAKE, B.class, Filters.expr("a > 1 AND NOT x IS NOT TRUE OR not x is not false"))),
                () -> assertEquals("SELECT * FROM b c WHERE NOT((c.x) = true)", where(CAMEL, B.class, Filters.expr("NOT(x) IS TRUE"))),
                () -> assertEquals("SELECT * FROM b c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE NOT (t = @p0) AND NOT (t.a != @p1))",
                        where(CAMEL, B.class,
                                Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE NOT t IS ? AND NOT t.a IS NOT ?", List.of(true, 1))))),
                () -> assertEquals("SELECT * FROM b c WHERE NOT IS_NULL(c.x) AND NOT NOT IS_NULL(c.a)",
                        where(CAMEL, B.class, Filters.expr("NOT x IS NULL AND NOT a IS NOT NULL"))),
                () -> assertEquals("SELECT * FROM b c WHERE c.a = c.x = true", where(CAMEL, B.class, Filters.expr("a = x IS TRUE"))),
                () -> assertEquals("SELECT * FROM b c WHERE NOT (c.x = true)", where(CAMEL, B.class, Filters.not(Filters.isTrue("x")))));
    }

    @Test
    void isNaNInfiniteAndUnknownTestsAreRejected() {
        assertAll(() -> assertNaNRejected(Filters.and(Filters.isNaN("score"), Filters.eq("id", "1")), "IS NAN"),
                () -> assertNaNRejected(Filters.isNotNaN("score"), "IS NOT NAN"), () -> assertNaNRejected(Filters.isInfinite("score"), "IS INFINITE"),
                () -> assertNaNRejected(Filters.or(Filters.eq("id", "1"), Filters.isNotInfinite("score")), "IS NOT INFINITE"),
                () -> assertNaNRejected(Filters.expr("score is nan"), "is nan"),
                () -> assertEquals("Cosmos DB for NoSQL has no 'IS UNKNOWN' test; use Filters.isNull or Filters.isNotNull instead",
                        assertThrows(IllegalArgumentException.class,
                                () -> camelExecutor.streamItems(Filters.is("flag", Filters.expr("UNKNOWN")), PlainItem.class)).getMessage()),
                () -> assertQuery(CAMEL, PlainItem.class, null, Filters.and(Filters.expr("firstName = 'x IS NAN'"), Filters.isTrue("flag")),
                        "SELECT * FROM plainItem c WHERE (c.firstName = 'x IS NAN') AND (c.flag = true)", List.of()));
    }

    @Test
    void selectModifiersAndIncompletePredicateHelpers() throws Exception {
        final Method selectStart = CosmosContainerExecutor.class.getDeclaredMethod("endsWithCosmosSelectClauseStart", CharSequence.class, int.class);
        final Method qualified = CosmosContainerExecutor.class.getDeclaredMethod("isQualifiedCosmosName", CharSequence.class, int.class);
        final Method endsWith = CosmosContainerExecutor.class.getDeclaredMethod("endsWith", StringBuilder.class, int.class, String.class);
        final Method rewrite = CosmosContainerExecutor.class.getDeclaredMethod("toCosmosConditionSyntax", SP.class, NamingPolicy.class);
        selectStart.setAccessible(true);
        qualified.setAccessible(true);
        endsWith.setAccessible(true);
        rewrite.setAccessible(true);

        for (final String text : List.of("", "TOP 1 ", "DISTINCT ", "(DISTINCT ")) {
            assertEquals(Boolean.FALSE, selectStart.invoke(null, text, text.length()), text);
        }
        assertEquals(Boolean.FALSE, qualified.invoke(null, "city", 0));
        assertEquals(Boolean.FALSE, endsWith.invoke(null, new StringBuilder("OR"), 2, "XOR"));
        final SP fragment = new SP("x IS NULL", ImmutableList.empty());
        assertEquals(fragment.query(), ((SP) rewrite.invoke(null, fragment, CAMEL)).query());
    }

    // ---- 4. Keyword qualification, unary NOT, LIKE ESCAPE, literals and udf. ----

    @Test
    void keywordBooleanPropertiesAcrossNamingPoliciesAndLogicalOperators() {
        for (final NamingPolicy policy : List.of(SNAKE, SCREAMING, CAMEL)) {
            final String table = policy == SCREAMING ? "TEST_ITEM" : policy == CAMEL ? "testItem" : "test_item";
            final String predicate = policy == SCREAMING ? "c.ACTIVE AND c[\"ORDER\"] OR NOT c[\"GROUP\"]" : "c.active AND c[\"order\"] OR NOT c[\"group\"]";
            assertEquals("SELECT * FROM " + table + " c WHERE " + predicate, where(policy, TestItem.class, Filters.expr("active AND order OR NOT group")),
                    policy.toString());
        }

        final List<String> queries = captureConditions(snakeExecutor, Filters.expr("active AND order"), Filters.expr("active OR group"),
                Filters.expr("NOT having"), Filters.expr("active And order"), Filters.expr("Not group"), Filters.expr("order AND group OR NOT having"),
                Filters.expr("active AND NOT (order OR group)"), Filters.expr("active AND true OR NOT false"), Filters.expr("active AND null OR undefined"),
                Filters.expr("order NOT IN (1, 2) AND group IS NOT NULL"), Filters.expr("active AND c.order"),
                Filters.expr("name = 'AND order OR group NOT having' AND active"), Filters.expr("active AND score > 1e2"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.active AND c[\"order\"]", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active OR c[\"group\"]", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT c.having", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active and c[\"order\"]", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE not c[\"group\"]", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] AND c[\"group\"] OR NOT c.having", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active AND NOT (c[\"order\"] OR c[\"group\"])", queries.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active AND true OR NOT false", queries.get(7)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active AND null OR undefined", queries.get(8)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] NOT IN (1, 2) AND NOT IS_NULL(c[\"group\"])", queries.get(9)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active AND c[\"order\"]", queries.get(10)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name = 'AND order OR group NOT having' AND c.active", queries.get(11)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active AND c.score > 1e2", queries.get(12)));
    }

    @Test
    void keywordNamedPropertiesAreAliasQualifiedWithBracketAccessor() {
        final List<String> queries = captureConditions(snakeExecutor, Filters.eq("order", 1), Filters.isNull("group"), Filters.expr("score > order"),
                Filters.expr("order NOT IN (1, 2)"), Filters.eq("c", 1), Filters.expr("score = in"), Filters.expr("score = null"),
                Filters.expr("IS_DEFINED(order)"), Filters.expr("order AND active"), Filters.expr("value is null"), Filters.expr("order ?? false"),
                Filters.expr("active ?? group"), Filters.expr("(order ?? group) ?? having"), Filters.expr("active AND (order ?? false) OR (group ?? having)"),
                Filters.expr("null ?? undefined ?? true ?? false"), Filters.expr("score BETWEEN order AND group"),
                Filters.expr("score NOT BETWEEN order AND group"), Filters.expr("score Between order And group"), Filters.expr("score BETWEEN 1 AND 10"),
                Filters.expr("desc || '-v2' = 'fast-v2'"), Filters.expr("('v-' || desc) = 'v-1'"),
                Filters.expr("(order | 1) = 3 AND (order & 1) = 1 AND (order ^ 1) = 0"), Filters.expr("flags = ~order AND flags = (1 | order)"),
                Filters.expr("[order, group] = tags"), Filters.expr("{\"k\": order} = meta"), Filters.expr("flag ? name : order"),
                Filters.expr("c. value = 1 AND c .order = 2 AND tags[0]. group = 3 AND order .value = 4"), Filters.expr("x = 1. OR active"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] = @p0", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c[\"group\"])", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score > c[\"order\"]", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] NOT IN (1, 2)", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.c = @p0", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"in\"]", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = null", queries.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_DEFINED(c[\"order\"])", queries.get(7)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] AND c.active", queries.get(8)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c[\"value\"])", queries.get(9)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] ?? false", queries.get(10)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active ?? c[\"group\"]", queries.get(11)),
                () -> assertEquals("SELECT * FROM test_item c WHERE (c[\"order\"] ?? c[\"group\"]) ?? c.having", queries.get(12)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active AND (c[\"order\"] ?? false) OR (c[\"group\"] ?? c.having)", queries.get(13)),
                () -> assertEquals("SELECT * FROM test_item c WHERE null ?? undefined ?? true ?? false", queries.get(14)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score BETWEEN c[\"order\"] AND c[\"group\"]", queries.get(15)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score NOT BETWEEN c[\"order\"] AND c[\"group\"]", queries.get(16)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score between c[\"order\"] and c[\"group\"]", queries.get(17)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score BETWEEN 1 AND 10", queries.get(18)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c[\"desc\"] || '-v2' = 'fast-v2'", queries.get(19)),
                () -> assertEquals("SELECT * FROM test_item c WHERE ('v-' || c[\"desc\"]) = 'v-1'", queries.get(20)),
                () -> assertEquals("SELECT * FROM test_item c WHERE (c[\"order\"] | 1) = 3 AND (c[\"order\"] & 1) = 1 AND (c[\"order\"] ^ 1) = 0",
                        queries.get(21)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flags = ~c[\"order\"] AND c.flags = (1 | c[\"order\"])", queries.get(22)),
                () -> assertEquals("SELECT * FROM test_item c WHERE [c[\"order\"], c[\"group\"]] = c.tags", queries.get(23)),
                () -> assertEquals("SELECT * FROM test_item c WHERE {\"k\": c[\"order\"]} = c.meta", queries.get(24)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag ? c.name : c[\"order\"]", queries.get(25)),
                () -> assertEquals(
                        "SELECT * FROM test_item c WHERE c[\"value\"] = 1 AND c[\"order\"] = 2 AND c.tags[0][\"group\"] = 3 AND c[\"order\"][\"value\"] = 4",
                        queries.get(26)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.x = 1. OR c.active", queries.get(27)));

        assertAll(
                () -> assertEquals("SELECT * FROM reserved_word_item c WHERE (c[\"value\"] = @p0) AND (IS_NULL(c[\"desc\"])) AND (c.label = @p1)",
                        where(SNAKE, ReservedWordItem.class, Filters.and(Filters.eq("value", 1), Filters.isNull("desc"), Filters.eq("label", "x")))),
                () -> assertEquals(
                        "SELECT VALUE { \"id\": c.id, \"value\": c[\"value\"], \"desc\": c[\"desc\"] } FROM reserved_word_item c WHERE c[\"value\"] > @p0",
                        queryText(SNAKE, ReservedWordItem.class, List.of("id", "value", "desc"), Filters.gt("value", 1))),
                () -> assertEquals("SELECT VALUE { \"value\": c[\"VALUE\"] } FROM RESERVED_WORD_ITEM c WHERE NOT IS_NULL(c[\"DESC\"])",
                        queryText(SCREAMING, ReservedWordItem.class, List.of("value"), Filters.isNotNull("desc"))),
                () -> assertEquals("SELECT * FROM reservedWordItem c WHERE c[\"value\"] BETWEEN @p0 AND @p1",
                        where(CAMEL, ReservedWordItem.class, Filters.between("value", 1, 2))),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.tags[0][\"order\"] = 1 AND c.meta[\"top\"] > 2 AND c[\"rank\"] < 3",
                        where(SNAKE, TestItem.class, Filters.expr("tags[0].order = 1 AND meta.top > 2 AND rank < 3"))),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.meta[\"prénom\"] = 'x' AND c.tags[0][\"a$b\"] = 1",
                        where(SNAKE, TestItem.class, Filters.expr("meta.prénom = 'x' AND tags[0].a$b = 1"))),
                () -> assertEquals("SELECT * FROM test_item c WHERE udf.like(c.name) AND c.name = 'c.value' AND c.values = 1 AND c.topic = 2",
                        where(SNAKE, TestItem.class, Filters.expr("udf.like(name) AND name = 'c.value' AND values = 1 AND topic = 2"))),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.NULL.X = @p0", where(SCREAMING, TestItem.class, Filters.eq("null.x", 1))));
    }

    @Test
    void propertyNamedLikeKeywordAfterCoalesceOperatorIsMapped() {
        assertAll(
                () -> assertEquals("SELECT VALUE { \"name ?? from\": c.NAME ?? c[\"FROM\"], \"id\": c.ID } FROM CLAUSE_WORD_ITEM c WHERE c.ID = @p0",
                        queryText(SCREAMING, ClauseWordItem.class, List.of("name ?? from", "id"), Filters.eq("id", 1))),
                () -> assertEquals("SELECT VALUE { \"name ?? date ?? from\": c.name ?? c.created_on ?? c[\"from\"] } FROM clause_word_item c",
                        select(SNAKE, ClauseWordItem.class, "name ?? date ?? from")),
                () -> assertEquals("SELECT * FROM clauseWordItem c WHERE (c.name ?? c.created_on) = 1 AND c.name ?? null = null",
                        where(CAMEL, ClauseWordItem.class, Filters.expr("(name ?? date) = 1 AND name ?? null = null"))),
                // a name that is no property is only converted
                () -> assertEquals("SELECT VALUE { \"name ?? from\": c.NAME ?? c[\"FROM\"] } FROM TEST_ITEM c",
                        select(SCREAMING, TestItem.class, "name ?? from")));
    }

    @Test
    void propertyNamedLikeKeywordAfterColonIsMapped() {
        assertAll(
                () -> assertEquals("SELECT * FROM clauseWordItem c WHERE (c.name ? c.id: c.created_on) = 1 AND (c.name ? 1: c.created_on) = 1",
                        where(CAMEL, ClauseWordItem.class, Filters.expr("(name ? id: date) = 1 AND (name ? 1: date) = 1"))),
                () -> assertEquals("SELECT * FROM clause_word_item c WHERE (c.name ? {a: 1}: c.created_on) = 1",
                        where(SNAKE, ClauseWordItem.class, Filters.expr("(name ? {a: 1}: date) = 1"))),
                () -> assertEquals("SELECT VALUE { \"name ? id: from\": c.NAME ? c.ID: c[\"FROM\"] } FROM CLAUSE_WORD_ITEM c",
                        select(SCREAMING, ClauseWordItem.class, "name ? id: from")),
                // operators, literals, function names and object keys stay what they are
                () -> assertEquals("SELECT * FROM clauseWordItem c WHERE (c.name ? c.id: NOT c.name) = 1 AND (c.id ? 1: date(1)) = 1",
                        where(CAMEL, ClauseWordItem.class, Filters.expr("(name ? id: NOT name) = 1 AND (id ? 1: date(1)) = 1"))),
                () -> assertEquals("SELECT * FROM clauseWordItem c WHERE (c.name ? c.id: null) = 1",
                        where(CAMEL, ClauseWordItem.class, Filters.expr("(name ? id: null) = 1"))),
                () -> assertEquals("SELECT * FROM clauseWordItem c WHERE {date: c.created_on, a: c.created_on} = c.name",
                        where(CAMEL, ClauseWordItem.class, Filters.expr("{date: date, a: date} = name"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.flag ? c.x: c.date) = 1",
                        where(CAMEL, PlainItem.class, Filters.expr("(flag ? x: date) = 1"))));
    }

    @Test
    void mappedNotAndLiteralPropertiesRemainPropertiesAfterCoalesceAndTernaryDelimiters() {
        final String snake = "SELECT * FROM keyword_item c WHERE ";
        assertAll(() -> assertEquals(snake + "c.id ?? c.not_value", where(SNAKE, KeywordItem.class, Filters.expr("id ?? not"))),
                () -> assertEquals(snake + "c.id ? c.id: c.not_value", where(SNAKE, KeywordItem.class, Filters.expr("id ? id: not"))),
                () -> assertEquals(snake + "c.id ? c.id:c.not_value", where(SNAKE, KeywordItem.class, Filters.expr("id ? id:not"))),
                () -> assertEquals(snake + "c.id ?? c[\"true\"]", where(SNAKE, KeywordItem.class, Filters.expr("id ?? true"))),
                () -> assertEquals(snake + "c.id ? c.id: c[\"true\"]", where(SNAKE, KeywordItem.class, Filters.expr("id ? id: true"))),
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE c.ID ?? c.not_value", where(SCREAMING, KeywordItem.class, Filters.expr("id ?? not"))),
                // NOT can be a physical column alias without being the spelling of a Java property.
                () -> assertEquals("SELECT * FROM NOT_ITEM c WHERE c.ID ?? NOT c.FLAG", where(SCREAMING, NotItem.class, Filters.expr("id ?? NOT flag"))),
                () -> assertEquals(snake + "c.id ? c.id: NOT (c.id)", where(SNAKE, KeywordItem.class, Filters.expr("id ? id: NOT (id)"))),
                () -> assertEquals(snake + "c.id ?? false", where(SNAKE, KeywordItem.class, Filters.expr("id ?? false"))));
    }

    @Test
    void ternaryFromOperandDoesNotEndTheProjection() {
        assertAll(
                () -> assertEquals("SELECT VALUE { \"name ? id: FROM\": c.NAME ? c.ID: c[\"FROM\"] } FROM CLAUSE_WORD_ITEM c",
                        select(SCREAMING, ClauseWordItem.class, "name ? id: FROM")),
                () -> assertEquals("SELECT VALUE { \"name ? id:  FROM\": c.NAME ? c.ID: c[\"FROM\"], \"id\": c.ID } FROM CLAUSE_WORD_ITEM c WHERE c.ID = @p0",
                        queryText(SCREAMING, ClauseWordItem.class, List.of("name ? id:  FROM", "id"), Filters.eq("id", 1))),
                () -> assertEquals("SELECT VALUE { \"name ? id : FROM\": c.name ? c.id : c[\"FROM\"] } FROM clause_word_item c",
                        select(SNAKE, ClauseWordItem.class, "name ? id : FROM")));
    }

    @Test
    void notLikeAndNotBetweenStayOperatorsNextToPropertiesNamedSo() {
        assertAll(
                () -> assertEquals("SELECT * FROM OPERATOR_ITEM c WHERE c.X NOT LIKE 'a%' AND c.TAGS[0] NOT BETWEEN 1 AND 2",
                        where(SCREAMING, OperatorItem.class, Filters.expr("x NOT LIKE 'a%' AND tags[0] NOT BETWEEN 1 AND 2"))),
                () -> assertEquals("SELECT * FROM operator_item c WHERE c.x not like 'a%' and c.x not between 1 and 2",
                        where(SNAKE, OperatorItem.class, Filters.expr("x not like 'a%' and x not between 1 and 2"))),
                () -> assertEquals("SELECT * FROM OPERATOR_ITEM c WHERE IS_NULL(c.X NOT LIKE 'a%')",
                        where(SCREAMING, OperatorItem.class, Filters.expr("x NOT LIKE 'a%' IS NULL"))),
                () -> assertEquals("SELECT * FROM OPERATOR_ITEM c WHERE [c.X NOT LIKE 'a%', c.ID] = c.TAGS",
                        where(SCREAMING, OperatorItem.class, Filters.expr("[x not like 'a%', id] = tags"))),
                () -> assertEquals("SELECT VALUE { \"x NOT LIKE 'a%'\": c.X NOT LIKE 'a%' } FROM OPERATOR_ITEM c",
                        select(SCREAMING, OperatorItem.class, "x NOT LIKE 'a%'")),
                () -> assertEquals("SELECT * FROM operator_item c WHERE c.x NOT LiKe'a%' AND [c.x] = c.tags",
                        where(SNAKE, OperatorItem.class, Filters.expr("x NOT LiKe'a%' AND [x] = tags"))),
                // Standalone predicates exercise the fast path without an array forcing a second rendering.
                () -> assertEquals("SELECT * FROM operator_item c WHERE c.x NOT LiKe 'a%'", where(SNAKE, OperatorItem.class, Filters.expr("x NOT LiKe 'a%'"))),
                () -> assertEquals("SELECT * FROM OPERATOR_ITEM c WHERE c.X NOT LiKe 'a%'",
                        where(SCREAMING, OperatorItem.class, Filters.expr("x NOT LiKe 'a%'"))),
                () -> assertEquals("SELECT * FROM operator_item c WHERE c.x NOT BeTwEeN 1 AND 2",
                        where(SNAKE, OperatorItem.class, Filters.expr("x NOT BeTwEeN 1 AND 2"))),
                () -> assertEquals("SELECT * FROM OPERATOR_ITEM c WHERE c.SOMEWHERE NOT BETWEEN 1 AND 2",
                        where(SCREAMING, OperatorItem.class, Filters.expr("somewhere NOT BETWEEN 1 AND 2"))),
                // everywhere else the words are the properties
                () -> assertEquals("SELECT * FROM operatorItem c WHERE NOT c.lk = 1 AND NOT c[\"between\"] AND c.lk NOT LIKE 'a'",
                        where(CAMEL, OperatorItem.class, Filters.expr("NOT like = 1 AND NOT between AND like NOT LIKE 'a'"))),
                () -> assertEquals("SELECT * FROM operatorItem c WHERE c.x ? NOT c.lk : c[\"between\"]",
                        where(CAMEL, OperatorItem.class, Filters.expr("x ? NOT like : between"))));
    }

    @Test
    void likeEscapeKeywordIsNotAliasQualifiedAcrossPoliciesAndShapes() {
        final List<String> snake = captureConditions(snakeExecutor, Filters.expr("name LIKE 'a!%' ESCAPE '!'"), Filters.expr("name LIKE 'a!%' ESCAPE \"!\""),
                Filters.expr("name LIKE 'a!%' Escape '!'"), Filters.expr("name NOT LIKE 'a!_' escape '!'"),
                Filters.expr("name NOT LIKE 'a!_' escape '!' AND id = '1'"), Filters.expr("(name LIKE 'a!%' ESCAPE '!') OR (id LIKE 'b!_%' ESCAPE '!')"),
                Filters.and(Filters.eq("id", "1"), Filters.expr("name LIKE 'a!%' ESCAPE '!'")), Filters.expr("name LIKE 'a!%' ESCAPE    '!'"),
                Filters.expr("name LIKE 'a!%' ESCAPE\"!\""), Filters.and(Filters.eq("id", "1"), Filters.expr("name LIKE '%!_x' ESCAPE '!'")),
                Filters.expr("name = escape"), Filters.expr("escape LIKE 'a%'"), Filters.eq("escape", 1), Filters.isNull("escape"),
                Filters.expr("IS_DEFINED(escape) AND id = escape"), Filters.expr("id = '1' AND NOT escape"));

        assertEquals(List.of("SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape '!'", "SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape \"!\"",
                "SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape '!'", "SELECT * FROM test_item c WHERE c.name NOT LIKE 'a!_' escape '!'",
                "SELECT * FROM test_item c WHERE c.name NOT LIKE 'a!_' escape '!' AND c.id = '1'",
                "SELECT * FROM test_item c WHERE (c.name LIKE 'a!%' escape '!') OR (c.id LIKE 'b!_%' escape '!')",
                "SELECT * FROM test_item c WHERE (c.id = @p0) AND (c.name LIKE 'a!%' escape '!')",
                "SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape '!'", "SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape\"!\"",
                "SELECT * FROM test_item c WHERE (c.id = @p0) AND (c.name LIKE '%!_x' escape '!')", "SELECT * FROM test_item c WHERE c.name = c[\"escape\"]",
                "SELECT * FROM test_item c WHERE c[\"escape\"] LIKE 'a%'", "SELECT * FROM test_item c WHERE c[\"escape\"] = @p0",
                "SELECT * FROM test_item c WHERE IS_NULL(c[\"escape\"])", "SELECT * FROM test_item c WHERE IS_DEFINED(c[\"escape\"]) AND c.id = c[\"escape\"]",
                "SELECT * FROM test_item c WHERE c.id = '1' AND NOT c[\"escape\"]"), snake);

        final List<String> screaming = captureConditions(new CosmosContainerExecutor(container, SCREAMING), Filters.expr("name LIKE 'a!%' ESCAPE '!'"),
                Filters.expr("name like 'a!%' escape '!'"), Filters.eq("escape", 1));
        assertEquals(List.of("SELECT * FROM TEST_ITEM c WHERE c.NAME LIKE 'a!%' ESCAPE '!'", "SELECT * FROM TEST_ITEM c WHERE c.NAME LIKE 'a!%' ESCAPE '!'",
                "SELECT * FROM TEST_ITEM c WHERE c[\"ESCAPE\"] = @p0"), screaming);

        final List<String> camel = captureConditions(camelExecutor, Filters.expr("name LIKE 'a!%' ESCAPE '!'"), Filters.expr("escape = 'x'"));
        assertEquals(List.of("SELECT * FROM testItem c WHERE c.name LIKE 'a!%' escape '!'", "SELECT * FROM testItem c WHERE c[\"escape\"] = 'x'"), camel);
    }

    @Test
    void literalKeywordsAreLowerCasedAndStayLiteralsBeforeOperators() {
        final List<String> screaming = captureConditions(new CosmosContainerExecutor(container, SCREAMING), Filters.expr("active = true AND deleted = false"),
                Filters.expr("score = null OR score = undefined"), Filters.isTrue("active"), Filters.isNull("score"), Filters.eq("null.x", 1),
                Filters.eq("null", 1));

        assertAll(() -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.ACTIVE = true AND c.DELETED = false", screaming.get(0)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.SCORE = null OR c.SCORE = undefined", screaming.get(1)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.ACTIVE = true", screaming.get(2)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE IS_NULL(c.SCORE)", screaming.get(3)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.NULL.X = @p0", screaming.get(4)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE null = @p0", screaming.get(5)));

        assertAll(
                () -> assertEquals("SELECT * FROM literalItem c WHERE (null | 1) = c.bits", where(CAMEL, LiteralItem.class, Filters.expr("(null | 1) = bits"))),
                () -> assertEquals("SELECT * FROM literalItem c WHERE (true || 'a') = c.name",
                        where(CAMEL, LiteralItem.class, Filters.expr("(true || 'a') = name"))),
                () -> assertEquals("SELECT * FROM literalItem c WHERE (false & c.bits) = 0",
                        where(CAMEL, LiteralItem.class, Filters.expr("(false & bits) = 0"))),
                () -> assertEquals("SELECT * FROM literalItem c WHERE true = c.flag", where(CAMEL, LiteralItem.class, Filters.expr("true = flag"))),
                () -> assertEquals("SELECT * FROM literalItem c WHERE null = c.x AND undefined != c.x",
                        where(CAMEL, LiteralItem.class, Filters.expr("null = x AND undefined != x"))),
                () -> assertEquals("SELECT * FROM LITERAL_ITEM c WHERE true = c.FLAG", where(SCREAMING, LiteralItem.class, Filters.expr("true = flag"))),
                () -> assertEquals("SELECT VALUE { \"true || x\": true || c.x } FROM literalItem c", select(CAMEL, LiteralItem.class, "true || x")),
                () -> assertEquals("SELECT * FROM literalItem c WHERE c.bits ^ true = 0 AND c.x = null",
                        where(CAMEL, LiteralItem.class, Filters.expr("bits ^ true = 0 AND x = null"))),
                () -> assertEquals("SELECT * FROM literalItem c WHERE c[\"null\"].x = 1 AND c[\"undefined\"][0] = 2",
                        where(CAMEL, LiteralItem.class, Filters.expr("null.x = 1 AND undefined[0] = 2"))),
                () -> assertEquals("SELECT * FROM literalItem c WHERE c.x IN (null, true) AND c.flag AND true AND (c.flag ? true : null) = c.x",
                        where(CAMEL, LiteralItem.class, Filters.expr("x IN (null, true) AND flag AND TRUE AND (flag ? true : null) = x"))),
                () -> assertEquals("SELECT * FROM literalItem c WHERE c.TRUE = c.flag", where(CAMEL, LiteralItem.class, Filters.expr("TRUE = flag"))),
                () -> assertEquals("SELECT * FROM literalItem c WHERE null = @p0", where(CAMEL, LiteralItem.class, Filters.eq("null", 1))),
                () -> assertEquals("SELECT * FROM undefinedItem c WHERE (c[\"undefined\"] = @p0) AND (c[\"undefined\"] = 2)",
                        where(CAMEL, UndefinedItem.class, Filters.and(Filters.eq("undefined", 1), Filters.expr("undefined = 2")))));
    }

    @Test
    void udfCallsAreNotAliasQualified() {
        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE udf.tax(c.price) > 1", where(SNAKE, TestItem.class, Filters.expr("udf.tax(price) > 1"))),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c[\"udf\"].x)", where(SNAKE, TestItem.class, Filters.expr("udf.x IS NULL"))),
                () -> assertEquals("SELECT * FROM item c WHERE udf. tax(c.price) > 1", where(SNAKE, Item.class, Filters.expr("udf. tax(price) > 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.score > c[\"udf\"]. (", where(SNAKE, Item.class, Filters.expr("score > udf. ("))));
    }

    @Test
    void logicalKeywordBeforeSignedOrLiteralOperandIsNotQualified() throws Exception {
        final List<String> queries = captureConditions(snakeExecutor, Filters.expr("score BETWEEN -1 AND 1"), Filters.expr("score NOT BETWEEN -1 AND +1"),
                Filters.expr("score > 1 AND -score < 0"), Filters.expr("score = 1 or .5 < score"), Filters.expr("score = 1 AND [1, 2] = tags"),
                Filters.expr("score = 1 AND -score IS NULL"), Filters.expr("score = order AND -score < 0"), Filters.expr("(score)OR -1 > score"),
                Filters.expr("order - 1 > 0 AND between - 1 > 0"), Filters.expr("score = value AND -score < 0 OR score = in OR -1 > score"));
        final List<String> screaming = captureConditions(new CosmosContainerExecutor(container, SCREAMING), Filters.expr("score BETWEEN -1 AND 1"),
                Filters.expr("score > 1 and -score < 0"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.score BETWEEN -1 AND 1", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score NOT BETWEEN -1 AND +1", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score > 1 AND -c.score < 0", queries.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = 1 or .5 < c.score", queries.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = 1 AND [1, 2] = c.tags", queries.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = 1 AND IS_NULL(-c.score)", queries.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"order\"] AND -c.score < 0", queries.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE (c.score)OR -1 > c.score", queries.get(7)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c[\"order\"] - 1 > 0 AND c[\"between\"] - 1 > 0", queries.get(8)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"value\"] AND -c.score < 0 OR c.score = c[\"in\"] OR -1 > c.score",
                        queries.get(9)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.SCORE BETWEEN -1 AND 1", screaming.get(0)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.SCORE > 1 AND -c.SCORE < 0", screaming.get(1)),
                () -> assertEquals("SELECT * FROM item c WHERE AND c.active", where(SNAKE, Item.class, Filters.expr("AND active"))));

        final Method startsNegated = CosmosContainerExecutor.class.getDeclaredMethod("startsCosmosNegatedOperand", String.class, int.class);
        startsNegated.setAccessible(true);
        final String atEnd = "score = NOT";
        assertEquals(Boolean.FALSE, startsNegated.invoke(null, atEnd, atEnd.length()));
    }

    @Test
    void unaryNotBeforeSignedOperandsAndPropertyNamedNot() {
        final List<String> snake = captureConditions(snakeExecutor, Filters.expr("NOT -score > 0"), Filters.expr("score > 1 AND not +score > 5"),
                Filters.expr("NOT .5 > score"), Filters.expr("NOT -score IS NULL"), Filters.expr("not.x = 1 AND not = 2"), Filters.expr("score = not - 1"),
                Filters.expr("score > not + .5"), Filters.expr("score * not - 1 > 0 AND NOT -score > 0"), Filters.expr("-not - 1 > 0"),
                Filters.expr("score || not - 1 = 'x'"), Filters.expr("(score ?? not - 1) > 0"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE NOT -c.score > 0", snake.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score > 1 AND not +c.score > 5", snake.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT .5 > c.score", snake.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT IS_NULL(-c.score)", snake.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c[\"not\"].x = 1 AND c[\"not\"] = 2", snake.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] - 1", snake.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score > c[\"not\"] + .5", snake.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score * c[\"not\"] - 1 > 0 AND NOT -c.score > 0", snake.get(7)),
                () -> assertEquals("SELECT * FROM test_item c WHERE -c[\"not\"] - 1 > 0", snake.get(8)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score || c[\"not\"] - 1 = 'x'", snake.get(9)),
                () -> assertEquals("SELECT * FROM test_item c WHERE (c.score ?? c[\"not\"] - 1) > 0", snake.get(10)));

        // Without a property named 'not'
        assertAll(
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.flag ? true : NOT -c.bits > 0) = true",
                        where(CAMEL, PlainItem.class, Filters.expr("(flag ? true : NOT -bits > 0) = true"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE {k: NOT -c.bits > 0} = {k: true}",
                        where(CAMEL, PlainItem.class, Filters.expr("{k: NOT -bits > 0} = {k: true}"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE [NOT -c.bits > 0] = [true]",
                        where(CAMEL, PlainItem.class, Filters.expr("[NOT -bits > 0] = [true]"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.tags[NOT -1] = 'a'", where(CAMEL, PlainItem.class, Filters.expr("tags[NOT -1] = 'a'"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE NOT -c.bits > 0 AND c.flag AND NOT +c.bits < 0",
                        where(CAMEL, PlainItem.class, Filters.expr("NOT -bits > 0 AND flag AND NOT +bits < 0"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.bits = not .5", where(CAMEL, PlainItem.class, Filters.expr("bits = not .5"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.flag ? 1 : not .5) = 0",
                        where(CAMEL, PlainItem.class, Filters.expr("(flag ? 1 : not .5) = 0"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.bits > NOT .5", where(CAMEL, PlainItem.class, Filters.expr("bits > NOT .5"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.bits = c[\"not\"] - 1", where(CAMEL, PlainItem.class, Filters.expr("bits = not - 1"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.flag ? c[\"not\"] - 1 : 0) = 0",
                        where(CAMEL, PlainItem.class, Filters.expr("(flag ? not - 1 : 0) = 0"))));

        // With a property named 'not'
        assertAll(
                () -> assertEquals("SELECT * FROM notItem c WHERE (c.flag ? c[\"not\"] - 1 : c[\"not\"] - 1) = 0",
                        where(CAMEL, NotItem.class, Filters.expr("(flag ? not - 1 : not - 1) = 0"))),
                () -> assertEquals("SELECT * FROM notItem c WHERE c.tags[c[\"not\"] - 1] = 'a'",
                        where(CAMEL, NotItem.class, Filters.expr("tags[not - 1] = 'a'"))),
                () -> assertEquals("SELECT * FROM notItem c WHERE {k: c[\"not\"] - 1} = {k: 1}",
                        where(CAMEL, NotItem.class, Filters.expr("{k: not - 1} = {k: 1}"))),
                () -> assertEquals("SELECT * FROM notItem c WHERE c.bits IN ([c[\"not\"] + 1][0])",
                        where(CAMEL, NotItem.class, Filters.expr("bits IN ([not + 1][0])"))),
                () -> assertEquals("SELECT * FROM notItem c WHERE c.bits IN ([1, c[\"not\"] + 1][1])",
                        where(CAMEL, NotItem.class, Filters.expr("bits IN ([1, c[\"not\"] + 1][1])"))),
                () -> assertEquals("SELECT * FROM notItem c WHERE c.bits = c[\"not\"] - 1", where(CAMEL, NotItem.class, Filters.expr("bits = not - 1"))),
                () -> assertEquals("SELECT * FROM notItem c WHERE c[\"not\"] - 1 > 0", where(CAMEL, NotItem.class, Filters.expr("not - 1 > 0"))),
                () -> assertEquals("SELECT * FROM notItem c WHERE (c.flag ? true : NOT -c.bits > 0) = true",
                        where(CAMEL, NotItem.class, Filters.expr("(flag ? true : NOT -bits > 0) = true"))));
    }

    @Test
    void unaryNotAfterOperatorBeforeOperandsFollowerClassesEscapeAndParens() {
        final List<String> operands = captureConditions(snakeExecutor, Filters.expr("active = NOT deleted"),
                Filters.expr("score != NOT EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t = 1)"), Filters.expr("flag = NOT true"),
                Filters.expr("name = not 'x' OR score > NOT 1"), Filters.expr("active = NOT NOT deleted"), Filters.expr("active = NOT deleted IS NULL"),
                Filters.expr("active = NOT IS_DEFINED(score) AND flag = NOT udf.fn(score)"), Filters.expr("score = not AND active"),
                Filters.expr("score = not NOT IN (1, 2)"), Filters.expr("score = not - 1 OR score = not[0]"));
        final List<String> screaming = captureConditions(new CosmosContainerExecutor(container, SCREAMING), Filters.expr("active = NOT deleted"),
                Filters.expr("active = NOT (deleted = true)"), Filters.expr("active AND NOT(NOT(deleted))"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c.deleted", operands.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score != NOT EXISTS(SELECT value t FROM t IN c.tags WHERE t = 1)", operands.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag = NOT true", operands.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name = not 'x' OR c.score > NOT 1", operands.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT NOT c.deleted", operands.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT IS_NULL(c.deleted)", operands.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT IS_DEFINED(c.score) AND c.flag = NOT udf.fn(c.score)", operands.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] AND c.active", operands.get(7)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] NOT IN (1, 2)", operands.get(8)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] - 1 OR c.score = c[\"not\"][0]", operands.get(9)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.ACTIVE = NOT c.DELETED", screaming.get(0)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.ACTIVE = NOT (c.DELETED = true)", screaming.get(1)),
                () -> assertEquals("SELECT * FROM TEST_ITEM c WHERE c.ACTIVE AND NOT(NOT(c.DELETED))", screaming.get(2)));

        final List<String> followers = captureConditions(snakeExecutor, Filters.expr("active = NOT {\"a\": 1}"), Filters.expr("active = NOT @x"),
                Filters.expr("score = NOT ~score"), Filters.expr("name = NOT \"x\""), Filters.expr("score * NOT 1 > 0 OR score % NOT 2 > 0 OR score <= NOT 3"),
                Filters.expr("active = NOT inside"), Filters.expr("score = not IN (1, 2)"), Filters.expr("name = not LIKE 'a%'"),
                Filters.expr("score = not BETWEEN 1 AND 2"), Filters.expr("name = not NOT LIKE 'a%' OR score = not NOT BETWEEN 1 AND 2"),
                Filters.expr("score = not ? 1 : 2"), Filters.expr("score = not | 1"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT {\"a\": 1}", followers.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT @x", followers.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = NOT ~c.score", followers.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name = NOT \"x\"", followers.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score * NOT 1 > 0 OR c.score % NOT 2 > 0 OR c.score <= NOT 3", followers.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c.inside", followers.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] IN (1, 2)", followers.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name = c[\"not\"] LIKE 'a%'", followers.get(7)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] BETWEEN 1 AND 2", followers.get(8)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name = c[\"not\"] NOT LIKE 'a%' OR c.score = c[\"not\"] NOT BETWEEN 1 AND 2",
                        followers.get(9)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] ? 1 : 2", followers.get(10)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] | 1", followers.get(11)));

        final List<String> escapeAndParens = captureConditions(snakeExecutor, Filters.expr("active = NOT escape"), Filters.expr("active = NOT escape.city"),
                Filters.expr("active = NOT escape AND x = 1"), Filters.expr("active = NOT escape['k']"), Filters.expr("active = NOT ESCAPE"),
                Filters.expr("score = not ESCAPE '!'"), Filters.expr("score = not escape \"!\""), Filters.expr("name LIKE 'a!%' ESCAPE '!'"),
                Filters.expr("id = '1' AND NOT escape"), Filters.expr("active = NOT (deleted = true)"), Filters.expr("active = NOT(deleted = true)"),
                Filters.expr("active AND NOT (deleted = true)"), Filters.expr("active OR NOT(deleted = true)"), Filters.expr("active = NOT (NOT (deleted))"),
                Filters.expr("NOT(NOT(deleted)) OR score >= NOT (1)"), Filters.expr("NOT (deleted = true) AND active"),
                Filters.expr("flag ? NOT (deleted = true) : active"), Filters.expr("{\"a\": NOT deleted} = {\"a\": true}"),
                Filters.expr("active = flag ? not : deleted"), Filters.expr("(flag ? not : score) = 1"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c[\"escape\"]", escapeAndParens.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c[\"escape\"].city", escapeAndParens.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c[\"escape\"] AND c.x = 1", escapeAndParens.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c[\"escape\"]['k']", escapeAndParens.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT c[\"escape\"]", escapeAndParens.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] escape '!'", escapeAndParens.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.score = c[\"not\"] escape \"!\"", escapeAndParens.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name LIKE 'a!%' escape '!'", escapeAndParens.get(7)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.id = '1' AND NOT c[\"escape\"]", escapeAndParens.get(8)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT (c.deleted = true)", escapeAndParens.get(9)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT(c.deleted = true)", escapeAndParens.get(10)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active AND NOT (c.deleted = true)", escapeAndParens.get(11)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active OR NOT(c.deleted = true)", escapeAndParens.get(12)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = NOT (NOT (c.deleted))", escapeAndParens.get(13)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT(NOT(c.deleted)) OR c.score >= NOT (1)", escapeAndParens.get(14)),
                () -> assertEquals("SELECT * FROM test_item c WHERE NOT (c.deleted = true) AND c.active", escapeAndParens.get(15)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag ? NOT (c.deleted = true) : c.active", escapeAndParens.get(16)),
                () -> assertEquals("SELECT * FROM test_item c WHERE {\"a\": NOT c.deleted} = {\"a\": true}", escapeAndParens.get(17)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.active = c.flag ? c[\"not\"] : c.deleted", escapeAndParens.get(18)),
                () -> assertEquals("SELECT * FROM test_item c WHERE (c.flag ? c[\"not\"] : c.score) = 1", escapeAndParens.get(19)));
    }

    @Test
    void ternaryConditionTrueBranchAndPlaceholderOperatorQualification() {
        final List<String> trueBranches = captureConditions(snakeExecutor, Filters.expr("flag ? b : d"), Filters.expr("flag?b:d"),
                Filters.expr("flag ? a ?? b : d"), Filters.expr("flag ? order : d"), Filters.expr("{a: x} = meta"), Filters.expr("{\"k\": 1, b: x} = meta"),
                Filters.expr("{a: flag ? b : d, e: f} = meta"), Filters.expr("flag ? a ?? order : d"), Filters.expr("flag ? true : false"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c.flag ? c.b : c.d", trueBranches.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag?c.b:c.d", trueBranches.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag ? c.a ?? c.b : c.d", trueBranches.get(2)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag ? c[\"order\"] : c.d", trueBranches.get(3)),
                () -> assertEquals("SELECT * FROM test_item c WHERE {a: c.x} = c.meta", trueBranches.get(4)),
                () -> assertEquals("SELECT * FROM test_item c WHERE {\"k\": 1, b: c.x} = c.meta", trueBranches.get(5)),
                () -> assertEquals("SELECT * FROM test_item c WHERE {a: c.flag ? c.b : c.d, e: c.f} = c.meta", trueBranches.get(6)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag ? c.a ?? c[\"order\"] : c.d", trueBranches.get(7)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.flag ? true : false", trueBranches.get(8)));

        assertAll(
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c[\"order\"] ? 1 : 0) = 1",
                        where(CAMEL, PlainItem.class, Filters.expr("(order ? 1 : 0) = 1"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.on ? 1 : 0) = 1", where(CAMEL, PlainItem.class, Filters.expr("(on ? 1 : 0) = 1"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c[\"select\"] ? 1 : 0) = 1",
                        where(CAMEL, PlainItem.class, Filters.expr("(select ? 1 : 0) = 1"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.flag ? c[\"order\"] AND c.active : false",
                        where(CAMEL, PlainItem.class, Filters.expr("flag ? order AND active : false"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.flag ? c[\"order\"] OR c.active : false",
                        where(CAMEL, PlainItem.class, Filters.expr("flag ? order OR active : false"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.flag ? c[\"order\"] ?? false : false",
                        where(CAMEL, PlainItem.class, Filters.expr("flag ? order ?? false : false"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.on ? c[\"order\"] AND c.active : false)",
                        where(CAMEL, PlainItem.class, Filters.expr("(on ? order AND active : false)"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.flag ? c[\"order\"] ? 1 : 2 : 3",
                        where(CAMEL, PlainItem.class, Filters.expr("flag ? order ? 1 : 2 : 3"))),
                () -> {
                    final String sql = where(CAMEL, PlainItem.class, Filters.and(Filters.eq("id", "1"), Filters.expr("(on ? 1 : 0) = 1")));
                    assertEquals("SELECT * FROM plainItem c WHERE (c.id = @p0) AND ((c.on ? 1 : 0) = 1)", sql);
                    assertEquals(List.of("1"), parameterValues());
                },
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE (c[\"ORDER\"] ? 1 : 0) = 1",
                        where(SCREAMING, PlainItem.class, Filters.expr("(order ? 1 : 0) = 1"))),
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE (c.ON ? 1 : 0) = 1", where(SCREAMING, PlainItem.class, Filters.expr("(on ? 1 : 0) = 1"))),
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE c.FLAG ? c[\"ORDER\"] AND c.ACTIVE : false",
                        where(SCREAMING, PlainItem.class, Filters.expr("flag ? order AND active : false"))),
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE c.FLAG ? c[\"ORDER\"] ?? false : false",
                        where(SCREAMING, PlainItem.class, Filters.expr("flag ? order ?? false : false"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.flag ? NOT c.active : false",
                        where(CAMEL, PlainItem.class, Filters.expr("flag ? NOT active : false"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.flag ? NOT c[\"order\"] : false",
                        where(CAMEL, PlainItem.class, Filters.expr("flag ? NOT order : false"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.flag ? NOT ? : false",
                        where(CAMEL, PlainItem.class, Filters.expr("flag ? NOT ? : false"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.active = NOT ?", where(CAMEL, PlainItem.class, Filters.expr("active = NOT ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.score = c[\"not\"] ? 1 : 2",
                        where(CAMEL, PlainItem.class, Filters.expr("score = not ? 1 : 2"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.active AND ?", where(CAMEL, PlainItem.class, Filters.expr("active AND ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.active OR ?", where(CAMEL, PlainItem.class, Filters.expr("active OR ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE NOT ?", where(CAMEL, PlainItem.class, Filters.expr("NOT ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.score IN ?", where(CAMEL, PlainItem.class, Filters.expr("score IN ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.name LIKE ?", where(CAMEL, PlainItem.class, Filters.expr("name LIKE ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.score BETWEEN ? AND ?",
                        where(CAMEL, PlainItem.class, Filters.expr("score BETWEEN ? AND ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.active = ?", where(CAMEL, PlainItem.class, Filters.expr("active IS ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT @p0)",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT ?", List.of(1))))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.flag ? (SELECT ? + 1) : 0",
                        where(CAMEL, PlainItem.class, Filters.expr("flag ? (SELECT ? + 1) : 0"))));
    }

    @Test
    void keywordBeforeArrayLiteralIsNotReadAsProperty() {
        assertAll(
                () -> assertEquals("SELECT * FROM plain_item c WHERE c.name = ? AND ['a'] = c.tags AND c.x = ? OR -c.bits > 0",
                        where(SNAKE, PlainItem.class, Filters.expr("name = ? AND ['a'] = tags AND x = ? OR -bits > 0"))),
                () -> assertEquals("SELECT * FROM plain_item c WHERE ? OR [1] = c.tags", where(SNAKE, PlainItem.class, Filters.expr("? OR [1] = tags"))),
                () -> assertEquals("SELECT * FROM plain_item c WHERE (c.flag ? c[\"and\"] [0] : c.x) = 1 AND c[\"not\"][0] = 1 AND c.x = c[\"not\"] [0]",
                        where(SNAKE, PlainItem.class, Filters.expr("(flag ? and [0] : x) = 1 AND not[0] = 1 AND x = not [0]"))),
                () -> assertEquals("SELECT * FROM plain_item c WHERE c[\"NOT\"] [1] = c.tags AND c.flag AND NOT ([c.first_name] = c.tags)",
                        where(SNAKE, PlainItem.class, Filters.expr("NOT [1] = tags AND flag AND NOT ([firstName] = tags)"))),
                () -> assertEquals("SELECT * FROM plain_item c WHERE IS_DEFINED(c[\"not\"] [0]) AND [c.x] = c.tags",
                        where(SNAKE, PlainItem.class, Filters.expr("IS_DEFINED(not [0]) AND [x] = tags"))));
    }

    @Test
    void notBeforeEmptyBracketsOrSeveralElementsIsTheKeyword() {
        assertAll(
                () -> assertEquals("SELECT * FROM plain_item c WHERE NOT [1, 2] = c.tags AND c.flag AND not[c.first_name, 'a'] = c.tags",
                        where(SNAKE, PlainItem.class, Filters.expr("NOT [1, 2] = tags AND flag AND not[firstName, 'a'] = tags"))),
                () -> assertEquals("SELECT * FROM plain_item c WHERE NOT [] = c.tags AND (NOT [ ] = c.tags)",
                        where(SNAKE, PlainItem.class, Filters.expr("NOT [] = tags AND (NOT [ ] = tags)"))),
                () -> assertEquals("SELECT VALUE { \"NOT [1, 2] = tags\": NOT [1, 2] = c.TAGS } FROM PLAIN_ITEM c",
                        select(SCREAMING, PlainItem.class, "NOT [1, 2] = tags")),
                // a comma inside the only element does not separate elements
                () -> assertEquals("SELECT * FROM plain_item c WHERE c[\"NOT\"] ['a,b'] = c.tags AND c[\"not\"][f(1, 2)] = 1 AND c[\"NOT\"] [[1, 2]] = c.tags",
                        where(SNAKE, PlainItem.class, Filters.expr("NOT ['a,b'] = tags AND not[f(1, 2)] = 1 AND NOT [[1, 2]] = tags"))));
    }

    @Test
    void likeBeforeArrayLiteralOrSignIsTheOperator() {
        assertAll(
                () -> assertEquals("SELECT * FROM plain_item c WHERE c.id LIKE ['a'][0] AND c.id NOT LIKE [c.first_name][0] AND c.id LIKE -1",
                        where(SNAKE, PlainItem.class, Filters.expr("id LIKE ['a'][0] AND id NOT LIKE [firstName][0] AND id LIKE -1"))),
                () -> assertEquals("SELECT * FROM OPERATOR_ITEM c WHERE c.X LIKE ['a'][0] AND c.lk[0] = 1",
                        where(SCREAMING, OperatorItem.class, Filters.expr("x LIKE ['a'][0] AND like[0] = 1"))),
                // where no operand precedes it, the word is a field
                () -> assertEquals("SELECT * FROM plainItem c WHERE c[\"like\"][0] = 1 AND NOT c[\"like\"] - 1 > 0 AND c.id LIKE c[\"like\"][0]",
                        where(CAMEL, PlainItem.class, Filters.expr("like[0] = 1 AND NOT like - 1 > 0 AND id LIKE like[0]"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE (c.flag ? c[\"like\"][0] : c[\"like\"] - 1) = 1",
                        where(CAMEL, PlainItem.class, Filters.expr("(flag ? like[0] : like - 1) = 1"))));
    }

    @Test
    void isCosmosReservedWordIgnoresCase() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("isCosmosReservedWord", String.class);
        method.setAccessible(true);

        for (final String word : List.of("value", "VALUE", "Value", "vAlUe", "oRdEr", "Select")) {
            assertEquals(Boolean.TRUE, method.invoke(null, word), word);
        }

        for (final String name : List.of("Valu3", "Values", "Vale", "or_der", "Ordér")) {
            assertEquals(Boolean.FALSE, method.invoke(null, name), name);
        }
    }

    // ---- 5. Dollar-prefixed, supplementary code points, and identifier grammar ----

    @Test
    void dollarLeadingPropertyNamesUseBracketAccessor() {
        final List<String> queries = captureConditions(snakeExecutor, Filters.expr("c.$type = 'x'"), Filters.expr("tags[0].$type IS NULL"),
                Filters.expr("name = 'c.$type' AND c.$ = 1"));

        assertAll(() -> assertEquals("SELECT * FROM test_item c WHERE c[\"$type\"] = 'x'", queries.get(0)),
                () -> assertEquals("SELECT * FROM test_item c WHERE IS_NULL(c.tags[0][\"$type\"])", queries.get(1)),
                () -> assertEquals("SELECT * FROM test_item c WHERE c.name = 'c.$type' AND c[\"$\"] = 1", queries.get(2)));
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "SNAKE_CASE", "CAMEL_CASE", "SCREAMING_SNAKE_CASE" }, mode = Mode.INCLUDE)
    void dollarPrefixedTopLevelPropertyIsQualifiedWithBracketAccessor(final NamingPolicy namingPolicy) {
        final String from = namingPolicy == SCREAMING ? "ITEM" : "item";

        assertAll(() -> assertEquals("SELECT * FROM " + from + " c WHERE c[\"$type\"] = @p0", where(namingPolicy, Item.class, Filters.eq("$type", "order"))),
                () -> assertEquals("SELECT * FROM " + from + " c WHERE IS_NULL(c[\"$type\"])", where(namingPolicy, Item.class, Filters.isNull("$type"))),
                () -> assertEquals("SELECT * FROM " + from + " c WHERE c[\"$type\"] IN (@p0, @p1)",
                        where(namingPolicy, Item.class, Filters.in("$type", List.of("a", "b")))),
                () -> assertEquals("SELECT * FROM " + from + " c WHERE c[\"$\"] = 1 OR c[\"$1\"] = 2",
                        where(namingPolicy, Item.class, Filters.expr("$ = 1 OR $1 = 2"))));
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "SNAKE_CASE", "CAMEL_CASE" }, mode = Mode.INCLUDE)
    void notBeforeDollarPrefixedPropertyIsUnaryKeyword(final NamingPolicy namingPolicy) {
        assertAll(
                () -> assertEquals("SELECT * FROM item c WHERE c.active = NOT c[\"$type\"] AND NOT IS_NULL(c[\"$type\"])",
                        where(namingPolicy, Item.class, Filters.expr("active = NOT $type AND $type IS NOT NULL"))),
                () -> assertEquals("SELECT * FROM item c WHERE EXISTS(SELECT value t FROM t IN c.tags WHERE t[\"$type\"] = 1) AND c[\"$x\"] = 2",
                        where(namingPolicy, Item.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t.$type = 1) AND $x = 2"))));
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "CAMEL_CASE", "SNAKE_CASE" }, mode = Mode.INCLUDE)
    void supplementaryCodePointsAreScannedAsOneNameAcrossEveryScannerSite(final NamingPolicy namingPolicy) {
        final String name = "a" + SUPPLEMENTARY_LETTER + "b";

        assertAll(() -> assertEquals("SELECT * FROM item c WHERE c[\"" + name + "\"] = @p0", where(namingPolicy, Item.class, Filters.eq(name, 1))),
                () -> assertEquals("SELECT * FROM item c WHERE IS_NULL(c[\"" + name + "\"])", where(namingPolicy, Item.class, Filters.isNull(name))),
                () -> assertEquals("SELECT * FROM item c WHERE c.x[\"" + name + "\"] = 1", where(namingPolicy, Item.class, Filters.expr("x." + name + " = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE c[\"" + SUPPLEMENTARY_LETTER + "x\"] = 1",
                        where(namingPolicy, Item.class, Filters.expr(SUPPLEMENTARY_LETTER + "x = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.active = NOT c[\"" + SUPPLEMENTARY_LETTER + "x\"]",
                        where(namingPolicy, Item.class, Filters.expr("active = NOT " + SUPPLEMENTARY_LETTER + "x"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.id = '" + name + "'", where(namingPolicy, Item.class, Filters.expr("id = '" + name + "'"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.x[\"𠀀b\"] = 1", where(namingPolicy, Item.class, Filters.expr("x.𠀀b = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE c[\"a𠀀\"][\"b𠀀\"] = 1", where(namingPolicy, Item.class, Filters.expr("a𠀀.b𠀀 = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE c[\"a𠀀as\"] c.b", where(namingPolicy, Item.class, Filters.expr("a𠀀AS b"))),
                () -> assertEquals("SELECT * FROM item c WHERE 2x = 1", where(namingPolicy, Item.class, Filters.expr("2x = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE 𝟎x = 1", where(namingPolicy, Item.class, Filters.expr("𝟎x = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE IS_NULL(c[\"x𠀀and\"])", where(namingPolicy, Item.class, Filters.isNull("x𠀀AND"))),
                () -> assertEquals("SELECT * FROM item c WHERE NOT IS_NULL(c[\"x𠀀not\"])", where(namingPolicy, Item.class, Filters.isNotNull("x𠀀NOT"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.a = 1 AND IS_NULL(NOT𠀀(c.b))",
                        where(namingPolicy, Item.class, Filters.expr("a = 1 AND NOT𠀀(b) IS NULL"))),
                () -> assertEquals("SELECT * FROM item c WHERE order c[\"and𠀀\"] = 1", where(namingPolicy, Item.class, Filters.expr("order AND𠀀 = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE c[\"x𠀀or\"] order", where(namingPolicy, Item.class, Filters.expr("x𠀀OR order"))),
                () -> assertEquals("SELECT * FROM item c WHERE c[\"price𠀀\"] BETWEEN -1 AND 1",
                        where(namingPolicy, Item.class, Filters.expr("price𠀀 BETWEEN -1 AND 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE c[\"x𠀀and\"] BETWEEN -1 AND 1",
                        where(namingPolicy, Item.class, Filters.expr("x𠀀AND BETWEEN -1 AND 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.active = NOT c[\"𠀀x\"]", where(namingPolicy, Item.class, Filters.expr("active = NOT 𠀀x"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.active = NOT c[\"in𠀀\"]", where(namingPolicy, Item.class, Filters.expr("active = NOT in𠀀"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.a IN (SELECT * FROM 𠀀t)",
                        where(namingPolicy, Item.class, Filters.expr("a IN (SELECT * FROM 𠀀t)"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.a IN (SELECT * FROM in𠀀)",
                        where(namingPolicy, Item.class, Filters.expr("a IN (SELECT * FROM in𠀀)"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.a IN (SELECT [] AS 𠀀x)",
                        where(namingPolicy, Item.class, Filters.expr("a IN (SELECT [] AS 𠀀x)"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.a IN (SELECT [] AS x𠀀)",
                        where(namingPolicy, Item.class, Filters.expr("a IN (SELECT [] AS x𠀀)"))),
                () -> assertEquals("SELECT * FROM item c WHERE 𠀀EXISTS(c[\"SELECT\"] * 2) = 1",
                        where(namingPolicy, Item.class, Filters.expr("𠀀EXISTS(SELECT * 2) = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE udf.𠀀f(c.x) = 1", where(namingPolicy, Item.class, Filters.expr("udf.𠀀f(x) = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE udf.f𠀀(c.x) = 1", where(namingPolicy, Item.class, Filters.expr("udf.f𠀀(x) = 1"))));
    }

    @Test
    void emptyNameIsNotPlainCosmosIdentifier() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("isPlainCosmosIdentifier", String.class);
        method.setAccessible(true);

        assertEquals(Boolean.FALSE, method.invoke(null, ""));
    }

    @Test
    void syntaxHelpersCoverCommentWhitespaceSurrogateAndAliasBoundaryPaths() throws Exception {
        // skipCosmosWhitespaceAndComments: line comment, block comment, non-comment '-' and '/', trailing '-' and '/'
        final Method skipComments = method("skipCosmosWhitespaceAndComments", String.class, int.class);
        assertAll(() -> assertEquals(10, skipComments.invoke(null, "  -- hi\n  x", 0)), () -> assertEquals(11, skipComments.invoke(null, "  /* hi */ x", 0)),
                () -> assertEquals(2, skipComments.invoke(null, "  -x", 0)), () -> assertEquals(2, skipComments.invoke(null, "  /x", 0)),
                () -> assertEquals(1, skipComments.invoke(null, " -", 0)), () -> assertEquals(1, skipComments.invoke(null, " /", 0)));

        // escapeCosmosReservedPropertyNames: '.' at start/end, space before '.' with no target, space after '.' with no name
        final Method escapeReserved = method("escapeCosmosReservedPropertyNames", SP.class);
        assertAll(
                () -> assertEquals(".5 + 1. +  .value + c. ",
                        ((SP) escapeReserved.invoke(null, new SP(".5 + 1. +  .value + c. ", ImmutableList.empty()))).query()),
                () -> assertEquals(" .value", ((SP) escapeReserved.invoke(null, new SP(" .value", ImmutableList.empty()))).query()),
                () -> assertEquals("x[\"value\"]", ((SP) escapeReserved.invoke(null, new SP("x . value", ImmutableList.empty()))).query()),
                () -> assertEquals("c[\"order\"][\"value\"]", ((SP) escapeReserved.invoke(null, new SP("c.order . value", ImmutableList.empty()))).query()));

        // isCosmosMemberAccessTarget: tokenStart == 0, beforeToken == 0, beforeToken > 0 with '.'
        final Method isTarget = method("isCosmosMemberAccessTarget", CharSequence.class, int.class, boolean.class);
        assertAll(() -> assertEquals(true, isTarget.invoke(null, "x", 0, true)), () -> assertEquals(true, isTarget.invoke(null, "ab", 1, true)),
                () -> assertEquals(true, isTarget.invoke(null, ".order", 5, true)), () -> assertEquals(false, isTarget.invoke(null, "where", 4, true)));

        // closesCosmosQuotes: trailing backslash inside quote and escaped quote
        final Method closesQuotes = method("closesCosmosQuotes", String.class);
        assertAll(() -> assertEquals(false, closesQuotes.invoke(null, "'abc\\")), () -> assertEquals(true, closesQuotes.invoke(null, "\"a\\\"b\"")),
                () -> assertEquals(true, closesQuotes.invoke(null, "'a''b'")));

        // codePointAround: valid surrogate pair (low surrogate), unpaired low surrogate at index 0 and after non-high char
        final Method codePoint = method("codePointAround", CharSequence.class, int.class);
        final String pair = SUPPLEMENTARY_LETTER;
        assertAll(() -> assertEquals(pair.codePointAt(0), codePoint.invoke(null, pair, 1)),
                () -> assertEquals((int) pair.charAt(1), codePoint.invoke(null, String.valueOf(pair.charAt(1)), 0)),
                () -> assertEquals((int) pair.charAt(1), codePoint.invoke(null, "a" + pair.charAt(1), 1)));

        // startsCosmosIsTest, cosmosIsTest, appendCosmosIsComparison, toCosmosConditionSyntax, removeQualifiedAliases
        final Method startsIs = method("startsCosmosIsTest", String.class, int.class);
        assertAll(() -> assertEquals(true, startsIs.invoke(null, "IS NULL", 0)), () -> assertEquals(true, startsIs.invoke(null, "is null", 0)),
                () -> assertEquals(false, startsIs.invoke(null, "c.is null", 2)), () -> assertEquals(false, startsIs.invoke(null, "this null", 2)));

        final Method isTest = method("cosmosIsTest", String.class, int.class);
        assertAll(() -> assertEquals(null, isTest.invoke(null, "x IS", 2)), () -> assertEquals(null, isTest.invoke(null, "x IS ??", 2)),
                () -> assertTrue(isTest.invoke(null, "x IS NOT ?", 2) != null), () -> assertEquals(null, isTest.invoke(null, "is ? 1 : 0", 0)));

        final Method condSyntax = method("toCosmosConditionSyntax", SP.class, NamingPolicy.class);
        assertAll(() -> assertEquals("x IS NULL", ((SP) condSyntax.invoke(null, new SP("x IS NULL", ImmutableList.empty()), CAMEL)).query()),
                () -> assertEquals("SELECT TOP ? IS_NULL((x))",
                        ((SP) condSyntax.invoke(null, new SP("SELECT TOP ?(x) IS NULL", ImmutableList.empty()), CAMEL)).query()),
                () -> assertEquals("flag ?IS_NULL((x)) : false",
                        ((SP) condSyntax.invoke(null, new SP("flag ?(x) IS NULL : false", ImmutableList.empty()), CAMEL)).query()),
                () -> assertEquals(" = true", ((SP) condSyntax.invoke(null, new SP("IS TRUE", ImmutableList.empty()), CAMEL)).query()),
                () -> assertEquals("(x = true)", ((SP) condSyntax.invoke(null, new SP("(x IS TRUE)", ImmutableList.empty()), CAMEL)).query()),
                () -> assertEquals("NOT (x = true)", ((SP) condSyntax.invoke(null, new SP("NOT x IS TRUE", ImmutableList.empty()), CAMEL)).query()),
                () -> assertEquals("c.not x = true", ((SP) condSyntax.invoke(null, new SP("c.not x IS TRUE", ImmutableList.empty()), CAMEL)).query()),
                () -> assertEquals("anot x = true", ((SP) condSyntax.invoke(null, new SP("anot x IS TRUE", ImmutableList.empty()), CAMEL)).query()));

        final Method removeAliases = method("removeQualifiedAliases", String.class);
        assertAll(() -> assertEquals("AS x", removeAliases.invoke(null, "AS c.x")),
                () -> assertEquals("AS x, AS y", removeAliases.invoke(null, "as c.x, As c.y")),
                () -> assertEquals("aS c.x", removeAliases.invoke(null, "aS c.x").equals("AS x") ? "aS c.x" : "unexpected"),
                () -> assertEquals("a", removeAliases.invoke(null, "a")), () -> assertEquals("as", removeAliases.invoke(null, "as")),
                () -> assertEquals("as1", removeAliases.invoke(null, "as1")), () -> assertEquals("c.as c.x", removeAliases.invoke(null, "c.as c.x")));
    }

    @Test
    void qualificationSubqueryTernaryAndBoundaryHelpersCoverAllBranchCombinations() throws Exception {
        final Method qualify = method("qualifyCosmosIdentifiers", String.class, int.class, NamingPolicy.class);
        assertAll(
                // Spaced member access with c, non-c, end-of-string, non-dot, non-name, non-member target
                () -> assertEquals("c.x . c", qualify.invoke(null, "x . c", 0, CAMEL)),
                () -> assertEquals("c.x . c+1", qualify.invoke(null, "x . c+1", 0, CAMEL)),
                () -> assertEquals("c.x . c.1", qualify.invoke(null, "x . c.1", 0, CAMEL)),
                () -> assertEquals("1 . c.x", qualify.invoke(null, "1 . c.x", 0, CAMEL)),
                // Object-literal key prefix stripping: with ':', without ':', at end, with non-name after '.'
                () -> assertEquals("{a: 1}", qualify.invoke(null, "{c.a: 1}", 0, CAMEL)),
                () -> assertEquals("{c.a + 1}", qualify.invoke(null, "{c.a + 1}", 0, CAMEL)),
                () -> assertEquals("{c.a", qualify.invoke(null, "{c.a", 0, CAMEL)), () -> assertEquals("{c.1: 1}", qualify.invoke(null, "{c.1: 1}", 0, CAMEL)),
                () -> assertEquals("{c.c", qualify.invoke(null, "{c", 0, CAMEL)),
                () -> assertEquals("c.SELECT + 1", qualify.invoke(null, "SELECT + 1", 0, CAMEL)),
                () -> assertEquals("c.x = null c.y", qualify.invoke(null, "x = NULL y", 0, CAMEL)),
                () -> assertEquals("c.x = c.NOT ? 1 : 2", qualify.invoke(null, "x = NOT ? 1 : 2", 0, CAMEL)),
                () -> assertEquals("c.flag ? NOT BETWEEN 1 AND 2 : 0", qualify.invoke(null, "flag ? NOT BETWEEN 1 AND 2 : 0", 0, CAMEL)),
                () -> assertEquals("c.a BETWEEN 1 AND 2", qualify.invoke(null, "a BETWEEN 1 AND 2", 0, CAMEL)),
                // Dollar prefix, SCREAMING alias before spaced dot vs end-of-string vs glued dot
                () -> assertEquals("c.$ a", qualify.invoke(null, "$ a", 0, CAMEL)),
                () -> assertEquals("c . VALUE", qualify.invoke(null, "C . VALUE", 0, SCREAMING)),
                () -> assertEquals("c. VALUE", qualify.invoke(null, "C. VALUE", 0, SCREAMING)),
                () -> assertEquals("c.C.", qualify.invoke(null, "C.", 0, SCREAMING)),
                () -> assertEquals("c.C.VALUE", qualify.invoke(null, "C.VALUE", 0, SCREAMING)),
                // Nested SELECT inside subquery keeps subqueryParenthesisDepth > 0
                () -> assertEquals("(SELECT (SELECT 1))", qualify.invoke(null, "(SELECT (SELECT 1))", 0, CAMEL)),
                // Keyword followed by WITHIN and NOT IN
                () -> assertEquals("c.order WITHIN c.area AND c.order NOT IN (1)", qualify.invoke(null, "order WITHIN area AND order NOT IN (1)", 0, CAMEL)),
                // Object key named like keyword after '{' and ',' (endsTernaryTrueBranch false) and keyword at end of text
                () -> assertEquals("{order: 1, group: 2}", qualify.invoke(null, "{order: 1, group: 2}", 0, CAMEL)),
                () -> assertEquals("c.x = null", qualify.invoke(null, "x = null", 0, CAMEL)),
                // Complete operand checks: ), ], }, ', ", leading ? at conditionStart, ??, ternary ?, @not, c.not, NOT BETWEEN
                () -> assertEquals("(1) AND [1] AND {a: 1} AND 'a' AND \"b\" AND ? AND c.x",
                        qualify.invoke(null, "(1) AND [1] AND {a: 1} AND 'a' AND \"b\" AND ? AND x", 0, CAMEL)),
                () -> assertEquals("? AND c.x", qualify.invoke(null, "? AND x", 0, CAMEL)),
                () -> assertEquals("c.a ?? c.and", qualify.invoke(null, "a ?? and", 0, CAMEL)),
                () -> assertEquals("c.flag ? c.and : c.x", qualify.invoke(null, "flag ? and : x", 0, CAMEL)),
                () -> assertEquals("@not AND c.x AND c.not AND c.y", qualify.invoke(null, "@not AND x AND c.not AND y", 0, CAMEL)),
                () -> assertEquals("NOT c.between", qualify.invoke(null, "NOT between", 0, CAMEL)),
                () -> assertEquals("c.not BETWEEN 1 AND 2", qualify.invoke(null, "c.not BETWEEN 1 AND 2", 0, CAMEL)),
                () -> assertEquals("@not BETWEEN 1 AND 2", qualify.invoke(null, "@not BETWEEN 1 AND 2", 0, CAMEL)),
                () -> assertEquals("c.anot BETWEEN 1 AND 2", qualify.invoke(null, "anot BETWEEN 1 AND 2", 0, CAMEL)),
                // NOT followed by trailing ? and ??
                () -> assertEquals("c.active = NOT ?", qualify.invoke(null, "active = NOT ?", 0, CAMEL)),
                () -> assertEquals("c.x = c.not ?? 1", qualify.invoke(null, "x = not ?? 1", 0, CAMEL)),
                // udf. edge cases
                () -> assertEquals("c.udf.", qualify.invoke(null, "udf.", 0, CAMEL)),
                () -> assertEquals("c.udf.1()", qualify.invoke(null, "udf.1()", 0, CAMEL)),
                () -> assertEquals("c.udf.fn", qualify.invoke(null, "udf.fn", 0, CAMEL)),
                () -> assertEquals("c.udf.fn + 1", qualify.invoke(null, "udf.fn + 1", 0, CAMEL)));

        // Helper methods: isSpacedCosmosMemberAccess, isQualifiedCosmosName, isCosmosExistsSubquery
        final Method isSpaced = method("isSpacedCosmosMemberAccess", CharSequence.class, int.class, int.class);
        assertEquals(false, isSpaced.invoke(null, " .x", 1, 1));
        final Method isQual = method("isQualifiedCosmosName", CharSequence.class, int.class);
        assertAll(() -> assertEquals(false, isQual.invoke(null, "   x", 3)), () -> assertEquals(true, isQual.invoke(null, "@x", 1)),
                () -> assertEquals(true, isQual.invoke(null, "a . x", 4)), () -> assertEquals(false, isQual.invoke(null, "1 . x", 4)));
        final Method isExists = method("isCosmosExistsSubquery", String.class, int.class, int.class);
        assertAll(() -> assertEquals(true, isExists.invoke(null, "EXISTS(SELECT 1)", 6, 0)),
                () -> assertEquals(false, isExists.invoke(null, "c.EXISTS(SELECT 1)", 8, 0)));

        // FROM-less scalar subqueries & hasCosmosSubqueryFromClause
        final Method fromLess = method("isCosmosFromLessScalarSubquery", String.class, int.class, String.class, NamingPolicy.class);
        assertAll(() -> assertEquals(false, fromLess.invoke(null, "(SELECT[1])", 7, "SELECT", CAMEL)),
                () -> assertEquals(false, fromLess.invoke(null, "(SELECT-1)", 7, "SELECT", CAMEL)),
                () -> assertEquals(false, fromLess.invoke(null, "(SELECT+1)", 7, "SELECT", CAMEL)),
                () -> assertEquals(false, fromLess.invoke(null, "(SELECT [ ", 7, "SELECT", CAMEL)),
                () -> assertEquals(false, fromLess.invoke(null, "(SELECT [1", 7, "SELECT", CAMEL)),
                () -> assertEquals(false, fromLess.invoke(null, "(SELECT [1]", 7, "SELECT", CAMEL)),
                () -> assertEquals(false, fromLess.invoke(null, "(SELECT [1] AS ", 7, "SELECT", CAMEL)),
                () -> assertEquals(false, fromLess.invoke(null, "(SELECT [1] AS 1)", 7, "SELECT", CAMEL)),
                () -> assertEquals(false, fromLess.invoke(null, "(SELECT [1] AS a + 1)", 7, "SELECT", CAMEL)),
                () -> assertEquals(false, fromLess.invoke(null, "(SELECT [1] AS a", 7, "SELECT", CAMEL)),
                () -> assertEquals(false, fromLess.invoke(null, "(SELECT [1] AS)", 7, "SELECT", CAMEL)));

        final Method hasFrom = method("hasCosmosSubqueryFromClause", String.class, int.class);
        assertAll(() -> assertEquals(false, hasFrom.invoke(null, "(SELECT \"FROM x\")", 7)),
                () -> assertEquals(false, hasFrom.invoke(null, "(SELECT*FROM t)", 7)), () -> assertEquals(false, hasFrom.invoke(null, "(SELECT 1 FROM", 7)),
                () -> assertEquals(false, hasFrom.invoke(null, "(SELECT 1 FROM[", 7)), () -> assertEquals(true, hasFrom.invoke(null, "(SELECT 1 FROM [", 7)),
                () -> assertEquals(false, hasFrom.invoke(null, "(SELECT 1 FROM [1])", 7)),
                () -> assertEquals(false, hasFrom.invoke(null, "(SELECT 1 FROM ['a'])", 7)),
                () -> assertEquals(false, hasFrom.invoke(null, "(SELECT 1 FROM [\"a\"])", 7)),
                () -> assertEquals(false, hasFrom.invoke(null, "(SELECT 1 FROM [-1])", 7)),
                () -> assertEquals(false, hasFrom.invoke(null, "(SELECT 1 FROM [+1])", 7)),
                () -> assertEquals(true, hasFrom.invoke(null, "(SELECT 1 FROM [a])", 7)), () -> assertEquals(false, hasFrom.invoke(null, "FROM t", 0)),
                () -> assertEquals(true, hasFrom.invoke(null, "(SELECT 1 FROM [-a])", 7)),
                () -> assertEquals(true, hasFrom.invoke(null, "(SELECT 1 FROM [-", 7)),
                () -> assertEquals(true, hasFrom.invoke(null, "(SELECT 1 FROM (SELECT 1))", 7)),
                () -> assertEquals(true, hasFrom.invoke(null, "(SELECT 1 FROM 'a')", 7)),
                () -> assertEquals(true, hasFrom.invoke(null, "(SELECT 1 FROM \"a\")", 7)),
                () -> assertEquals(true, hasFrom.invoke(null, "(SELECT 1 FROM @p)", 7)),
                () -> assertEquals(false, hasFrom.invoke(null, "(SELECT 1 FROM 1)", 7)));

        // hasMatchingTernaryColon & startsCosmosNegatedOperand edges: trailing ?, ?:, double-quoted colon, coalesce ??
        final Method hasColon = method("hasMatchingTernaryColon", String.class, int.class);
        assertAll(() -> assertEquals(false, hasColon.invoke(null, "a ?", 2)), () -> assertEquals(false, hasColon.invoke(null, "a ? : b", 2)),
                () -> assertEquals(true, hasColon.invoke(null, "a ? \":\" : b", 2)));
        final Method startsNeg = method("startsCosmosNegatedOperand", String.class, int.class);
        assertEquals(false, startsNeg.invoke(null, "??", 0));

        // findCosmosPropertyStart, endsWithCosmosSelectClauseStart, isAsciiInteger, followsTernaryCondition, endsWithOperandBoundary, findTopLevelToken
        final Method propStart = method("findCosmosPropertyStart", StringBuilder.class);
        assertAll(() -> assertEquals(3, propStart.invoke(null, new StringBuilder("'x'"))),
                () -> assertEquals(6, propStart.invoke(null, new StringBuilder("\"a\\\"b\""))),
                () -> assertEquals(6, propStart.invoke(null, new StringBuilder("x << 1"))),
                () -> assertEquals(7, propStart.invoke(null, new StringBuilder("x >>> 1"))),
                () -> assertEquals(6, propStart.invoke(null, new StringBuilder("WHERE x << 1"))),
                () -> assertEquals(6, propStart.invoke(null, new StringBuilder("WHERE x >>> 1"))),
                () -> assertEquals(2, propStart.invoke(null, new StringBuilder("<<"))),
                () -> assertEquals(3, propStart.invoke(null, new StringBuilder("a, x"))),
                () -> assertEquals(3, propStart.invoke(null, new StringBuilder("a: x"))),
                () -> assertEquals(4, propStart.invoke(null, new StringBuilder("a = x"))),
                () -> assertEquals(4, propStart.invoke(null, new StringBuilder("a ! x"))),
                () -> assertEquals(5, propStart.invoke(null, new StringBuilder("a != x"))),
                () -> assertEquals(2, propStart.invoke(null, new StringBuilder("< x"))),
                () -> assertEquals(2, propStart.invoke(null, new StringBuilder("> x"))),
                () -> assertEquals(26, propStart.invoke(null, new StringBuilder("f(a, b: 1 = 2 ! 3 < 4 > 5)"))),
                () -> assertEquals(8, propStart.invoke(null, new StringBuilder("a[b = 1]"))),
                () -> assertEquals(6, propStart.invoke(null, new StringBuilder("{a: 1}"))),
                () -> assertEquals(9, propStart.invoke(null, new StringBuilder("ORDER BY x"))),
                () -> assertEquals(9, propStart.invoke(null, new StringBuilder("GROUP BY x"))),
                () -> assertEquals(4, propStart.invoke(null, new StringBuilder("BY x"))),
                () -> assertEquals(8, propStart.invoke(null, new StringBuilder("FOO BY x"))),
                () -> assertEquals(6, propStart.invoke(null, new StringBuilder("WHERE x"))),
                () -> assertEquals(2, propStart.invoke(null, new StringBuilder("? "))));

        final Method selectClauseStart = method("endsWithCosmosSelectClauseStart", CharSequence.class, int.class);
        assertAll(() -> assertEquals(false, selectClauseStart.invoke(null, "SELECT VALUE??x", 12)),
                () -> assertEquals(false, selectClauseStart.invoke(null, "SELECT VALUE", 12)),
                () -> assertEquals(true, selectClauseStart.invoke(null, "SELECT VALUE?x", 12)),
                () -> assertEquals(false, selectClauseStart.invoke(null, "?", 1)), () -> assertEquals(false, selectClauseStart.invoke(null, "a??", 3)),
                () -> assertEquals(false, selectClauseStart.invoke(null, "SELECT TOP 1 TOP 2 ", 19)),
                () -> assertEquals(false, selectClauseStart.invoke(null, "SELECT VALUE VALUE ", 19)),
                () -> assertEquals(false, selectClauseStart.invoke(null, "SELECT DISTINCT DISTINCT ", 25)),
                () -> assertEquals(false, selectClauseStart.invoke(null, "   ", 3)),
                () -> assertEquals(true, selectClauseStart.invoke(null, "SELECT TOP ? DISTINCT VALUE ", 28)));

        final Method isAsciiInt = method("isAsciiInteger", String.class);
        assertAll(() -> assertEquals(false, isAsciiInt.invoke(null, "")), () -> assertEquals(true, isAsciiInt.invoke(null, "42")),
                () -> assertEquals(false, isAsciiInt.invoke(null, "4a")));

        final Method followsTernary = method("followsTernaryCondition", CharSequence.class, int.class);
        assertAll(() -> assertEquals(false, followsTernary.invoke(null, "flag ? ? : b", 7)),
                () -> assertEquals(true, followsTernary.invoke(null, "flag ? ? ? : b", 9)),
                () -> assertEquals(true, followsTernary.invoke(null, "a ?? ? ? : b", 7)),
                () -> assertEquals(true, followsTernary.invoke(null, "a ??? ? : b", 6)),
                () -> assertEquals(false, followsTernary.invoke(null, "a ??? ? ? : b", 8)),
                () -> assertEquals(true, followsTernary.invoke(null, "a ?? ? ? b : c", 7)),
                () -> assertEquals(false, followsTernary.invoke(null, "a ?? ? b : c", 5)),
                () -> assertEquals(true, followsTernary.invoke(null, "(1) ? 2 : 3", 4)),
                () -> assertEquals(true, followsTernary.invoke(null, "[1] ? 2 : 3", 4)),
                () -> assertEquals(true, followsTernary.invoke(null, "{a:1} ? 2 : 3", 6)),
                () -> assertEquals(true, followsTernary.invoke(null, "'a' ? 2 : 3", 4)),
                () -> assertEquals(true, followsTernary.invoke(null, "\"a\" ? 2 : 3", 4)),
                () -> assertEquals(true, followsTernary.invoke(null, "x ? 2 : 3", 2)), () -> assertEquals(false, followsTernary.invoke(null, "x IS ? : 1", 5)),
                () -> assertEquals(true, followsTernary.invoke(null, "x IS IS ? : 1", 8)),
                () -> assertEquals(true, followsTernary.invoke(null, "is ? 1 : 0", 3)));

        final Method findToken = method("findTopLevelToken", String.class, int.class, int.class, String.class, boolean.class);
        assertEquals(6, findToken.invoke(null, ")]} a , b", 0, 9, ",", false));
    }

    @Test
    void projectionRewritingAndJsonEscapingRejectMalformedInputs() throws Exception {
        final Method toProj = method("toCosmosProjection", SP.class, Collection.class, List.class, NamingPolicy.class);
        // Invalid SELECT/FROM structure
        assertThrows(InvocationTargetException.class, () -> toProj.invoke(null, new SP("VALUES (1)", ImmutableList.empty()), List.of("a"), null, CAMEL));
        assertThrows(InvocationTargetException.class, () -> toProj.invoke(null, new SP("SELECT a", ImmutableList.empty()), List.of("a"), null, CAMEL));
        // Comma without following space and comma at end
        final SP compact = (SP) toProj.invoke(null, new SP("SELECT a,b FROM t c", ImmutableList.empty()), List.of("a", "b"), null, CAMEL);
        assertEquals("SELECT VALUE { \"a\": c.a, \"b\": c.b } FROM t c", compact.query());
        assertThrows(InvocationTargetException.class,
                () -> toProj.invoke(null, new SP("SELECT a, FROM t c", ImmutableList.empty()), List.of("a", "b"), null, CAMEL));
        // Empty select item, wildcard with extra text, malformed alias variants
        assertThrows(InvocationTargetException.class, () -> toProj.invoke(null, new SP("SELECT  FROM t c", ImmutableList.empty()), List.of("a"), null, CAMEL));
        assertThrows(InvocationTargetException.class,
                () -> toProj.invoke(null, new SP("SELECT * x FROM t c", ImmutableList.empty()), List.of("a"), null, CAMEL));
        assertThrows(InvocationTargetException.class,
                () -> toProj.invoke(null, new SP("SELECT  AS \"a\" FROM t c", ImmutableList.empty()), List.of("a"), null, CAMEL));
        assertThrows(InvocationTargetException.class,
                () -> toProj.invoke(null, new SP("SELECT a AS \" FROM t c", ImmutableList.empty()), List.of("a"), null, CAMEL));
        assertThrows(InvocationTargetException.class,
                () -> toProj.invoke(null, new SP("SELECT a AS x FROM t c", ImmutableList.empty()), List.of("a"), null, CAMEL));
        assertThrows(InvocationTargetException.class,
                () -> toProj.invoke(null, new SP("SELECT a AS \"x\" y FROM t c", ImmutableList.empty()), List.of("a"), null, CAMEL));
        assertThrows(InvocationTargetException.class,
                () -> toProj.invoke(null, new SP("SELECT a AS \"x\" \"y\" FROM t c", ImmutableList.empty()), List.of("a"), null, CAMEL));
        assertThrows(InvocationTargetException.class,
                () -> toProj.invoke(null, new SP("SELECT c.* AS \"all\" FROM t c", ImmutableList.empty()), List.of("c.*"), null, CAMEL));

        // isWildcardProjectionExpression edges
        final Method isWildExpr = method("isWildcardProjectionExpression", String.class, int.class, int.class);
        assertAll(() -> assertEquals(false, isWildExpr.invoke(null, "   ", 0, 3)), () -> assertEquals(true, isWildExpr.invoke(null, " * ", 0, 3)),
                () -> assertEquals(true, isWildExpr.invoke(null, ".*", 0, 2)), () -> assertEquals(false, isWildExpr.invoke(null, "a *", 0, 3)));

        // appendCosmosJsonStringContent with unescapeDoubledQuotes == true for single trailing quote and non-doubled quote
        final Method appendJson = method("appendCosmosJsonStringContent", StringBuilder.class, String.class, int.class, int.class, boolean.class);
        final StringBuilder sb = new StringBuilder();
        appendJson.invoke(null, sb, "a\"\"b\"c\"", 0, 7, true);
        assertEquals("a\\\"b\\\"c\\\"", sb.toString());

        // opensSqlQuotedAlias & isSingleSqlQuotedIdentifier edges
        final Method opensAlias = method("opensSqlQuotedAlias", String.class, int.class);
        assertAll(() -> assertEquals(false, opensAlias.invoke(null, "\"a\"", 0)), () -> assertEquals(false, opensAlias.invoke(null, "xxxx'a'", 4)),
                () -> assertEquals(false, opensAlias.invoke(null, "xxxx\"a\"", 4)), () -> assertEquals(true, opensAlias.invoke(null, " AS \"a\"", 4)));

        final Method isSingleQuoted = method("isSingleSqlQuotedIdentifier", String.class, int.class, int.class);
        assertAll(() -> assertEquals(true, isSingleQuoted.invoke(null, "\"a\"\"b\"", 0, 6)),
                () -> assertEquals(false, isSingleQuoted.invoke(null, "\"a\"b\"", 0, 5)),
                () -> assertEquals(false, isSingleQuoted.invoke(null, "\"a\"\"", 0, 4)));
    }

    private static Method method(final String name, final Class<?>... signature) throws ReflectiveOperationException {
        final Method m = CosmosContainerExecutor.class.getDeclaredMethod(name, signature);
        m.setAccessible(true);
        return m;
    }

    // ---- Helpers and fixtures ----

    private static Stream<Arguments> nullPredicates() {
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

    private void assertNaNRejected(final Condition condition, final String clause) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> camelExecutor.streamItems(condition, PlainItem.class));
        assertEquals("Cosmos DB for NoSQL has no '" + clause + "' test (from Filters.isNaN, isNotNaN, isInfinite or isNotInfinite): a JSON number is"
                + " never NaN or infinite. To test whether a value is a number, use Filters.expr(\"IS_NUMBER(x)\") instead", e.getMessage());
    }

    private void assertSubQuery(final String whereClause, final List<?> parameters, final String expectedWhere) {
        assertQuery(CAMEL, PlainItem.class, null, Filters.exists(Filters.subQuery(SUB_QUERY + whereClause, parameters)),
                "SELECT * FROM plainItem c WHERE EXISTS (" + SUB_QUERY + expectedWhere + ")", parameters);
    }

    private List<String> captureConditions(final CosmosContainerExecutor executor, final Condition... conditions) {
        final List<String> result = new java.util.ArrayList<>(conditions.length);
        for (final Condition condition : conditions) {
            executor.streamItems(condition, TestItem.class).toList();
            result.add(query.getValue().getQueryText());
        }
        return result;
    }

    private String where(final NamingPolicy policy, final Class<?> type, final Condition condition) {
        return queryText(policy, type, null, condition);
    }

    private String select(final NamingPolicy policy, final Class<?> type, final String... selectPropNames) {
        return queryText(policy, type, List.of(selectPropNames), null);
    }

    private String queryText(final NamingPolicy policy, final Class<?> type, final Collection<String> selectPropNames, final Condition condition) {
        new CosmosContainerExecutor(container, policy).streamItems(selectPropNames, condition, type).toList();
        return query.getValue().getQueryText();
    }

    private void assertQuery(final NamingPolicy policy, final Class<?> type, final List<String> selectPropNames, final Condition condition,
            final String expectedQuery, final List<?> expectedParameters) {
        new CosmosContainerExecutor(container, policy).streamItems(selectPropNames, condition, type).toList();
        final SqlQuerySpec spec = query.getValue();
        assertEquals(expectedQuery, spec.getQueryText());
        assertEquals(expectedParameters, parameterValues());
    }

    private List<Object> parameterValues() {
        return query.getValue().getParameters().stream().map(p -> p.getValue(Object.class)).toList();
    }

    public static class TestItem {
        public String id;
        public String name;
    }

    public static class Item {
        public String id;
        public boolean active;
        public List<String> tags;
    }

    public static class PlainItem {
        public String id;
        public String name;
        public String firstName;
        public boolean active;
        public boolean flag;
        public int score;
        public int bits;
        public int x;
        public int y;
        public List<String> tags;
        public Map<String, Object> meta;
    }

    public static class TernaryItem {
        public String id;
        public String name;
        public int score;
    }

    public static class HyphenItem {
        public String id;
        @Column("unit-price")
        public double cost;
    }

    public static class ClauseWordItem {
        public String id;
        public String name;
        public String from;
        @Column("created_on")
        public String date;
    }

    public static class OperandItem {
        public String id;
        public String x;
        public String between;
        public String value;
        @Column("created_on")
        public String date;
    }

    @Test
    void aKeywordNamedOperandAfterNotBetweenIsMapped() {
        assertEquals("SELECT * FROM OPERAND_ITEM c WHERE c.X NOT BETWEEN c.created_on AND c[\"VALUE\"]",
                where(SCREAMING, OperandItem.class, Filters.expr("x NOT BETWEEN date AND value")));
    }

    public static class OperatorItem {
        public String id;
        public String x;
        @Column("lk")
        public String like;
        public String between;
        public List<String> tags;
    }

    public static class LiteralItem {
        public String id;
        public String name;
        public boolean flag;
        public int bits;
        public String x;
        public Map<String, Object> meta;
        public List<String> tags;
    }

    public static class UndefinedItem {
        public String id;
        public String undefined;
    }

    public static class KeywordItem {
        public String id;
        @Column("not_value")
        public String not;
        private boolean value;

        public boolean getTrue() {
            return value;
        }

        public void setTrue(final boolean value) {
            this.value = value;
        }
    }

    public static class NotItem {
        public String id;
        public boolean flag;
        public int bits;
        public List<String> tags;
        public int not;
    }

    public static class B {
        public String id;
        public Boolean x;
        public Integer a;
    }

    public static class ReservedWordItem {
        public String id;
        public int value;
        public String desc;
        public String label;
    }

    public static class QuotedColumnItem {
        @Column("c[\"ship WHERE available\"]")
        public String whereNote;
        @Column("c[\"ship FROM store\"]")
        public String fromStore;
        @Column("c[\"last, first\"]")
        public String fullName;
        @Column("c[\"a AS b\"]")
        public String asProp;
        public int score;
    }

    public static class DashItem {
        public String id;
        public String name;
        @Column("first-name")
        public String fn;
    }

    public static class ControlColumnItem {
        public String id;
        @Column("a\tb")
        public String tabbed;
        @Column("x\ny\u0001z")
        public String lined;
    }

    public record Aliases(@Column(name = "label") String id, @Column(name = "id") String label, @ReadOnly @Column(name = "UPC") Long legacy,
            @Column(name = "upc") String code) {
    }

    public static class Order {
        public String id;
    }

    public static class Value {
        public String id;
    }

    @Table("sales.orders")
    public static class DottedTableItem {
        public String id;
    }

    @Table("my-orders")
    public static class DashedTableItem {
        public String id;
    }

    @Table("sales orders")
    public static class SpacedTableItem {
        public String id;
    }

    @Table("orders(1)")
    public static class CallTableItem {
        public String id;
    }

    @Table("(orders)")
    public static class ParenTableItem {
        public String id;
    }

    @Table("my WHERE table")
    public static class WhereTableItem {
        public String id;
        public boolean active;
    }

    @Table("sales (v2")
    public static class UnbalancedParenTableItem {
        public String id;
        public boolean active;
    }

    @Table("IS NAN")
    public static class IsNanTableItem {
        public String id;
    }

    @Table("order")
    public static class ReservedTableItem {
        public String id;
    }

    @Table("valid_items")
    public static class ValidTableItem {
        public String id;
    }

    @Table("(SELECT VALUE t FROM t IN c.tags)")
    public static class SubqueryTableItem {
        public String id;
    }

    @Table("( select VALUE t FROM t IN c.tags)")
    public static class SpacedSubqueryTableItem {
        public String id;
    }

    @Table("(SELECT VALUE t FROM t IN c.items WHERE t.kind = 'x')")
    public static class QuotedSubqueryItem {
        public String id;
    }

    @Table("(SELECT VALUE t FROM t IN c.items WHERE t.kind = ')' OR t.kind = \"a'b\")")
    public static class ParenInLiteralSubqueryItem {
        public String id;
    }

    @Table("o'neil")
    public static class QuoteTableItem {
        public String id;
    }

    @Table("(SELECT VALUE t FROM t IN c.items WHERE t.kind = 'x)")
    public static class UnclosedLiteralSubqueryItem {
        public String id;
    }
}
