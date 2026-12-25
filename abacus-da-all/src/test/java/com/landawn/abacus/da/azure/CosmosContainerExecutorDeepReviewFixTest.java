package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.CosmosItemResponse;
import com.azure.cosmos.models.PartitionKey;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.da.QueryBuilderLeakAssertions;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Unit tests for the Azure Cosmos DB deep-review fixes (F1-F14) in {@link CosmosContainerExecutor}.
 */
public class CosmosContainerExecutorDeepReviewFixTest extends MockitoTestBase {

    private static final NamingPolicy CAMEL = NamingPolicy.CAMEL_CASE;
    private static final NamingPolicy SNAKE = NamingPolicy.SNAKE_CASE;
    private static final NamingPolicy SCREAMING = NamingPolicy.SCREAMING_SNAKE_CASE;

    @Mock
    private CosmosContainer container;

    private ArgumentCaptor<SqlQuerySpec> query;

    @BeforeEach
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void setUp() {
        final CosmosPagedIterable<Object> rows = mock(CosmosPagedIterable.class);
        query = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(rows.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        when(container.queryItems(query.capture(), any(), any())).thenReturn(rows);
    }

    // ---- F2: keyword property qualification in ternary conditions and compound true-branches ----

    @Test
    public void testKeywordPropertiesInTernaryConditionAndCompoundTrueBranch() {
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
                // Bound parameter alongside "(on ? 1 : 0) = 1" must not count '?' after c.on as a placeholder
                () -> {
                    final String sql = where(CAMEL, PlainItem.class, Filters.and(Filters.eq("id", "1"), Filters.expr("(on ? 1 : 0) = 1")));
                    assertEquals("SELECT * FROM plainItem c WHERE (c.id = @p0) AND ((c.on ? 1 : 0) = 1)", sql);
                    assertEquals(List.of("1"), parameterValues());
                },
                // SCREAMING_SNAKE_CASE preserves the same ternary semantics
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE (c[\"ORDER\"] ? 1 : 0) = 1",
                        where(SCREAMING, PlainItem.class, Filters.expr("(order ? 1 : 0) = 1"))),
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE (c.ON ? 1 : 0) = 1", where(SCREAMING, PlainItem.class, Filters.expr("(on ? 1 : 0) = 1"))),
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE c.FLAG ? c[\"ORDER\"] AND c.ACTIVE : false",
                        where(SCREAMING, PlainItem.class, Filters.expr("flag ? order AND active : false"))),
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE c.FLAG ? c[\"ORDER\"] ?? false : false",
                        where(SCREAMING, PlainItem.class, Filters.expr("flag ? order ?? false : false"))));
    }

    @Test
    public void testTernaryQualificationPreservesUnaryNotAndOperatorsBeforePlaceholders() {
        assertAll(
                // Unary NOT inside ternary true-branch and before placeholder
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.flag ? NOT c.active : false",
                        where(CAMEL, PlainItem.class, Filters.expr("flag ? NOT active : false"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.flag ? NOT c[\"order\"] : false",
                        where(CAMEL, PlainItem.class, Filters.expr("flag ? NOT order : false"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.flag ? NOT ? : false",
                        where(CAMEL, PlainItem.class, Filters.expr("flag ? NOT ? : false"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.active = NOT ?", where(CAMEL, PlainItem.class, Filters.expr("active = NOT ?"))),
                // Existing conditional on property named 'not' after '=' stays a property
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.score = c[\"not\"] ? 1 : 2",
                        where(CAMEL, PlainItem.class, Filters.expr("score = not ? 1 : 2"))),
                // Operators before positional placeholders stay operators
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.active AND ?", where(CAMEL, PlainItem.class, Filters.expr("active AND ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.active OR ?", where(CAMEL, PlainItem.class, Filters.expr("active OR ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE NOT ?", where(CAMEL, PlainItem.class, Filters.expr("NOT ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.score IN ?", where(CAMEL, PlainItem.class, Filters.expr("score IN ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.name LIKE ?", where(CAMEL, PlainItem.class, Filters.expr("name LIKE ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.score BETWEEN ? AND ?",
                        where(CAMEL, PlainItem.class, Filters.expr("score BETWEEN ? AND ?"))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.active = ?", where(CAMEL, PlainItem.class, Filters.expr("active IS ?"))),
                // Subquery projecting a placeholder must not be mistaken for a ternary on SELECT
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT @p0)",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT ?", List.of(1))))),
                () -> assertEquals("SELECT * FROM plainItem c WHERE c.flag ? (SELECT ? + 1) : 0",
                        where(CAMEL, PlainItem.class, Filters.expr("flag ? (SELECT ? + 1) : 0"))));
    }

    // ---- F3: non-ASCII Unicode identifiers in side-by-side mapping ----

    @Test
    public void testNonAsciiUnicodeIdentifiersAreMappedAndKeysRestored() throws Exception {
        assertAll(
                // Object literal keys starting with non-ASCII letters keep their exact spelling
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE {ñ: 1, b: 2} = c.META",
                        where(SCREAMING, PlainItem.class, Filters.expr("{ñ: 1, b: 2} = meta"))),
                () -> assertEquals("SELECT * FROM plain_item c WHERE {ñ: 1, b: 2} = c.meta",
                        where(SNAKE, PlainItem.class, Filters.expr("{ñ: 1, b: 2} = meta"))),
                // Non-ASCII identifier inside array literal is converted by naming policy
                () -> assertEquals("SELECT * FROM plain_item c WHERE [c[\"über_name\"]] = c.tags",
                        where(SNAKE, PlainItem.class, Filters.expr("[überName] = tags"))),
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE [c[\"ÜBER_NAME\"]] = c.TAGS",
                        where(SCREAMING, PlainItem.class, Filters.expr("[überName] = tags"))),
                // Non-ASCII identifier glued to ':' triggers mapping and converts
                () -> assertEquals("SELECT * FROM plain_item c WHERE (c.flag ? 1:c[\"über_name\"]) = 1",
                        where(SNAKE, PlainItem.class, Filters.expr("(flag ? 1:überName) = 1"))),
                () -> assertEquals("SELECT * FROM plain_item c WHERE {a:c[\"über_name\"]} = c.meta",
                        where(SNAKE, PlainItem.class, Filters.expr("{a:überName} = meta"))),
                // Non-ASCII identifier preceding an array literal no longer aborts side-by-side matching
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE c[\"Ñ\"] = 1 AND [c.FIRST_NAME] = c.TAGS",
                        where(SCREAMING, PlainItem.class, Filters.expr("ñ = 1 AND [firstName] = tags"))),
                // Changed-literal detection still fires after a non-ASCII identifier
                () -> {
                    final IllegalArgumentException error = QueryBuilderLeakAssertions.assertRejectedWithoutBuilderLeak(
                            IllegalArgumentException.class, () -> new CosmosContainerExecutor(container, SCREAMING)
                                    .streamItems(Filters.expr("ñ = 1 AND ['a]b'] = tags AND name = 'foo bar'"), PlainItem.class),
                            "changed literal rejection after non-ASCII identifier must release SQL builders");
                    assertTrue(error.getMessage().contains("the string literal 'foo bar': the SQL builder changed it to 'FOO bar'"), error::getMessage);
                });

        // Fallback unmapped-name guard also catches unmapped non-ASCII names inside array literals
        final Method check = CosmosContainerExecutor.class.getDeclaredMethod("checkNoCosmosNameLeftAsWritten", String.class, String.class, Class.class,
                ImmutableMap.class, NamingPolicy.class, List.class);
        check.setAccessible(true);
        final ImmutableMap<String, ?> snakeMap = QueryUtil.propToColumnInfoMap(PlainItem.class, SNAKE);
        final InvocationTargetException thrown = assertThrows(InvocationTargetException.class,
                () -> check.invoke(null, "SELECT * FROM plain_item c WHERE [überName] = c.tags", null, PlainItem.class, snakeMap, SNAKE, null));
        assertTrue(thrown.getCause().getMessage().startsWith("Cannot map 'überName' in '[überName]'"), () -> thrown.getCause().getMessage());
    }

    // ---- F4: .member after ) / ] / } inside array literals and copiedTailEnd ----

    @Test
    public void testDottedMemberAfterClosingDelimiterInsideArrayLiteralOrCopiedTailIsMapped() throws Exception {
        assertAll(
                () -> assertEquals("SELECT * FROM plain_item c WHERE [[1]] = c.matrix AND c.tags[0].first_name = 'y'",
                        where(SNAKE, PlainItem.class, Filters.expr("[[1]] = matrix AND tags[0].firstName = 'y'"))),
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE [[1]] = c.MATRIX AND c.TAGS[0].FIRST_NAME = 'y'",
                        where(SCREAMING, PlainItem.class, Filters.expr("[[1]] = matrix AND tags[0].firstName = 'y'"))),
                () -> assertEquals("SELECT * FROM plain_item c WHERE [fn(c.x).first_name] = ['y']",
                        where(SNAKE, PlainItem.class, Filters.expr("[fn(x).firstName] = ['y']"))),
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE [fn(c.X).FIRST_NAME] = ['y']",
                        where(SCREAMING, PlainItem.class, Filters.expr("[fn(x).firstName] = ['y']"))),
                // A member of an object literal keeps its spelling, like the literal's keys and like the same text outside an array
                () -> assertEquals("SELECT * FROM plain_item c WHERE [{a: 1}.firstName] = ['y']",
                        where(SNAKE, PlainItem.class, Filters.expr("[{a: 1}.firstName] = ['y']"))),
                () -> assertEquals("SELECT * FROM plain_item c WHERE {a: 1}.firstName = 'y'",
                        where(SNAKE, PlainItem.class, Filters.expr("{a: 1}.firstName = 'y'"))),
                () -> assertEquals("SELECT * FROM plain_item c WHERE [[1]] = c.matrix AND (c.x).first_name = 'y'",
                        where(SNAKE, PlainItem.class, Filters.expr("[[1]] = matrix AND (x).firstName = 'y'"))),
                // Selected array literal containing fn(x).firstName gets mapped and keyed by its selected text
                () -> assertEquals("SELECT VALUE { \"[fn(x).firstName]\": [fn(c.x).first_name] } FROM plain_item c",
                        select(SNAKE, PlainItem.class, "[fn(x).firstName]")),
                // Scientific notation and method calls after '.' are not rewritten
                () -> assertEquals("SELECT * FROM PLAIN_ITEM c WHERE [1.e5, fn(c.X).upper(c.Y)] = c.TAGS",
                        where(SCREAMING, PlainItem.class, Filters.expr("[1.e5, fn(x).upper(y)] = tags"))));

        // Fallback unmapped-name guard rejects unmapped .member after ')' / ']' / '}' and accepts mapped spellings
        final Method check = CosmosContainerExecutor.class.getDeclaredMethod("checkNoCosmosNameLeftAsWritten", String.class, String.class, Class.class,
                ImmutableMap.class, NamingPolicy.class, List.class);
        check.setAccessible(true);
        final ImmutableMap<String, ?> snakeMap = QueryUtil.propToColumnInfoMap(PlainItem.class, SNAKE);

        assertAll(
                () -> assertTrue(assertThrows(InvocationTargetException.class,
                        () -> check.invoke(null, "SELECT * FROM plain_item c WHERE [fn(c.x).firstName] = ['y']", null, PlainItem.class, snakeMap, SNAKE, null))
                                .getCause()
                                .getMessage()
                                .startsWith("Cannot map 'firstName' in '[fn(c.x).firstName]'")),
                () -> assertTrue(assertThrows(InvocationTargetException.class,
                        () -> check.invoke(null, "SELECT * FROM plain_item c WHERE [[1]] = c.matrix AND c.tags[0].firstName = 'y'", null, PlainItem.class,
                                snakeMap, SNAKE, null)).getCause()
                                        .getMessage()
                                        .startsWith("Cannot map 'firstName' in '[[1]] = c.matrix AND c.tags[0].firstName'")),
                () -> check.invoke(null, "SELECT * FROM plain_item c WHERE [fn(c.x).first_name] = ['y']", null, PlainItem.class, snakeMap, SNAKE, null),
                () -> check.invoke(null, "SELECT * FROM plain_item c WHERE [[1]] = c.matrix AND c.tags[0].first_name = 'y'", null, PlainItem.class, snakeMap,
                        SNAKE, null));
    }

    // ---- F5: raw bounded superclass property resolution ----

    @Test
    public void testRawBoundedSuperclassResolvesColumnPathsAndRejectsArrayPaths() {
        assertAll(() -> assertEquals("SELECT * FROM rawBox c WHERE c.item.streetName = @p0", where(CAMEL, RawBox.class, Filters.eq("item.street", "Main"))),
                // Unannotated bean-typed raw-bounded property is recognized as a sub-entity and rejected for direct selection
                () -> assertThrows(IllegalArgumentException.class, () -> select(CAMEL, RawBox.class, "item.street")),
                // @Column-annotated raw-bounded bean property resolves its nested @Column path in SELECT as well as WHERE
                () -> assertEquals("SELECT VALUE { \"mappedItem.street\": c.mappedItem.streetName } FROM rawBox c",
                        select(CAMEL, RawBox.class, "mappedItem.street")),
                // Direct collection inherited through raw bounded superclass is rejected with resolved element column name
                () -> {
                    final String message = assertThrows(IllegalArgumentException.class,
                            () -> new CosmosContainerExecutor(container, CAMEL).streamItems(Filters.eq("items.street", "Main"), RawBox.class)).getMessage();
                    assertTrue(message.contains("SELECT VALUE 1 FROM t IN c.items WHERE t.streetName = ?"), () -> message);
                }, () -> {
                    final String message = assertThrows(IllegalArgumentException.class,
                            () -> new CosmosContainerExecutor(container, CAMEL).streamItems(List.of("items.street"), null, RawBox.class)).getMessage();
                    assertTrue(message.contains("c[\"items\"]"), () -> message);
                },
                // Nested array below a single raw bounded bean property (no direct array field on SingleRawBox) is also rejected
                () -> {
                    final String message = assertThrows(IllegalArgumentException.class,
                            () -> new CosmosContainerExecutor(container, CAMEL).streamItems(Filters.eq("item.more.street", "Main"), SingleRawBox.class))
                                    .getMessage();
                    assertTrue(message.contains("SELECT VALUE 1 FROM t IN c.item.more WHERE t.streetName = ?"), () -> message);
                }, () -> {
                    final String message = assertThrows(IllegalArgumentException.class,
                            () -> new CosmosContainerExecutor(container, CAMEL).streamItems(List.of("item.more.street"), null, SingleRawBox.class))
                                    .getMessage();
                    assertTrue(message.contains("c[\"item\"][\"more\"]"), () -> message);
                });
    }

    // ---- F6: dropFromSource for every invalid Cosmos FROM source ----

    @Test
    public void testInvalidTableNamesAreDroppedBeforeUnsupportedIsTestAndQualification() {
        assertAll(() -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(CAMEL, WhereTableItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM c WHERE c.active = true", where(CAMEL, WhereTableItem.class, Filters.expr("active = true"))),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(CAMEL, UnbalancedParenTableItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM c WHERE c.active", where(CAMEL, UnbalancedParenTableItem.class, Filters.expr("active"))),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(CAMEL, IsNanTableItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", where(CAMEL, ReservedTableItem.class, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM valid_items c WHERE c.id = @p0", where(CAMEL, ValidTableItem.class, Filters.eq("id", "1"))));
    }

    // ---- F7: quote-leading @Column names never rewrite string literals or AS "..." aliases ----

    @Test
    public void testQuoteLeadingColumnNamesDoNotRewriteStringLiteralsOrAliases() throws Exception {
        assertAll(
                () -> assertEquals("SELECT VALUE { \"id\": c.id, \"qid\": c[\"\\\"id\\\"\"] } FROM quotedColItem c WHERE c.id = \"id\" AND c.name = 'foo'",
                        query(CAMEL, QuotedColItem.class, List.of("id", "qid"), Filters.expr("id = \"id\" AND name = 'foo'"))),
                () -> assertEquals("SELECT * FROM quotedColItem c WHERE c[\"\\\"id\\\"\"] = @p0", where(CAMEL, QuotedColItem.class, Filters.eq("qid", "x"))),
                () -> assertEquals("SELECT * FROM quotedColItem c WHERE c[\"'foo'\"] = @p0", where(CAMEL, QuotedColItem.class, Filters.eq("qfoo", "x"))),
                () -> assertEquals("SELECT * FROM quotedColItem c WHERE c[\"\\\"a.b\\\"\"] = @p0", where(CAMEL, QuotedColItem.class, Filters.eq("qdot", "x"))),
                () -> assertEquals("SELECT * FROM quotedColItem c WHERE c[\"'a.b'\"] = @p0", where(CAMEL, QuotedColItem.class, Filters.eq("sqdot", "x"))),
                () -> assertEquals("SELECT * FROM quotedColItem c WHERE c.name = 'a.b' AND c.id = \"a.b\" AND c[\"\\\"a.b\\\"\"] = 'x'",
                        where(CAMEL, QuotedColItem.class, Filters.expr("name = 'a.b' AND id = \"a.b\" AND qdot = 'x'"))),
                () -> assertEquals("SELECT * FROM quotedColItem c WHERE [c[\"\\\"id\\\"\"]] = [\"id\"]",
                        where(CAMEL, QuotedColItem.class, Filters.expr("[qid] = [\"id\"]"))));

        // Direct rewriteCosmosColumnNames check: quoted literals and AS "..." aliases are skipped before columnNames matching
        final Method rewrite = CosmosContainerExecutor.class.getDeclaredMethod("rewriteCosmosColumnNames", String.class, List.class, String.class,
                boolean.class, boolean.class);
        rewrite.setAccessible(true);
        final String sql = "SELECT c.id AS \"id\", c.\"id\" AS \"qid\" FROM t c WHERE c.name = 'foo' AND c.id = \"id\"";
        assertEquals("SELECT c.id AS \"id\", c[\"\\\"id\\\"\"] AS \"qid\" FROM t c WHERE c.name = 'foo' AND c.id = \"id\"",
                rewrite.invoke(null, sql, List.of("\"id\"", "'foo'"), " FROM t c", false, false));
    }

    // ---- F8: isCosmosPathExpression rejects non-literal/non-integer [...] column names ----

    @Test
    public void bracketPathsAllowWhitespaceAroundOneIndexOrQuotedKey() {
        assertAll(
                () -> assertEquals("SELECT * FROM metricItem c WHERE c.metrics[ 0 ].name = @p0", where(CAMEL, MetricItem.class, Filters.eq("metricName", "x"))),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c.nested[ \"key\" ][ 'value' ] = @p0",
                        where(CAMEL, MetricItem.class, Filters.eq("nestedValue", 1))),
                () -> assertEquals("SELECT VALUE { \"metricName\": c.metrics[ 0 ].name } FROM metricItem c", select(CAMEL, MetricItem.class, "metricName")),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c[\"metrics[ 1 2 ]\"] = @p0",
                        where(CAMEL, MetricItem.class, Filters.eq("invalidIndex", 0))),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c[\"metrics[ ]\"] = @p0", where(CAMEL, MetricItem.class, Filters.eq("emptyIndex", 0))));
    }

    @Test
    public void testBracketedNonPathColumnNamesAreEscapedWithBracketAccessor() {
        assertAll(() -> assertEquals("SELECT * FROM metricItem c WHERE c[\"latency[ms]\"] = @p0", where(CAMEL, MetricItem.class, Filters.eq("latencyMs", 42))),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c[\"latency[in ms]\"] = @p0",
                        where(CAMEL, MetricItem.class, Filters.eq("latencyInMs", 42))),
                () -> assertEquals("SELECT VALUE { \"latencyMs\": c[\"latency[ms]\"], \"latencyInMs\": c[\"latency[in ms]\"] } FROM metricItem c",
                        select(CAMEL, MetricItem.class, "latencyMs", "latencyInMs")),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c[\"latency[ms]\"] > 10 AND c[\"latency[in ms]\"] < 100",
                        where(CAMEL, MetricItem.class, Filters.expr("latencyMs > 10 AND latencyInMs < 100"))),
                // Valid path expressions with integer index or quoted key remain path expressions
                () -> assertEquals("SELECT * FROM metricItem c WHERE c.metrics[0][\"value\"] = @p0",
                        where(CAMEL, MetricItem.class, Filters.eq("firstMetricValue", 7))),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c[\"explicit[ms]\"] = @p0",
                        where(CAMEL, MetricItem.class, Filters.eq("explicitBracket", 9))));
    }

    // ---- F9: ORDER BY and GROUP BY operand boundaries in subqueries ----

    @Test
    public void testOrderByAndGroupByAreOperandBoundariesForIsTestsInSubqueries() {
        assertAll(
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
                // Qualified property named 'by' is not treated as an ORDER BY / GROUP BY boundary
                () -> assertEquals("SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE IS_NULL(t[\"by\"]))",
                        where(CAMEL, PlainItem.class, Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.by IS NULL")))));
    }

    // ---- F10: wildcard projection rejection on both aliased and unaliased branches ----

    @Test
    public void testWildcardProjectionsAreRejectedAcrossCasingsAndSpacing() {
        for (final NamingPolicy policy : List.of(CAMEL, SNAKE, SCREAMING)) {
            final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, policy);

            assertAll(policy.name(), () -> assertThrows(IllegalStateException.class, () -> executor.streamItems(List.of("C.*"), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> executor.streamItems(List.of("c.*"), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> executor.streamItems(List.of(" c.* "), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> executor.streamItems(List.of("c . *"), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> executor.streamItems(List.of("c. *"), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> executor.streamItems(List.of("id", "C.*"), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> executor.streamItems(List.of("id", "c . *"), null, PlainItem.class)),
                    () -> assertThrows(IllegalStateException.class, () -> executor.streamItems(List.of("id", " * "), null, PlainItem.class)));
        }

        // Non-wildcard expressions containing '*' continue to work
        assertEquals("SELECT VALUE { \"score * 2\": c.score * 2, \"COUNT(*)\": COUNT(*) } FROM plainItem c",
                select(CAMEL, PlainItem.class, "score * 2", "COUNT(*)"));
    }

    // ---- F11: concurrent cache publication uses AtomicReferenceArray ----

    @Test
    public void testConcurrentCachePublicationReturnsIdenticalInstances() throws Exception {
        final Class<?> builder = Class.forName(CosmosContainerExecutor.class.getName() + "$CosmosSqlBuilder");
        final Method mapping = builder.getDeclaredMethod("mapping", Class.class, NamingPolicy.class);
        final Method columnNames = builder.getDeclaredMethod("columnNames", Class.class, NamingPolicy.class);
        mapping.setAccessible(true);
        columnNames.setAccessible(true);

        final int threads = 8;
        final CountDownLatch ready = new CountDownLatch(threads);
        final CountDownLatch start = new CountDownLatch(1);
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            final List<Future<Object[]>> futures = new ArrayList<>(threads);
            for (int i = 0; i < threads; i++) {
                final Callable<Object[]> task = () -> {
                    ready.countDown();
                    start.await();
                    return new Object[] { mapping.invoke(null, ConcurrentCacheItem.class, CAMEL), columnNames.invoke(null, ConcurrentCacheItem.class, CAMEL) };
                };
                futures.add(pool.submit(task));
            }
            ready.await();
            start.countDown();

            final Object[] first = futures.get(0).get();
            assertNotNull(first[0]);
            assertNotNull(first[1]);
            for (int i = 1; i < threads; i++) {
                final Object[] current = futures.get(i).get();
                assertSame(first[0], current[0]);
                assertSame(first[1], current[1]);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    // ---- F12: isMappedProperty short-circuit, quoted column mapping, PARAM_NAMES reuse ----

    @Test
    public void testIsMappedPropertyTableVariantsLazyQuoteRetryAndMoreThan32Parameters() {
        // @Table with empty columnFields/nonColumnFields still resolves nested column paths and rejects array paths
        assertEquals("SELECT * FROM table_plain c WHERE c.home.streetName = @p0",
                where(CAMEL, TableWithEmptyFieldLists.class, Filters.eq("home.street", "Main")));
        assertThrows(IllegalArgumentException.class,
                () -> new CosmosContainerExecutor(container, CAMEL).streamItems(Filters.eq("home.more.street", "Main"), TableWithEmptyFieldLists.class));

        // @Table with nonColumnFields excludes that bean property from path resolution
        assertEquals("SELECT * FROM table_non_col c WHERE c.secret.street = @p0",
                where(CAMEL, TableWithNonColumnFields.class, Filters.eq("secret.street", "Main")));

        // Map the apostrophe as part of the member name before the SQL builder checks the expression.
        assertEquals("SELECT * FROM quoteRetryItem c WHERE c[\"o'clock\"] = 'noon'", where(CAMEL, QuoteRetryItem.class, Filters.expr("oclock = 'noon'")));

        // More than 32 positional parameters exercise both PARAM_NAMES[0..31] and "@p" + index for >= 32
        final List<Integer> values = new ArrayList<>(36);
        for (int i = 0; i < 36; i++) {
            values.add(i);
        }
        final String sql = where(CAMEL, PlainItem.class, Filters.in("score", values));
        assertTrue(sql.contains("@p0, @p1, "), () -> sql);
        assertTrue(sql.contains("@p31, @p32, @p33, @p34, @p35"), () -> sql);
        assertEquals(36, query.getValue().getParameters().size());
        assertEquals("@p0", query.getValue().getParameters().get(0).getName());
        assertEquals("@p35", query.getValue().getParameters().get(35).getName());
    }

    // ---- F13: namingPolicy(), convenience no-options overloads, non-final streamItems ----

    @Test
    @SuppressWarnings("unchecked")
    public void testNamingPolicyAccessorConvenienceOverloadsAndNonFinalStreamItems() throws Exception {
        assertEquals(SNAKE, new CosmosContainerExecutor(container).namingPolicy());
        assertEquals(CAMEL, new CosmosContainerExecutor(container, CAMEL).namingPolicy());
        assertEquals(SCREAMING, new CosmosContainerExecutor(container, SCREAMING).namingPolicy());

        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, CAMEL);
        final PartitionKey pk = new PartitionKey("p1");
        final PlainItem item = new PlainItem();
        final CosmosItemResponse<PlainItem> replaceResp = mock(CosmosItemResponse.class);
        final CosmosItemResponse<Object> deleteResp = mock(CosmosItemResponse.class);

        when(container.replaceItem(item, "id1", pk, null)).thenReturn(replaceResp);
        when(container.deleteItem(item, null)).thenReturn(deleteResp);
        when(container.deleteItem("id1", pk, null)).thenReturn(deleteResp);
        when(container.deleteAllItemsByPartitionKey(pk, null)).thenReturn(deleteResp);

        assertSame(replaceResp, executor.replaceItem("id1", pk, item));
        assertSame(deleteResp, executor.deleteItem(item));
        assertSame(deleteResp, executor.deleteItem("id1", pk));
        assertSame(deleteResp, executor.deleteAllItemsByPartitionKey(pk));

        verify(container).replaceItem(item, "id1", pk, null);
        verify(container).deleteItem(item, null);
        verify(container).deleteItem("id1", pk, null);
        verify(container).deleteAllItemsByPartitionKey(pk, null);

        // Null validation on new no-options overloads
        final CosmosContainer unusedContainer = mock(CosmosContainer.class);
        final CosmosContainerExecutor strict = new CosmosContainerExecutor(unusedContainer);
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> strict.replaceItem(null, pk, item)),
                () -> assertThrows(IllegalArgumentException.class, () -> strict.replaceItem("id1", pk, null)),
                () -> assertThrows(IllegalArgumentException.class, () -> strict.deleteItem(null)),
                () -> assertThrows(IllegalArgumentException.class, () -> strict.deleteItem(null, pk)),
                () -> assertThrows(IllegalArgumentException.class, () -> strict.deleteItem("id1", (PartitionKey) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> strict.deleteAllItemsByPartitionKey(null)));
        verifyNoInteractions(unusedContainer);

        // streamItems overloads are non-final, consistent with streamAllItems and all other methods
        for (final Method m : CosmosContainerExecutor.class.getDeclaredMethods()) {
            if ("streamItems".equals(m.getName()) && Modifier.isPublic(m.getModifiers())) {
                assertFalse(Modifier.isFinal(m.getModifiers()), () -> "streamItems should not be final: " + m);
            }
        }
    }

    private String where(final NamingPolicy policy, final Class<?> type, final Condition condition) {
        return query(policy, type, null, condition);
    }

    private String select(final NamingPolicy policy, final Class<?> type, final String... selectPropNames) {
        return query(policy, type, List.of(selectPropNames), null);
    }

    private String query(final NamingPolicy policy, final Class<?> type, final List<String> selectPropNames, final Condition condition) {
        new CosmosContainerExecutor(container, policy).streamItems(selectPropNames, condition, type).toList();
        return query.getValue().getQueryText();
    }

    private List<Object> parameterValues() {
        return query.getValue().getParameters().stream().map(p -> p.getValue(Object.class)).toList();
    }

    public static class PlainItem {
        public String id;
        public String name;
        public String firstName;
        public boolean active;
        public boolean flag;
        public int score;
        public int x;
        public int y;
        public List<String> tags;
        public List<List<Integer>> matrix;
        public Object meta;
    }

    public static class Address {
        @Column("streetName")
        public String street;
        public List<Address> more;
    }

    public static class BaseBox<T extends Address> {
        public T item;
        @Column
        public T mappedItem;
        public List<T> items;
    }

    @SuppressWarnings("rawtypes")
    public static class RawBox extends BaseBox {
        public String id;
    }

    public static class SingleBaseBox<T extends Address> {
        public T item;
    }

    @SuppressWarnings("rawtypes")
    public static class SingleRawBox extends SingleBaseBox {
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

    public static class QuotedColItem {
        public String id;
        public String name;
        @Column("\"id\"")
        public String qid;
        @Column("'foo'")
        public String qfoo;
        @Column("\"a.b\"")
        public String qdot;
        @Column("'a.b'")
        public String sqdot;
    }

    public static class MetricItem {
        public String id;
        @Column("latency[ms]")
        public long latencyMs;
        @Column("latency[in ms]")
        public long latencyInMs;
        @Column("metrics[0].value")
        public long firstMetricValue;
        @Column("metrics[ 0 ].name")
        public String metricName;
        @Column("nested[ \"key\" ][ 'value' ]")
        public long nestedValue;
        @Column("metrics[ 1 2 ]")
        public long invalidIndex;
        @Column("metrics[ ]")
        public long emptyIndex;
        @Column("c[\"explicit[ms]\"]")
        public long explicitBracket;
    }

    public static class ConcurrentCacheItem {
        public String id;
        public Address home;
        @Column("first-name")
        public String firstName;
    }

    @Table("table_plain")
    public static class TableWithEmptyFieldLists {
        public String id;
        public Address home;
    }

    @Table(name = "table_non_col", nonColumnFields = "secret")
    public static class TableWithNonColumnFields {
        public String id;
        public Address secret;
    }

    public static class QuoteRetryItem {
        public String id;
        @Column("o'clock")
        public String oclock;
    }
}
