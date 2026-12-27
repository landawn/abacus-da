/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.NonColumn;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.BoundedBeanFixtures.Root;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.da.QueryBuilderLeakAssertions;
import com.landawn.abacus.da.azure.CosmosTestFixtures.Shipment;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.Dsl;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.query.QueryUtil.ColumnInfo;
import com.landawn.abacus.query.SqlBuilder;
import com.landawn.abacus.query.condition.Cell;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.query.condition.Operator;
import com.landawn.abacus.query.condition.Where;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Entity {@code @Column} mapping, dotted path resolution, sub-entity bean paths, bean
 * collection/array path rejections, bounded generic type resolution, and concurrent metadata caching.
 */
public class CosmosPathMappingTest extends MockitoTestBase {

    private static final NamingPolicy CAMEL = NamingPolicy.CAMEL_CASE;
    private static final NamingPolicy SNAKE = NamingPolicy.SNAKE_CASE;
    private static final NamingPolicy SCREAMING = NamingPolicy.SCREAMING_SNAKE_CASE;
    private static final List<NamingPolicy> POLICIES = List.of(CAMEL, SNAKE, SCREAMING);

    @Mock
    private CosmosContainer container;

    private ArgumentCaptor<SqlQuerySpec> query;
    private CosmosContainerExecutor camelExecutor;
    private CosmosContainerExecutor snakeExecutor;

    @BeforeEach
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void setUp() {
        final CosmosPagedIterable<Object> rows = mock(CosmosPagedIterable.class);
        query = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(rows.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        when(container.queryItems(query.capture(), any(), any())).thenReturn(rows);
        camelExecutor = new CosmosContainerExecutor(container, CAMEL);
        snakeExecutor = new CosmosContainerExecutor(container, SNAKE);
    }

    // ---- 1. Special, quoted, bracketed and numeric @Column names ----

    @Test
    void nonIdentifierColumnNamesUseBracketAccessor() {
        assertAll(
                () -> assertQuery(CAMEL, ColumnItem.class, List.of("id", "xy", "dash", "accessor"),
                        Filters.and(Filters.eq("xy", "1"), Filters.eq("dash", "2"), Filters.eq("accessor", "3")),
                        "SELECT VALUE { \"id\": c.id, \"xy\": c.x.y, \"dash\": c[\"first-name\"], \"accessor\": c[\"a, b\"] } FROM columnItem c"
                                + " WHERE (c.x.y = @p0) AND (c[\"first-name\"] = @p1) AND (c[\"a, b\"] = @p2)",
                        List.of("1", "2", "3")),
                () -> assertQuery(CAMEL, ColumnItem.class, List.of("oClock", "UPPER(ab)"),
                        Filters.and(Filters.eq("oClock", "1"), Filters.isNull("ab"), Filters.in("quote", List.of("a", "b"))),
                        "SELECT VALUE { \"oClock\": c[\"o'clock\"], \"UPPER(ab)\": UPPER(c[\"a b\"]) } FROM columnItem c"
                                + " WHERE (c[\"o'clock\"] = @p0) AND (IS_NULL(c[\"a b\"])) AND (c[\"q\\\"d\"] IN (@p1, @p2))",
                        List.of("1", "a", "b")),
                () -> assertQuery(CAMEL, ColumnItem.class, null,
                        Filters.and(Filters.eq("id", "1"), Filters.expr("oClock = 'a b' AND first-name = 2 AND meta.x = \"o'clock\"")),
                        "SELECT * FROM columnItem c WHERE (c.id = @p0) AND (c[\"o'clock\"] = 'a b' AND c[\"first-name\"] = 2 AND c.meta.x = \"o'clock\")",
                        List.of("1")),
                () -> assertQuery(SCREAMING, ColumnItem.class, List.of("id", "oClock"), Filters.eq("dash", "1"),
                        "SELECT VALUE { \"id\": c.ID, \"oClock\": c[\"o'clock\"] } FROM COLUMN_ITEM c WHERE c[\"first-name\"] = @p0", List.of("1")),
                () -> assertQuery(CAMEL, QuotedTableItem.class, List.of("id", "ab"), Filters.eq("ab", "1"),
                        "SELECT VALUE { \"id\": c.id, \"ab\": c[\"a b\"] } FROM c WHERE c[\"a b\"] = @p0", List.of("1")),
                () -> assertQuery(SNAKE, QuotedTableItem.class, null, Filters.eq("id", "1"), "SELECT * FROM c WHERE c.id = @p0", List.of("1")));
    }

    @Test
    void embeddedQuotesInPhysicalNamesAndAliasQualifiedExpressions() {
        assertQuery(CAMEL, ColumnItem.class, List.of("oClock", "quote"),
                Filters.and(Filters.eq("o'clock", "noon"), Filters.eq("q\"d", "a"), Filters.expr("c.oClock = 'it''s' AND c.quote = \"o'clock\"")),
                "SELECT VALUE { \"oClock\": c[\"o'clock\"], \"quote\": c[\"q\\\"d\"] } FROM columnItem c"
                        + " WHERE (c[\"o'clock\"] = @p0) AND (c[\"q\\\"d\"] = @p1) AND (c[\"o'clock\"] = 'it''s' AND c[\"q\\\"d\"] = \"o'clock\")",
                List.of("noon", "a"));
    }

    @Test
    void columnNameStartingWithPropertyAndSelectedExpressionWithColumnName() {
        assertAll(
                () -> assertQuery(CAMEL, PrefixColumnItem.class, List.of("UPPER(first-name)", "dash", "IIF(meta, first-name, id)"), null,
                        "SELECT VALUE { \"UPPER(first-name)\": UPPER(c[\"first-name\"]), \"dash\": c[\"first-name\"],"
                                + " \"IIF(meta, first-name, id)\": IIF(c.meta, c[\"first-name\"], c.id) } FROM prefixColumnItem c",
                        List.of()),
                () -> assertQuery(SNAKE, PrefixColumnItem.class, List.of("UPPER(first-name)"), Filters.eq("id", "1"),
                        "SELECT VALUE { \"UPPER(first-name)\": UPPER(c[\"first-name\"]) } FROM prefix_column_item c WHERE c.id = @p0", List.of("1")),
                () -> assertQuery(CAMEL, PrefixColumnItem.class, List.of("UPPER(first-name)", "UPPER(c[\"first-name\"])"), null,
                        "SELECT VALUE { \"UPPER(first-name)\": UPPER(c[\"first-name\"]), \"UPPER(c[\\\"first-name\\\"])\": UPPER(c[\"first-name\"]) }"
                                + " FROM prefixColumnItem c",
                        List.of()),
                () -> assertQuery(CAMEL, PrefixColumnItem.class, List.of("UPPER(c[\"first-name\"])", "UPPER(first-name)"), null,
                        "SELECT VALUE { \"UPPER(c[\\\"first-name\\\"])\": UPPER(c[\"first-name\"]), \"UPPER(first-name)\": UPPER(c[\"first-name\"]) }"
                                + " FROM prefixColumnItem c",
                        List.of()),
                () -> assertEquals("Unexpected generated projection: c.id",
                        assertThrows(IllegalStateException.class, () -> camelExecutor.streamItems(List.of("id, dash"), null, PrefixColumnItem.class))
                                .getMessage()),
                () -> assertQuery(CAMEL, PrefixColumnItem.class, List.of("y"), Filters.eq("y", "1"),
                        "SELECT VALUE { \"y\": c[\"x-1\"] } FROM prefixColumnItem c WHERE c[\"x-1\"] = @p0", List.of("1")),
                () -> assertQuery(SNAKE, PrefixColumnItem.class, List.of("y"), Filters.eq("y", "1"),
                        "SELECT VALUE { \"y\": c[\"x-1\"] } FROM prefix_column_item c WHERE c[\"x-1\"] = @p0", List.of("1")),
                () -> assertEquals("SELECT * FROM prefixColumnItem c WHERE c[\"x-1\"] > 0 AND c.x - 1 > 0",
                        where(CAMEL, PrefixColumnItem.class, Filters.expr("x-1 > 0 AND x - 1 > 0"))),
                () -> assertEquals("SELECT * FROM emailItem c WHERE c[\"e-mail\"] = 1", where(CAMEL, EmailItem.class, Filters.expr("e-mail = 1"))),
                () -> assertEquals("SELECT * FROM mailItem c WHERE c.e-c.mail = 1", where(CAMEL, MailItem.class, Filters.expr("e-mail = 1"))),
                () -> assertEquals("SELECT * FROM emailMailItem c WHERE c.e-c.mail = 1", where(CAMEL, EmailMailItem.class, Filters.expr("e-mail = 1"))),
                () -> assertEquals("SELECT * FROM mailItem c WHERE c[\"e-mail\"] = @p0", where(CAMEL, MailItem.class, Filters.eq("em", "1"))),
                () -> assertEquals("SELECT * FROM emailMailItem c WHERE c[\"e-mail\"] = @p0", where(CAMEL, EmailMailItem.class, Filters.eq("em", "1"))),
                () -> assertEquals("SELECT * FROM prefixColumnItem c WHERE (c[\"first-name\"] = @p0) AND (c[\"first-name\"] = 2)",
                        where(CAMEL, PrefixColumnItem.class, Filters.and(Filters.eq("dash", "1"), Filters.expr("first-name = 2")))));
    }

    @Test
    void quoteLeadingColumnNamesDoNotRewriteStringLiteralsOrAliases() throws Exception {
        assertAll(
                () -> assertEquals("SELECT VALUE { \"id\": c.id, \"qid\": c[\"\\\"id\\\"\"] } FROM quotedColItem c WHERE c.id = \"id\" AND c.name = 'foo'",
                        queryText(CAMEL, QuotedColItem.class, List.of("id", "qid"), Filters.expr("id = \"id\" AND name = 'foo'"))),
                () -> assertEquals("SELECT * FROM quotedColItem c WHERE c[\"\\\"id\\\"\"] = @p0", where(CAMEL, QuotedColItem.class, Filters.eq("qid", "x"))),
                () -> assertEquals("SELECT * FROM quotedColItem c WHERE c[\"'foo'\"] = @p0", where(CAMEL, QuotedColItem.class, Filters.eq("qfoo", "x"))),
                () -> assertEquals("SELECT * FROM quotedColItem c WHERE c[\"\\\"a.b\\\"\"] = @p0", where(CAMEL, QuotedColItem.class, Filters.eq("qdot", "x"))),
                () -> assertEquals("SELECT * FROM quotedColItem c WHERE c[\"'a.b'\"] = @p0", where(CAMEL, QuotedColItem.class, Filters.eq("sqdot", "x"))),
                () -> assertEquals("SELECT * FROM quotedColItem c WHERE c.name = 'a.b' AND c.id = \"a.b\" AND c[\"\\\"a.b\\\"\"] = 'x'",
                        where(CAMEL, QuotedColItem.class, Filters.expr("name = 'a.b' AND id = \"a.b\" AND qdot = 'x'"))),
                () -> assertEquals("SELECT * FROM quotedColItem c WHERE [c[\"\\\"id\\\"\"]] = [\"id\"]",
                        where(CAMEL, QuotedColItem.class, Filters.expr("[qid] = [\"id\"]"))));

        final Method rewrite = CosmosContainerExecutor.class.getDeclaredMethod("rewriteCosmosColumnNames", String.class, List.class, String.class,
                boolean.class, boolean.class);
        rewrite.setAccessible(true);
        final String sql = "SELECT c.id AS \"id\", c.\"id\" AS \"qid\" FROM t c WHERE c.name = 'foo' AND c.id = \"id\"";
        assertEquals("SELECT c.id AS \"id\", c[\"\\\"id\\\"\"] AS \"qid\" FROM t c WHERE c.name = 'foo' AND c.id = \"id\"",
                rewrite.invoke(null, sql, List.of("\"id\"", "'foo'"), " FROM t c", false, false));
    }

    @Test
    void bracketedNonPathColumnNamesAndWhitespaceBracketPaths() {
        assertAll(
                () -> assertEquals("SELECT * FROM metricItem c WHERE c.metrics[ 0 ].name = @p0", where(CAMEL, MetricItem.class, Filters.eq("metricName", "x"))),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c.nested[ \"key\" ][ 'value' ] = @p0",
                        where(CAMEL, MetricItem.class, Filters.eq("nestedValue", 1))),
                () -> assertEquals("SELECT VALUE { \"metricName\": c.metrics[ 0 ].name } FROM metricItem c", select(CAMEL, MetricItem.class, "metricName")),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c[\"metrics[ 1 2 ]\"] = @p0",
                        where(CAMEL, MetricItem.class, Filters.eq("invalidIndex", 0))),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c[\"metrics[ ]\"] = @p0", where(CAMEL, MetricItem.class, Filters.eq("emptyIndex", 0))),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c[\"latency[ms]\"] = @p0", where(CAMEL, MetricItem.class, Filters.eq("latencyMs", 42))),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c[\"latency[in ms]\"] = @p0",
                        where(CAMEL, MetricItem.class, Filters.eq("latencyInMs", 42))),
                () -> assertEquals("SELECT VALUE { \"latencyMs\": c[\"latency[ms]\"], \"latencyInMs\": c[\"latency[in ms]\"] } FROM metricItem c",
                        select(CAMEL, MetricItem.class, "latencyMs", "latencyInMs")),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c[\"latency[ms]\"] > 10 AND c[\"latency[in ms]\"] < 100",
                        where(CAMEL, MetricItem.class, Filters.expr("latencyMs > 10 AND latencyInMs < 100"))),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c.metrics[0][\"value\"] = @p0",
                        where(CAMEL, MetricItem.class, Filters.eq("firstMetricValue", 7))),
                () -> assertEquals("SELECT * FROM metricItem c WHERE c[\"explicit[ms]\"] = @p0",
                        where(CAMEL, MetricItem.class, Filters.eq("explicitBracket", 9))));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', value = { "c.address[0].city | true", "c['a\\'b'] | true", "c['a''b'] | true", "c[\"a]b\"].x | true",
            "c[a[b]] | false", "c[0 | false", "c[] | false", "c['unterminated] | false", "c['a''] | false", "c['a' 'b'] | false", "latency[ms] | false",
            "latency[in ms] | false", "latency[0ms] | false", "c[-1] | false", "c. | false", "c.[0] | false", "c[ | false" })
    void columnPathsRequireCompleteNonNestedSubscripts(final String path, final boolean expected) throws Exception {
        final Method check = CosmosContainerExecutor.class.getDeclaredMethod("isCosmosPathExpression", String.class);
        check.setAccessible(true);
        assertEquals(expected, check.invoke(null, path));
    }

    @Test
    void mixedCaseReservedColumnNamesUseBracketAccessor() {
        assertAll(
                () -> assertQuery(CAMEL, MixedCaseReservedItem.class, List.of("amount", "rank"), Filters.and(Filters.eq("amount", 1), Filters.eq("rank", 2)),
                        "SELECT VALUE { \"amount\": c[\"Value\"], \"rank\": c[\"oRdEr\"] } FROM mixedCaseReservedItem c"
                                + " WHERE (c[\"Value\"] = @p0) AND (c[\"oRdEr\"] = @p1)",
                        List.of(1, 2)),
                () -> assertQuery(SNAKE, MixedCaseReservedItem.class, null, Filters.eq("rank", 2),
                        "SELECT * FROM mixed_case_reserved_item c WHERE c[\"oRdEr\"] = @p0", List.of(2)));
    }

    @Test
    void numericColumnNamesDoNotCaptureNumberLiteralsAndAreReachedThroughPropertyName() throws Exception {
        assertAll(
                () -> assertQuery(CAMEL, YearlyItem.class, null, Filters.and(Filters.eq("id", "1"), Filters.expr("year = 2023")),
                        "SELECT * FROM yearlyItem c WHERE (c.id = @p0) AND (c.year = 2023)", List.of("1")),
                () -> assertQuery(CAMEL, YearlyItem.class, List.of("year + 2023"), null, "SELECT VALUE { \"year + 2023\": c.year + 2023 } FROM yearlyItem c",
                        List.of()),
                () -> assertQuery(CAMEL, YearlyItem.class, null,
                        Filters.and(Filters.eq("id", "1"),
                                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.year = 2023 AND t.n = ?", List.of(1)))),
                        "SELECT * FROM yearlyItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t.year = 2023 AND t.n = @p1))",
                        List.of("1", 1)),
                () -> assertQuery(CAMEL, YearlyItem.class, null, Filters.expr("year = -1 OR year > 1.5 OR year < .5"),
                        "SELECT * FROM yearlyItem c WHERE c.year = -1 OR c.year > 1.5 OR c.year < .5", List.of()),
                () -> assertQuery(SNAKE, YearlyItem.class, null, Filters.expr("year = 2023"), "SELECT * FROM yearly_item c WHERE c.year = 2023", List.of()),
                () -> assertQuery(CAMEL, YearlyItem.class, List.of("y2023", "minusOne"), Filters.and(Filters.eq("y2023", 1), Filters.eq("minusOne", 2)),
                        "SELECT VALUE { \"y2023\": c[\"2023\"], \"minusOne\": c[\"-1\"] } FROM yearlyItem c WHERE (c[\"2023\"] = @p0) AND (c[\"-1\"] = @p1)",
                        List.of(1, 2)),
                () -> assertQuery(SNAKE, YearlyItem.class, List.of("y2023"), Filters.eq("y2023", 1),
                        "SELECT VALUE { \"y2023\": c[\"2023\"] } FROM yearly_item c WHERE c[\"2023\"] = @p0", List.of(1)),
                () -> assertQuery(SCREAMING, YearlyItem.class, null, Filters.and(Filters.eq("y2023", 1), Filters.expr("YEAR = 2023")),
                        "SELECT * FROM YEARLY_ITEM c WHERE (c[\"2023\"] = @p0) AND (c.YEAR = 2023)", List.of(1)),
                () -> assertQuery(CAMEL, YearlyItem.class, null, Filters.and(Filters.eq("total", 1), Filters.expr("2023 sum > 0")),
                        "SELECT * FROM yearlyItem c WHERE (c[\"2023 sum\"] = @p0) AND (c[\"2023 sum\"] > 0)", List.of(1)),
                () -> assertQuery(CAMEL, YearlyItem.class, null, Filters.expr("year IN (12023, 20235, 2023.5)"),
                        "SELECT * FROM yearlyItem c WHERE c.year IN (12023, 20235, 2023.5)", List.of()),
                () -> assertQuery(CAMEL, DecimalItem.class, List.of("big"), Filters.and(Filters.eq("big", 1), Filters.expr("x = 1e5")),
                        "SELECT VALUE { \"big\": c[\"1e5\"] } FROM decimalItem c WHERE (c[\"1e5\"] = @p0) AND (c.x = 1e5)", List.of(1)),
                () -> assertQuery(CAMEL, DecimalItem.class, null, Filters.expr("x > 1.5 OR x > 1.50"),
                        "SELECT * FROM decimalItem c WHERE c.x > 1.5 OR c.x > 1.50", List.of()),
                () -> assertQuery(CAMEL, DecimalItem.class, null, Filters.expr("x > .5 AND x < 1. AND x != +7 AND x != 1e+5"),
                        "SELECT * FROM decimalItem c WHERE c.x > .5 AND c.x < 1. AND c.x != +7 AND c.x != 1e+5", List.of()),
                () -> assertQuery(SNAKE, DecimalItem.class, null, Filters.expr("x IN (1.5, .5, +7) AND 1.5 < x"),
                        "SELECT * FROM decimal_item c WHERE c.x IN (1.5, .5, +7) AND 1.5 < c.x", List.of()),
                () -> assertQuery(SCREAMING, DecimalItem.class, null, Filters.expr("X > 1.5"), "SELECT * FROM DECIMAL_ITEM c WHERE c.X > 1.5", List.of()),
                () -> assertQuery(CAMEL, DecimalItem.class, List.of("x + 1.5", "id"), Filters.eq("id", "1"),
                        "SELECT VALUE { \"x + 1.5\": c.x + 1.5, \"id\": c.id } FROM decimalItem c WHERE c.id = @p0", List.of("1")),
                () -> assertQuery(CAMEL, DecimalItem.class, null,
                        Filters.and(Filters.eq("id", "1"),
                                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.n > 1.5 AND t.m = ?", List.of(2)))),
                        "SELECT * FROM decimalItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t.n > 1.5 AND t.m = @p1))",
                        List.of("1", 2)),
                () -> assertQuery(CAMEL, DecimalItem.class, null, Filters.expr("rate > 1.5 AND half < .5 AND plus7 = +7 AND one >= 1."),
                        "SELECT * FROM decimalItem c WHERE c[\"1.5\"] > 1.5 AND c[\".5\"] < .5 AND c[\"+7\"] = +7 AND c[\"1.\"] >= 1.", List.of()),
                () -> assertQuery(SNAKE, DecimalItem.class, null, Filters.expr("rate > 1.5 AND rate IS NOT NULL AND ABS(rate - 1.5) < x"),
                        "SELECT * FROM decimal_item c WHERE c[\"1.5\"] > 1.5 AND NOT IS_NULL(c[\"1.5\"]) AND ABS(c[\"1.5\"] - 1.5) < c.x", List.of()),
                () -> assertQuery(SNAKE, DecimalItem.class, null, Filters.and(Filters.isNull("rate"), Filters.isNotNull("plus7")),
                        "SELECT * FROM decimal_item c WHERE (IS_NULL(c[\"1.5\"])) AND (NOT IS_NULL(c[\"+7\"]))", List.of()),
                () -> assertQuery(SCREAMING, DecimalItem.class, List.of("half"), Filters.in("half", List.of(1, 2)),
                        "SELECT VALUE { \"half\": c[\".5\"] } FROM DECIMAL_ITEM c WHERE c[\".5\"] IN (@p0, @p1)", List.of(1, 2)),
                () -> assertQuery(CAMEL, DecimalItem.class, List.of("rate", "half", "one", "plus7", "exp"),
                        Filters.and(Filters.eq("rate", 1), Filters.gt("half", 2), Filters.between("one", 3, 4), Filters.in("plus7", List.of(5)),
                                Filters.isNull("exp"), Filters.like("rate", "1%")),
                        "SELECT VALUE { \"rate\": c[\"1.5\"], \"half\": c[\".5\"], \"one\": c[\"1.\"], \"plus7\": c[\"+7\"], \"exp\": c[\"1e+5\"] }"
                                + " FROM decimalItem c WHERE (c[\"1.5\"] = @p0) AND (c[\".5\"] > @p1) AND (c[\"1.\"] BETWEEN @p2 AND @p3)"
                                + " AND (c[\"+7\"] IN (@p4)) AND (IS_NULL(c[\"1e+5\"])) AND (c[\"1.5\"] LIKE @p5)",
                        List.of(1, 2, 3, 4, 5, "1%")),
                () -> assertQuery(SCREAMING, DecimalItem.class, List.of("rate"), Filters.isNotNull("rate"),
                        "SELECT VALUE { \"rate\": c[\"1.5\"] } FROM DECIMAL_ITEM c WHERE NOT IS_NULL(c[\"1.5\"])", List.of()),
                () -> assertQuery(CAMEL, DecimalItem.class, List.of("rate + 1.5", "rate"), null,
                        "SELECT VALUE { \"rate + 1.5\": c[\"1.5\"] + 1.5, \"rate\": c[\"1.5\"] } FROM decimalItem c", List.of()),
                () -> assertQuery(CAMEL, DecimalItem.class, null, Filters.expr("c[\"1.5\"] > 1.5 AND c.rate < 1.5 AND c.half < .5"),
                        "SELECT * FROM decimalItem c WHERE c[\"1.5\"] > 1.5 AND c[\"1.5\"] < 1.5 AND c[\".5\"] < .5", List.of()),
                () -> assertQuery(CAMEL, DecimalItem.class, List.of("year"),
                        Filters.and(Filters.eq("year", 1), Filters.expr("x = 2023 AND total > 0 AND 2023 sum > 0")),
                        "SELECT VALUE { \"year\": c[\"2023\"] } FROM decimalItem c WHERE (c[\"2023\"] = @p0) AND (c.x = 2023 AND c[\"2023 sum\"] > 0"
                                + " AND c[\"2023 sum\"] > 0)",
                        List.of(1)));

        final Method isNumeric = CosmosContainerExecutor.class.getDeclaredMethod("isCosmosNumericLiteral", String.class);
        final Method isQualifiedNumber = CosmosContainerExecutor.class.getDeclaredMethod("isAliasQualifiedCosmosNumber", String.class);
        isNumeric.setAccessible(true);
        isQualifiedNumber.setAccessible(true);

        for (final String number : List.of("2023", "0", "007", "-1", "1e3", "1E-3", "-1e5")) {
            assertEquals(Boolean.TRUE, isNumeric.invoke(null, number), number);
            assertEquals(Boolean.TRUE, isQualifiedNumber.invoke(null, number), number);
        }
        for (final String number : List.of("1.5", ".5", "1.", "+2", "1e+5", "-2.5e+10", "-1.5")) {
            assertEquals(Boolean.TRUE, isNumeric.invoke(null, number), number);
            assertEquals(Boolean.FALSE, isQualifiedNumber.invoke(null, number), number);
        }
        for (final String name : List.of("", "-", ".", "+.", "1a", "2023 total", "1e", "1e+", "e3", "1.2.3", "1-2", "x1", "--1", "0x10")) {
            assertEquals(Boolean.FALSE, isNumeric.invoke(null, name), name);
            assertEquals(Boolean.FALSE, isQualifiedNumber.invoke(null, name), name);
        }
    }

    @Test
    void malformedStringRetryAndMixedQuotedPaths() {
        final String expr = "city = id AND id = 'unfinished __cosmos_mapped_name_";
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> snakeExecutor.streamItems(Filters.expr(expr), QuotedPathItem.class));
        assertTrue(error.getMessage().contains("unterminated quoted literal or identifier"), error::getMessage);
        assertTrue(where(SNAKE, QuotedPathItem.class, Filters.expr("city = 'Oslo'")).endsWith("WHERE c[\"a\\\"b]c\"] = 'Oslo'"));

        final String sql = where(SNAKE, QuotedPathItem.class, Filters.expr("city = '\\'"));
        assertTrue(sql.endsWith("WHERE c[\"a\\\"b]c\"] = '\\'"), sql);
        final String pair = where(SNAKE, QuotedPathItem.class, Filters.and(Filters.expr("city = '\\'"), Filters.expr("city != '\\'")));
        assertTrue(pair.contains("c[\"a\\\"b]c\"] = '\\'"), pair);
        assertTrue(pair.contains("c[\"a\\\"b]c\"] != '\\'"), pair);

        assertEquals("SELECT * FROM quoteRetryItem c WHERE c[\"o'clock\"] = 'noon'", where(CAMEL, QuoteRetryItem.class, Filters.expr("oclock = 'noon'")));
    }

    // ---- 2. Dotted paths through @Column-named properties and spaced dots ----

    @Test
    void pathThroughPropertyWithColumnNameUsesColumnName() {
        for (final NamingPolicy policy : POLICIES) {
            final boolean screaming = policy == SCREAMING;
            final String table = policy == CAMEL ? "metaCol" : screaming ? "META_COL" : "meta_col";
            final String k = screaming ? "K" : "k";
            final String city = screaming ? "CITY" : "city";

            assertAll(policy.name(),
                    () -> assertEquals("SELECT * FROM " + table + " c WHERE c.m." + k + " = @p0", where(policy, MetaCol.class, Filters.eq("meta.k", 1))),
                    () -> assertEquals("SELECT * FROM " + table + " c WHERE c.m." + k + " = 1 AND c.m." + k + " = 2",
                            where(policy, MetaCol.class, Filters.expr("meta.k = 1 AND c.meta.k = 2"))),
                    () -> assertEquals("SELECT * FROM " + table + " c WHERE [c.m." + k + "] = c." + (screaming ? "TAGS" : "tags"),
                            where(policy, MetaCol.class, Filters.expr("[meta.k] = tags"))),
                    () -> assertEquals("SELECT VALUE { \"meta\": c.m, \"meta.k\": c.m." + k + " } FROM " + table + " c",
                            select(policy, MetaCol.class, "meta", "meta.k")),
                    () -> assertEquals("SELECT * FROM " + table + " c WHERE (c.addr." + city + " = @p0) AND (c.addr.zc = @p1)",
                            where(policy, MetaCol.class, Filters.and(Filters.eq("named.city", 1), Filters.eq("named.zipCode", 2)))),
                    () -> assertEquals("SELECT * FROM " + table + " c WHERE c." + (screaming ? "PLAIN" : "plain") + ".zc = @p0",
                            where(policy, MetaCol.class, Filters.eq("plain.zipCode", 1))),
                    () -> assertEquals("SELECT * FROM " + table + " c WHERE c[\"first-name\"]." + k + " = @p0",
                            where(policy, MetaCol.class, Filters.eq("dash.k", 1))),
                    () -> assertEquals(
                            "SELECT * FROM " + table + " c WHERE (c." + (screaming ? "OTHER.K" : "other.k") + " = @p0) AND (c." + (screaming ? "M.K" : "m.k")
                                    + " = @p1) AND (c.m = @p2)",
                            where(policy, MetaCol.class, Filters.and(Filters.eq("other.k", 1), Filters.eq("m.k", 2), Filters.eq("meta", 3)))));
        }
    }

    @Test
    void selectedExpressionThroughColumnNamedRootIsReadNameByName() {
        for (final NamingPolicy policy : POLICIES) {
            final boolean screaming = policy == SCREAMING;
            final String table = policy == CAMEL ? "metaCol" : screaming ? "META_COL" : "meta_col";
            final String k = screaming ? "c.m.K" : "c.m.k";
            final String city = screaming ? "c.addr.CITY" : "c.addr.city";

            assertEquals(
                    "SELECT VALUE { \"id\": c." + (screaming ? "ID" : "id") + ", \"meta.k = 1\": " + k + " = 1, \"meta.k IS NULL\": IS_NULL(" + k
                            + "), \"named.city = 'new york'\": " + city + " = 'new york', \"meta.k ?? 'n/a'\": " + k
                            + " ?? 'n/a', \"named.city IN ('a b','c')\": " + city + " IN ('a b','c') } FROM " + table + " c",
                    select(policy, MetaCol.class, "id", "meta.k = 1", "meta.k IS NULL", "named.city = 'new york'", "meta.k ?? 'n/a'",
                            "named.city IN ('a b','c')"),
                    policy.name());
        }
    }

    @Test
    void aliasQualifiedNamesAreNotPathsThroughPropertyNamedCAndDollarOrNonAsciiRoots() {
        assertAll(
                () -> assertEquals("SELECT * FROM cItem c WHERE c.firstName = 'a' AND c.tags = [] AND EXISTS(SELECT value t FROM t IN c.tags)",
                        where(CAMEL, CItem.class, Filters.expr("c.firstName = 'a' AND c.tags = [] AND EXISTS(SELECT VALUE t FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM c_item c WHERE (c.t.k = @p0) AND (c.first_name = @p1)",
                        where(SNAKE, CItem.class, Filters.and(Filters.eq("c.t.k", 1), Filters.eq("c.firstName", 2)))),
                () -> assertEquals("SELECT * FROM cItem c WHERE c.cc = @p0", where(CAMEL, CItem.class, Filters.eq("c", 1))),
                () -> assertEquals("SELECT * FROM dollarItem c WHERE (c.dd = @p0) AND (c.dd.k = @p1) AND (c.ee.k = @p2)",
                        where(CAMEL, DollarItem.class, Filters.and(Filters.eq("$d", 1), Filters.eq("$d.k", 2), Filters.eq("ñm.k", 3)))),
                () -> assertEquals("SELECT VALUE { \"$d.k\": c.dd.k, \"ñm.k\": c.ee.k } FROM dollarItem c", select(CAMEL, DollarItem.class, "$d.k", "ñm.k")));
    }

    @Test
    void dollarNamesInExpressionsAreMappedLikeStructuredConditions() {
        final String snakeFrom = "SELECT * FROM dollar_name_item c WHERE ";

        assertAll(
                () -> assertEquals("SELECT * FROM dollarNameItem c WHERE c.dd.fooBar = 1 AND [c.dd] = c.tags AND UPPER(c.dd.k) = 'X'",
                        where(CAMEL, DollarNameItem.class, Filters.expr("$d.fooBar = 1 AND [$d] = tags AND UPPER($d.k) = 'X'"))),
                () -> assertEquals(snakeFrom + "c[\"$ref_id\"] = 1 AND c.dd.foo_bar = 2 AND NOT IS_NULL(c[\"$ref_id\"])",
                        where(SNAKE, DollarNameItem.class, Filters.expr("$refId = 1 AND $d.fooBar = 2 AND $refId IS NOT NULL"))),
                () -> assertEquals("SELECT * FROM DOLLAR_NAME_ITEM c WHERE (c.FLAG ? c.ID:c[\"$REF_ID\"]) = 1 AND c.TAGS[c[\"$REF_ID\"]] = c.dd",
                        where(SCREAMING, DollarNameItem.class, Filters.expr("(flag ? id:$refId) = 1 AND tags[$refId] = $d"))),
                () -> assertEquals(
                        "SELECT VALUE { \"UPPER($refId)\": UPPER(c[\"$ref_id\"]), \"$refId\": c[\"$ref_id\"], \"[id]\": [c.id] } FROM dollar_name_item c",
                        select(SNAKE, DollarNameItem.class, "UPPER($refId)", "$refId", "[id]")),
                () -> assertTrue(rejection(SNAKE, DollarNameItem.class, Filters.expr("$homes.city = 'x'"))
                        .startsWith("Cannot use '$homes.city' in a condition: property '$homes' of DollarNameItem is a collection or array of beans")),
                // no property: a stored name is sent as spelled, and so is a member, an object key or text in a literal
                () -> assertEquals(snakeFrom + "c[\"$type\"] = 1 AND c[\"$unKnown\"].fooBar = 2 AND c[\"$dd\"] = '$refId'",
                        where(SNAKE, DollarNameItem.class, Filters.expr("$type = 1 AND $unKnown.fooBar = 2 AND $dd = '$refId'"))),
                () -> assertEquals(snakeFrom + "{$refId: c[\"$ref_id\"]} = c.tags AND c.tags[\"$refId\"] = 1",
                        where(SNAKE, DollarNameItem.class, Filters.expr("{$refId: $refId} = tags AND tags . $refId = 1"))),
                // in a subquery a bare name is never qualified with c., and one with a $ stays as spelled
                () -> assertEquals(snakeFrom + "EXISTS(SELECT value t FROM t IN c.tags WHERE t[\"$ref_id\"] = $refId)",
                        where(SNAKE, DollarNameItem.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t.$refId = $refId)"))));
    }

    @Test
    void nestedDollarNamesAreMappedWithoutRescanningEverySubscript() {
        final int depth = 50_000;
        final String brackets = "]".repeat(depth);
        final Condition condition = Filters.expr("$d[".repeat(depth) + "$refId" + brackets + ".fooBar = $d[$refId]");

        // Verify both the inner name and the separate chain after the matched outer bracket.
        final String sql = assertTimeoutPreemptively(Duration.ofSeconds(10), () -> where(SNAKE, DollarNameItem.class, condition));
        assertEquals("SELECT * FROM dollar_name_item c WHERE " + "c.dd[".repeat(depth) + "c[\"$ref_id\"]" + brackets + ".foo_bar = c.dd[c[\"$ref_id\"]]", sql);
    }

    @Test
    void subscriptedPropertyNamedArrayIsMapped() {
        assertAll(
                () -> assertEquals("SELECT * FROM arrayNameItem c WHERE c.arr[0] = 'x' AND c.arr [1].fooBar = 'y' AND [c.arr[c.id]] = c.tags",
                        where(CAMEL, ArrayNameItem.class, Filters.expr("array[0] = 'x' AND array [1].fooBar = 'y' AND [array[id]] = tags"))),
                () -> assertEquals("SELECT * FROM ARRAY_NAME_ITEM c WHERE c.arr [0] = 'x' AND [c.FIRST_NAME] = c.TAGS",
                        where(SCREAMING, ArrayNameItem.class, Filters.expr("array [0] = 'x' AND [firstName] = tags"))),
                () -> assertEquals("SELECT * FROM array_name_item c WHERE c.arr[0] = @p0", where(SNAKE, ArrayNameItem.class, Filters.eq("array[0]", 1))),
                () -> assertEquals("SELECT VALUE { \"array[0]\": c.arr[0], \"UPPER(array [1])\": UPPER(c.arr [1]) } FROM array_name_item c",
                        select(SNAKE, ArrayNameItem.class, "array[0]", "UPPER(array [1])")),
                // a member named array, the ARRAY function and a name that is no property
                () -> assertEquals("SELECT * FROM arrayNameItem c WHERE c.tags[0][\"array\"][1] = 1 AND c.tags[\"array\"][0] = 2",
                        where(CAMEL, ArrayNameItem.class, Filters.expr("tags[0].array[1] = 1 AND tags . array[0] = 2"))),
                () -> assertEquals("SELECT * FROM arrayNameItem c WHERE ARRAY(SELECT value t FROM t IN c.arr) = c.arr",
                        where(CAMEL, ArrayNameItem.class, Filters.expr("ARRAY(SELECT VALUE t FROM t IN c.array) = array"))),
                () -> assertEquals("SELECT * FROM dollarNameItem c WHERE c[\"array\"][0] = 1",
                        where(CAMEL, DollarNameItem.class, Filters.expr("array[0] = 1"))));
    }

    @Test
    void spacedMemberAccessAndSpacedDotNamingPolicy() {
        assertAll(
                () -> assertQuery(CAMEL, SpacedItem.class, null, Filters.expr("c. value = 1"), "SELECT * FROM spacedItem c WHERE c[\"value\"] = 1", List.of()),
                () -> assertQuery(CAMEL, SpacedItem.class, null, Filters.expr("meta . firstName = 'x'"),
                        "SELECT * FROM spacedItem c WHERE c.meta . firstName = 'x'", List.of()),
                () -> assertQuery(CAMEL, SpacedItem.class, null, Filters.expr("tags[0] . value = 'x'"),
                        "SELECT * FROM spacedItem c WHERE c.tags[0][\"value\"] = 'x'", List.of()),
                () -> assertQuery(CAMEL, SpacedItem.class, List.of("meta . firstName", "tags[0] . value"), Filters.eq("id", "1"),
                        "SELECT VALUE { \"meta . firstName\": c.meta . firstName, \"tags[0] . value\": c.tags[0][\"value\"] } FROM spacedItem c"
                                + " WHERE c.id = @p0",
                        List.of("1")),
                () -> assertQuery(SNAKE, SpacedItem.class, List.of("c. value", "meta . firstName"),
                        Filters.and(Filters.expr("c. value = 1"), Filters.expr("meta . firstName = 'x'")),
                        "SELECT VALUE { \"c. value\": c[\"value\"], \"meta . firstName\": c.meta . first_name } FROM spaced_item c"
                                + " WHERE (c[\"value\"] = 1) AND (c.meta . first_name = 'x')",
                        List.of()),
                () -> assertQuery(SCREAMING, SpacedItem.class, List.of("c. value"),
                        Filters.and(Filters.expr("c. value = 1"), Filters.expr("c . value = 2"), Filters.expr("tags[0] . value = 3")),
                        "SELECT VALUE { \"c. value\": c[\"VALUE\"] } FROM SPACED_ITEM c WHERE (c[\"VALUE\"] = 1) AND (c[\"VALUE\"] = 2)"
                                + " AND (c.TAGS[0][\"VALUE\"] = 3)",
                        List.of()),
                () -> assertQuery(CAMEL, SpacedItem.class, null, Filters.expr("meta.firstName = 'x' AND score > 1. AND firstName = value"),
                        "SELECT * FROM spacedItem c WHERE c.meta.firstName = 'x' AND c.score > 1. AND c.firstName = c[\"value\"]", List.of()),
                () -> assertEquals("SELECT * FROM spaced_dot c WHERE c.meta . first_name = 1 AND c.meta .first_name = 2 AND c.meta.first_name = 3",
                        where(SNAKE, SpacedDot.class, Filters.expr("meta . firstName = 1 AND meta .firstName = 2 AND meta.firstName = 3"))),
                () -> assertEquals("SELECT * FROM spaced_dot c WHERE c.meta .other_name = 1",
                        where(SNAKE, SpacedDot.class, Filters.expr("meta .otherName = 1"))),
                () -> assertEquals("SELECT * FROM SPACED_DOT c WHERE c.META .FIRST_NAME = 1",
                        where(SCREAMING, SpacedDot.class, Filters.expr("meta .firstName = 1"))),
                () -> assertEquals("SELECT * FROM spacedDot c WHERE c.meta .firstName = 1", where(CAMEL, SpacedDot.class, Filters.expr("meta .firstName = 1"))),
                () -> assertEquals("SELECT VALUE { \"meta .firstName\": c.meta .first_name } FROM spaced_dot c",
                        select(SNAKE, SpacedDot.class, "meta .firstName")),
                () -> assertEquals("SELECT * FROM metaItem c WHERE c.m.k = @p0", where(CAMEL, MetaItem.class, Filters.eq("meta.k", 1))),
                () -> assertEquals("SELECT * FROM metaItem c WHERE c. meta.k = 1", where(CAMEL, MetaItem.class, Filters.expr("c. meta.k = 1"))),
                () -> assertEquals("SELECT * FROM metaItem c WHERE c.meta. k = 1", where(CAMEL, MetaItem.class, Filters.expr("meta. k = 1"))),
                () -> assertEquals("SELECT * FROM q c WHERE c.meta . firstName = c.id", where(CAMEL, Q.class, Filters.expr("meta . c.firstName = id"))),
                () -> assertEquals("SELECT * FROM q c WHERE c.meta. firstName = c.id", where(CAMEL, Q.class, Filters.expr("meta. c.firstName = id"))),
                () -> assertEquals("SELECT * FROM q c WHERE c.meta [\"k\"].first_name = [c.foo_bar]",
                        where(SNAKE, Q.class, Filters.expr("meta [\"k\"].firstName = [fooBar]"))),
                () -> assertEquals("SELECT * FROM q c WHERE c.meta [\"k\"].name = [c.foo_bar]",
                        where(SNAKE, Q.class, Filters.expr("meta [\"k\"].name = [fooBar]"))),
                () -> assertEquals("SELECT * FROM q c WHERE EXISTS(SELECT value {id: t, fooBar: t} FROM t IN c.tags)",
                        where(CAMEL, Q.class, Filters.expr("EXISTS(SELECT VALUE {c.id: t, c.fooBar: t} FROM t IN c.tags)"))));
    }

    // ---- 3. Sub-entity bean paths and whole sub-entity rejection ----

    @Test
    void conditionOnSubEntityPathAddressesDocumentPath() {
        assertAll(
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.eq("homeAddress.city", "x"),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city = @p0", List.of("x")),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.ne("homeAddress.city", "x"),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city != @p0", List.of("x")),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.and(Filters.gt("homeAddress.zipCode", 1), Filters.le("homeAddress.zipCode", 9)),
                        "SELECT * FROM personItem c WHERE (c.homeAddress.zipCode > @p0) AND (c.homeAddress.zipCode <= @p1)", List.of(1, 9)),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.between("homeAddress.zipCode", 1, 9),
                        "SELECT * FROM personItem c WHERE c.homeAddress.zipCode BETWEEN @p0 AND @p1", List.of(1, 9)),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.in("homeAddress.city", List.of("a", "b")),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city IN (@p0, @p1)", List.of("a", "b")),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.notIn("homeAddress.city", List.of("a")),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city NOT IN (@p0)", List.of("a")),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.like("homeAddress.city", "a%"),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city LIKE @p0", List.of("a%")),
                () -> assertQuery(CAMEL, PersonItem.class, null,
                        Filters.or(Filters.isNull("homeAddress.city"), Filters.not(Filters.isNotNull("workAddress.city"))),
                        "SELECT * FROM personItem c WHERE (IS_NULL(c.homeAddress.city)) OR (NOT (NOT IS_NULL(c.workAddress.city)))", List.of()),
                () -> assertQuery(CAMEL, PersonItem.class, null,
                        Filters.in("homeAddress.city", Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t != ?", List.of("z"))),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city IN (SELECT VALUE t FROM t IN c.tags WHERE t != @p0)", List.of("z")),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.and(Filters.eq("homeAddress.city", "x"), Filters.eq("workAddress.city", "y")),
                        "SELECT * FROM personItem c WHERE (c.homeAddress.city = @p0) AND (c.workAddress.city = @p1)", List.of("x", "y")),
                () -> assertQuery(CAMEL, PersonItem.class, List.of("id", "tags"), Filters.and(Filters.eq("id", "1"), Filters.eq("homeAddress.city", "x")),
                        "SELECT VALUE { \"id\": c.id, \"tags\": c.tags } FROM personItem c WHERE (c.id = @p0) AND (c.homeAddress.city = @p1)",
                        List.of("1", "x")),
                () -> assertEquals("SELECT * FROM sub_entity_owner c WHERE c.home_address.city = @p0",
                        where(SNAKE, SubEntityOwner.class, Filters.eq("homeAddress.city", "x"))),
                () -> assertEquals("SELECT * FROM sub_entity_owner c WHERE c[\"homeAddress\"][\"city\"] = 'x'",
                        where(SNAKE, SubEntityOwner.class, Filters.expr("c[\"homeAddress\"][\"city\"] = 'x'"))),
                () -> assertEquals("SELECT * FROM column_address_owner c WHERE c.home_address.city = @p0",
                        where(SNAKE, ColumnAddressOwner.class, Filters.eq("homeAddress.city", "x"))),
                () -> assertEquals("SELECT VALUE { \"id\": c.id, \"homeAddress\": c.home_address } FROM column_address_owner c",
                        select(SNAKE, ColumnAddressOwner.class, "id", "homeAddress")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class,
                        () -> snakeExecutor.streamItems(List.of("id", "homeAddress.city"), null, SubEntityOwner.class)).getMessage().contains("@Column")),
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> snakeExecutor.streamItems(List.of("homeAddress"), null, SubEntityOwner.class))
                                .getMessage()
                                .contains("bracket accessor")));
    }

    @Test
    void subEntityPathFollowsNamingPolicyColumnNamesAndRawExpressions() {
        assertAll(
                () -> assertQuery(SNAKE, PersonItem.class, null, Filters.and(Filters.eq("homeAddress.zipCode", 1), Filters.eq("id", "1")),
                        "SELECT * FROM person_item c WHERE (c.home_address.zip_code = @p0) AND (c.id = @p1)", List.of(1, "1")),
                () -> assertQuery(SCREAMING, PersonItem.class, null, Filters.eq("homeAddress.zipCode", 1),
                        "SELECT * FROM PERSON_ITEM c WHERE c.HOME_ADDRESS.ZIP_CODE = @p0", List.of(1)),
                () -> assertQuery(SNAKE, PersonItem.class, null,
                        Filters.and(Filters.eq("homeAddress.street", "s"), Filters.eq("homeAddress.houseNo", 2), Filters.eq("homeAddress.value", 3),
                                Filters.eq("homeAddress.rate", 4), Filters.eq("homeAddress.lat", 5)),
                        "SELECT * FROM person_item c WHERE (c.home_address.streetName = @p0) AND (c.home_address[\"house-no\"] = @p1)"
                                + " AND (c.home_address[\"value\"] = @p2) AND (c.home_address[\"1.5\"] = @p3) AND (c.home_address.geo.lat = @p4)",
                        List.of("s", 2, 3, 4, 5)),
                () -> assertQuery(CAMEL, ReservedPathItem.class, null, Filters.eq("order.city", "x"),
                        "SELECT * FROM reservedPathItem c WHERE c[\"order\"].city = @p0", List.of("x")),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.eq("homeAddress.country.isoCode", "x"),
                        "SELECT * FROM personItem c WHERE c.homeAddress.country.isoCode = @p0", List.of("x")),
                () -> assertQuery(SNAKE, PersonItem.class, null, Filters.eq("homeAddress.country.isoCode", "x"),
                        "SELECT * FROM person_item c WHERE c.home_address.country.iso_code = @p0", List.of("x")),
                () -> assertQuery(CAMEL, PersonItem.class, null,
                        Filters.expr("homeAddress.city = 'x' AND UPPER(workAddress.city) = 'Y' AND homeAddress.city IS NULL"),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city = 'x' AND UPPER(c.workAddress.city) = 'Y' AND IS_NULL(c.homeAddress.city)",
                        List.of()),
                () -> assertQuery(SNAKE, PersonItem.class, null, Filters.expr("homeAddress.zipCode > 1 AND homeAddress.houseNo = 2"),
                        "SELECT * FROM person_item c WHERE c.home_address.zip_code > 1 AND c.home_address[\"house-no\"] = 2", List.of()),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.expr("(flag ? homeAddress.city : id) = 'a'"),
                        "SELECT * FROM personItem c WHERE (c.flag ? c.homeAddress.city : c.id) = 'a'", List.of()),
                () -> assertQuery(CAMEL, PersonItem.class, null,
                        Filters.expr("c.homeAddress.city = 'x' AND c[\"homeAddress\"][\"city\"] = 'x' AND homeAddress.other = 1 AND homeAddress[\"city\"] = 2"),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city = 'x' AND c[\"homeAddress\"][\"city\"] = 'x' AND c.homeAddress.other = 1"
                                + " AND c.homeAddress[\"city\"] = 2",
                        List.of()),
                () -> assertQuery(CAMEL, PersonItem.class, null,
                        Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t = c.homeAddress.city AND t != ?", List.of("z"))),
                        "SELECT * FROM personItem c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t = c.homeAddress.city AND t != @p0)", List.of("z")));
    }

    @Test
    void nestedColumnNameStartingWithAliasContinuesNestedPath() {
        for (final NamingPolicy policy : POLICIES) {
            final String from = policy == CAMEL ? "aliasItem" : policy == SNAKE ? "alias_item" : "ALIAS_ITEM";
            final String home = policy == SCREAMING ? "c.HOME" : "c.home";

            assertAll(policy.name(), () -> assertQuery(policy, AliasItem.class, null,
                    Filters.and(Filters.eq("home.first", "a"), Filters.eq("home.geoCity", "b"), Filters.eq("home.lat", 1), Filters.eq("home.cee", 2),
                            Filters.eq("home.second", 3), Filters.eq("home.deep", 4)),
                    "SELECT * FROM " + from + " c WHERE (" + home + "[\"first.name\"] = @p0) AND (" + home + ".geo.city = @p1) AND (" + home
                            + ".geo.lat = @p2) AND (" + home + ".c = @p3) AND (" + home + "['second name'] = @p4) AND (" + home + ".a[\"b.c\"].d = @p5)",
                    List.of("a", "b", 1, 2, 3, 4)),
                    () -> assertQuery(policy, AliasItem.class, null,
                            Filters.expr("home.first = 'a' AND c.home.geoCity = 'b' AND UPPER(home.first) = 'A' AND home.lat > 1"),
                            "SELECT * FROM " + from + " c WHERE " + home + "[\"first.name\"] = 'a' AND " + home + ".geo.city = 'b' AND UPPER(" + home
                                    + "[\"first.name\"]) = 'A' AND " + home + ".geo.lat > 1",
                            List.of()),
                    () -> assertQuery(policy, AliasItem.class, null, Filters.and(Filters.eq("first", "a"), Filters.eq("geoCity", "b"), Filters.eq("lat", 1)),
                            "SELECT * FROM " + from + " c WHERE (c[\"first.name\"] = @p0) AND (c.geo.city = @p1) AND (c.geo.lat = @p2)", List.of("a", "b", 1)),
                    () -> assertQuery(policy, AliasHome.class, null, Filters.and(Filters.eq("first", "a"), Filters.eq("geoCity", "b"), Filters.eq("lat", 1)),
                            "SELECT * FROM " + (policy == CAMEL ? "aliasHome" : policy == SNAKE ? "alias_home" : "ALIAS_HOME")
                                    + " c WHERE (c[\"first.name\"] = @p0) AND (c.geo.city = @p1) AND (c.geo.lat = @p2)",
                            List.of("a", "b", 1)));
        }
    }

    @Test
    void neighboursOfSubEntityPath() {
        assertAll(
                () -> assertQuery(SNAKE, PersonItem.class, null, Filters.and(Filters.eq("billingInfo", "x"), Filters.eq("billingInfo.city", "y")),
                        "SELECT * FROM person_item c WHERE (c.billing_info = @p0) AND (c.billing_info.city = @p1)", List.of("x", "y")),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.and(Filters.eq("office.city", "x"), Filters.eq("hq.city", "y")),
                        "SELECT * FROM personItem c WHERE (c.office.city = @p0) AND (c.hq.city = @p1)", List.of("x", "y")),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.eq("hidden.city", "x"), "SELECT * FROM personItem c WHERE c.hidden.city = @p0",
                        List.of("x")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> camelExecutor.streamItems(Filters.isNull("homeAddress"), PersonItem.class))
                        .getMessage()
                        .startsWith("Cannot use 'homeAddress' in a condition: property 'homeAddress' of PersonItem is a bean-typed")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class,
                        () -> camelExecutor.streamItems(List.of("homeAddress.city"), Filters.eq("homeAddress.city", "x"), PersonItem.class)).getMessage()
                                .startsWith("Cannot select 'homeAddress.city'")),
                () -> assertQuery(SNAKE, RichAddress.class, List.of("zipCode"), Filters.eq("street", "s"),
                        "SELECT VALUE { \"zipCode\": c.zip_code } FROM rich_address c WHERE c.streetName = @p0", List.of("s")));
    }

    @Test
    void conditionOnWholeSubEntityPropertyIsRejectedIncludingWhereWrapper() throws Exception {
        assertAll(() -> assertWholeSubEntityRejected(CAMEL, Filters.isNull("homeAddress"), "homeAddress", "homeAddress"),
                () -> assertWholeSubEntityRejected(CAMEL, Filters.eq("homes", "x"), "homes", "homes"),
                // the accessor of the advice names the member as the documents have it, since it is sent as written
                () -> assertWholeSubEntityRejected(SNAKE, Filters.isNotNull("HOMEADDRESS"), "HOMEADDRESS", "homeAddress", "home_address"),
                () -> assertWholeSubEntityRejected(SCREAMING, Filters.eq("hq", "x"), "hq", "office", "OFFICE"),
                () -> assertWholeSubEntityRejected(CAMEL, Filters.or(Filters.eq("id", "1"), Filters.not(Filters.isNull("homes"))), "homes", "homes"),
                () -> assertWholeSubEntityRejected(CAMEL, Filters.between("homeAddress", 1, 2), "homeAddress", "homeAddress"),
                () -> assertWholeSubEntityRejected(CAMEL, Filters.in("homeAddress", List.of(1, 2)), "homeAddress", "homeAddress"),
                () -> assertWholeSubEntityRejected(CAMEL, Filters.in("homeAddress", Filters.subQuery("SELECT VALUE 1")), "homeAddress", "homeAddress"),
                () -> assertEquals("SELECT * FROM wholeSubEntityItem c WHERE (c.work = @p0) AND (c.tags = @p1)",
                        where(CAMEL, WholeSubEntityItem.class, Filters.and(Filters.eq("work", "x"), Filters.eq("tags", "y")))),
                () -> assertEquals("SELECT * FROM wholeSubEntityItem c WHERE c.homeAddress.city = @p0",
                        where(CAMEL, WholeSubEntityItem.class, Filters.eq("homeAddress.city", "x"))),
                () -> assertEquals(
                        "SELECT * FROM wholeSubEntityItem c WHERE (IS_NULL(c.homeAddress)) AND (EXISTS (SELECT VALUE t FROM t IN c.homes WHERE t.city = @p0))",
                        where(CAMEL, WholeSubEntityItem.class, Filters.and(Filters.expr("homeAddress IS NULL"),
                                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.homes WHERE t.city = ?", List.of("x")))))));

        final IllegalArgumentException whereError = assertThrows(IllegalArgumentException.class,
                () -> snakeExecutor.streamItems(Filters.where(Filters.isNull("items")), Shipment.class));
        assertTrue(whereError.getMessage().contains("items"), whereError::getMessage);
        final Method check = CosmosContainerExecutor.class.getDeclaredMethod("checkNoSubEntityCondition", Class.class, Condition.class, NamingPolicy.class);
        check.setAccessible(true);
        assertNull(check.invoke(null, Shipment.class, Filters.where(Filters.isNull("id")), SNAKE));
    }

    @Test
    void projectionRejectsSubEntityPathAndWholePropertyAndHandlesNonColumn() {
        assertAll(() -> assertSubEntityHomeRejected("home.city", "id", "home.city"), () -> assertSubEntityHomeRejected("home", "home"),
                () -> assertSubEntityHomeRejected(" home.zip ", "id", " home.zip "),
                () -> assertEquals("SELECT VALUE { \"id\": c.id, \"home\": c.home } FROM columnHomeItem c", select(CAMEL, ColumnHomeItem.class, "id", "home")),
                () -> assertEquals("SELECT VALUE { \"home.city\": c.home.city } FROM columnHomeItem c", select(CAMEL, ColumnHomeItem.class, "home.city")),
                () -> assertEquals("SELECT VALUE { \"id\": c.id, \"c[\\\"home\\\"][\\\"city\\\"]\": c[\"home\"][\"city\"] } FROM subEntityHomeItem c",
                        select(CAMEL, SubEntityHomeItem.class, "id", "c[\"home\"][\"city\"]")),
                () -> assertEquals("SELECT * FROM subEntityHomeItem c WHERE c.home.city = @p0",
                        where(CAMEL, SubEntityHomeItem.class, Filters.eq("home.city", "x"))),
                () -> assertSubEntityItemRejected(CAMEL, "UPPER(home.city)", "home"), () -> assertSubEntityItemRejected(CAMEL, "IS_DEFINED(home.city)", "home"),
                () -> assertSubEntityItemRejected(CAMEL, "flag ? home.city : id", "home"), () -> assertSubEntityItemRejected(CAMEL, "{k: home.city}", "home"),
                () -> assertSubEntityItemRejected(CAMEL, "id + home.zip", "home"), () -> assertSubEntityItemRejected(CAMEL, "c.home.city", "home"),
                () -> assertSubEntityItemRejected(CAMEL, "c. home.city", "home"), () -> assertSubEntityItemRejected(CAMEL, "IIF(flag, other.zip, id)", "other"),
                () -> assertSubEntityItemRejected(SCREAMING, "UPPER(home.city)", "home", "HOME"),
                () -> assertSubEntityItemRejected(SNAKE, "c.home.city", "home"), () -> assertSubEntityItemRejected(CAMEL, "Home", "home"),
                () -> assertSubEntityItemRejected(CAMEL, "h2", "other"),
                // @NonColumn sub-entity suggests only bracket accessor
                () -> assertEquals("Cannot use 'hidden' in a condition: property 'hidden' of NonColumnItem is a bean-typed (sub-entity) property,"
                        + " which the SQL builder expands into the sub-entity class's column list, a condition Cosmos DB rejects. 'hidden' is @NonColumn,"
                        + " which does not stop that, so write the condition with the bracket accessor, for example Filters.expr(\"IS_NULL(c[\\\"hidden\\\"])\")",
                        assertThrows(IllegalArgumentException.class, () -> camelExecutor.streamItems(Filters.eq("hidden", 1), NonColumnItem.class))
                                .getMessage()),
                () -> assertEquals(
                        "Cannot select 'hidden': property 'hidden' of NonColumnItem is a bean-typed (sub-entity) property, which the"
                                + " SQL builder renders through the sub-entity class's table name, so the projection would silently yield no value. 'hidden' is"
                                + " @NonColumn, which does not stop that, so select the path with the bracket accessor, for example c[\"hidden\"]",
                        assertThrows(IllegalArgumentException.class, () -> camelExecutor.streamItems(List.of("id", "hidden"), null, NonColumnItem.class))
                                .getMessage()),
                () -> assertEquals("SELECT VALUE { \"hidden.city\": c.hidden.city } FROM nonColumnItem c", select(CAMEL, NonColumnItem.class, "hidden.city")),
                // Deep sub-entity column rejected, ending at nested bean or collection sent as document path
                () -> assertTrue(selectionRejection(CAMEL, Person.class, "homeAddress.country.isoCode")
                        .startsWith("Cannot select 'homeAddress.country.isoCode': property 'homeAddress' of Person is a bean-typed (sub-entity) property")),
                () -> assertEquals(
                        "SELECT VALUE { \"homeAddress.country\": c.homeAddress.country, \"homeAddress.phones\": c.homeAddress.phones } FROM person c",
                        select(CAMEL, Person.class, "homeAddress.country", "homeAddress.phones")),
                () -> assertEquals("SELECT VALUE { \"homeAddress.country\": c.home_address.country } FROM person c",
                        select(SNAKE, Person.class, "homeAddress.country")));
    }

    @Test
    void projectionAcceptsPathsBuilderSendsAsWrittenAndChecksSelectionsStartingWithDot() {
        assertAll(() -> assertEquals("SELECT VALUE { \"Home.city\": c.home.city } FROM subEntityItem c", select(CAMEL, SubEntityItem.class, "Home.city")),
                () -> assertEquals("SELECT VALUE { \"home .city\": c.home.city } FROM subEntityItem c", select(CAMEL, SubEntityItem.class, "home .city")),
                () -> assertEquals("SELECT VALUE { \"home.city.x\": c.home.city.x } FROM subEntityItem c", select(CAMEL, SubEntityItem.class, "home.city.x")),
                () -> assertEquals("SELECT VALUE { \"h2.city\": c.h2.city } FROM subEntityItem c", select(CAMEL, SubEntityItem.class, "h2.city")),
                () -> assertEquals("SELECT VALUE { \"homes[0].city\": c.homes[0].city } FROM subEntityItem c",
                        select(CAMEL, SubEntityItem.class, "homes[0].city")),
                () -> assertSubEntityItemRejected(CAMEL, "[home.city]", "home"), () -> assertSubEntityItemRejected(SNAKE, "[id, home.city]", "home"),
                () -> assertEquals("SELECT VALUE { \"[Home.city, id]\": [c.home.city, c.id] } FROM subEntityItem c",
                        select(CAMEL, SubEntityItem.class, "[Home.city, id]")),
                () -> assertEquals("SELECT VALUE { \"[home, homes]\": [c.home, c.homes] } FROM sub_entity_item c",
                        select(SNAKE, SubEntityItem.class, "[home, homes]")),
                () -> assertEquals("SELECT VALUE { \"'home.city'\": 'home.city' } FROM subEntityItem c", select(CAMEL, SubEntityItem.class, "'home.city'")),
                () -> assertEquals("SELECT VALUE { \"ARRAY_LENGTH(homes)\": ARRAY_LENGTH(c.homes) } FROM subEntityItem c",
                        select(CAMEL, SubEntityItem.class, "ARRAY_LENGTH(homes)")),
                () -> assertEquals("SELECT VALUE { \"meta.home.city\": c.meta.home.city } FROM subEntityItem c",
                        select(CAMEL, SubEntityItem.class, "meta.home.city")),
                () -> assertTrue(selectionRejection(CAMEL, SS.class, ".5 + homeAddress.city")
                        .startsWith("Cannot select '.5 + homeAddress.city': property 'homeAddress' of SS is a bean-typed (sub-entity) property")),
                () -> assertEquals("Cannot select '.5 + homes.city': property 'homes' of SS is a collection or array of beans, and a path through an array"
                        + " has no value in Cosmos DB, so the projection would silently yield no value. Select the array itself with the bracket accessor,"
                        + " c[\"homes\"], and read the members from its elements", selectionRejection(CAMEL, SS.class, ".5 + homes.city")),
                () -> assertTrue(selectionRejection(SNAKE, SS.class, ".5 + arr.city").startsWith("Cannot select '.5 + arr.city': property 'arr' of SS")));
    }

    @Test
    void tableAnnotationColumnFieldsAndNonColumnFieldsControlPathResolution() {
        assertEquals("SELECT * FROM table_plain c WHERE c.home.streetName = @p0",
                where(CAMEL, TableWithEmptyFieldLists.class, Filters.eq("home.street", "Main")));
        assertThrows(IllegalArgumentException.class, () -> camelExecutor.streamItems(Filters.eq("home.more.street", "Main"), TableWithEmptyFieldLists.class));
        assertEquals("SELECT * FROM table_non_col c WHERE c.secret.street = @p0",
                where(CAMEL, TableWithNonColumnFields.class, Filters.eq("secret.street", "Main")));
    }

    // ---- 4. Paths through collections, arrays and iterables of beans ----

    @Test
    void conditionOnPathThroughBeanCollectionIsRejected() {
        final String message = arrayMessage("homes.city", "homes", "PersonItem", "c.homes", "t.city");

        assertAll(() -> assertEquals(message, rejection(CAMEL, PersonItem.class, Filters.eq("homes.city", "x"))),
                () -> assertEquals(message, rejection(CAMEL, PersonItem.class, Filters.or(Filters.eq("id", "1"), Filters.not(Filters.isNull("homes.city"))))),
                () -> assertEquals(message, rejection(CAMEL, PersonItem.class, Filters.in("homes.city", List.of("a", "b")))),
                () -> assertEquals(message, rejection(CAMEL, PersonItem.class, Filters.between("homes.city", "a", "b"))),
                () -> assertEquals(message, rejection(CAMEL, PersonItem.class, Filters.expr("UPPER(homes.city) = 'X'"))),
                () -> assertEquals(message, rejection(CAMEL, PersonItem.class, Filters.expr("c.homes.city = 'x'"))),
                () -> assertEquals(message.replace("c.homes", "c.HOMES").replace("t.city", "t.CITY"),
                        rejection(SCREAMING, PersonItem.class, Filters.eq("homes.city", "x"))),
                () -> assertEquals(arrayMessage("homeAddress.phones.number", "homeAddress.phones", "PersonItem", "c.home_address.phones", "t.number"),
                        rejection(SNAKE, PersonItem.class, Filters.eq("homeAddress.phones.number", "1"))),
                () -> assertQuery(CAMEL, PersonItem.class, null,
                        Filters.and(Filters.expr("homes[0].city = 'x'"),
                                Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.homes WHERE t.city = ?", List.of("x")))),
                        "SELECT * FROM personItem c WHERE (c.homes[0].city = 'x') AND (EXISTS (SELECT VALUE 1 FROM t IN c.homes WHERE t.city = @p0))",
                        List.of("x")),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.expr("ARRAY_LENGTH(homeAddress.phones) > 1"),
                        "SELECT * FROM personItem c WHERE ARRAY_LENGTH(c.homeAddress.phones) > 1", List.of()));
    }

    @Test
    void conditionOnPathThroughBeanArrayIsRejected() {
        final String camel = arrayMessage("homes.city", "homes", "ArrayItem", "c.homes", "t.city");

        assertAll(() -> assertEquals(camel, rejection(CAMEL, ArrayItem.class, Filters.eq("homes.city", "x"))),
                () -> assertEquals(camel, rejection(CAMEL, ArrayItem.class, Filters.or(Filters.eq("id", "1"), Filters.not(Filters.isNull("homes.city"))))),
                () -> assertEquals(camel, rejection(CAMEL, ArrayItem.class, Filters.in("homes.city", List.of("a", "b")))),
                () -> assertEquals(camel, rejection(CAMEL, ArrayItem.class, Filters.between("homes.city", "a", "b"))),
                () -> assertEquals(camel, rejection(CAMEL, ArrayItem.class, Filters.expr("UPPER(homes.city) = 'X'"))),
                () -> assertEquals(camel, rejection(CAMEL, ArrayItem.class, Filters.expr("id = '1' AND c.homes.city = 'x'"))),
                () -> assertEquals(arrayMessage("homes.zipCode", "homes", "ArrayItem", "c.homes", "t.zip_code"),
                        rejection(SNAKE, ArrayItem.class, Filters.eq("homes.zipCode", 1))),
                () -> assertEquals(arrayMessage("homes.zipCode", "homes", "ArrayItem", "c.HOMES", "t.ZIP_CODE"),
                        rejection(SCREAMING, ArrayItem.class, Filters.eq("homes.zipCode", 1))),
                () -> assertEquals(arrayMessage("homeList.city", "homeList", "ArrayItem", "c.homeList", "t.city"),
                        rejection(CAMEL, ArrayItem.class, Filters.eq("homeList.city", "x"))),
                () -> assertEquals(arrayMessage("homeSet.city", "homeSet", "ArrayItem", "c.homeSet", "t.city"),
                        rejection(CAMEL, ArrayItem.class, Filters.eq("homeSet.city", "x"))),
                () -> assertEquals(arrayMessage("homes.city", "homes", "ArrayOnlyItem", "c.homes", "t.city"),
                        rejection(CAMEL, ArrayOnlyItem.class, Filters.eq("homes.city", "x"))),
                () -> assertEquals(arrayMessage("homes.city", "homes", "ArrayOnlyItem", "c.homes", "t.city"),
                        rejection(SNAKE, ArrayOnlyItem.class, Filters.expr("homes.city IS NULL"))));
    }

    @Test
    void nestedPathThroughBeanArrayAndEndingAtBeanOrArrayIsRejected() {
        assertAll(
                () -> assertEquals(arrayMessage("main.phoneArr.areaCode", "main.phoneArr", "ArrayItem", "c.main.phone_arr", "t.area_code"),
                        rejection(SNAKE, ArrayItem.class, Filters.eq("main.phoneArr.areaCode", 1))),
                () -> assertEquals(arrayMessage("main.phoneArr.areaCode", "main.phoneArr", "ArrayItem", "c.main.phoneArr", "t.areaCode"),
                        rejection(CAMEL, ArrayItem.class, Filters.expr("c.main.phoneArr.areaCode > 1"))),
                () -> assertEquals(
                        subQueryMessage("homes.phoneArr.areaCode", "homes", "ArrayItem",
                                "SELECT VALUE 1 FROM t IN c.homes WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.phone_arr WHERE t2.area_code = ?)"),
                        rejection(SNAKE, ArrayItem.class, Filters.eq("homes.phoneArr.areaCode", 1))),
                () -> assertEquals(
                        subQueryMessage("homes.phones.areaCode", "homes", "ArrayItem",
                                "SELECT VALUE 1 FROM t IN c.homes WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.phones WHERE t2.area_code = ?)"),
                        rejection(SNAKE, ArrayItem.class, Filters.eq("homes.phones.areaCode", 1))),
                () -> assertEquals(
                        subQueryMessage("homeList.phoneArr.ext", "homeList", "ArrayItem",
                                "SELECT VALUE 1 FROM t IN c.HOME_LIST WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.PHONE_ARR WHERE t2.no = ?)"),
                        rejection(SCREAMING, ArrayItem.class, Filters.eq("homeList.phoneArr.ext", 1))),
                () -> assertEquals(
                        subQueryMessage("levels.next.levels.levels.houseNo", "levels", "Level",
                                "SELECT VALUE 1 FROM t IN c.levels WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.next.levels WHERE EXISTS (SELECT VALUE 1"
                                        + " FROM t3 IN t2.levels WHERE t3[\\\"house-no\\\"] = ?))"),
                        rejection(CAMEL, Level.class, Filters.eq("levels.next.levels.levels.houseNo", 1))),
                () -> assertEquals(arrayMessage("homes.country.isoCode", "homes", "ArrayItem", "c.homes", "t.country.iso_code"),
                        rejection(SNAKE, ArrayItem.class, Filters.eq("homes.country.isoCode", "x"))));

        for (final NamingPolicy namingPolicy : POLICIES) {
            for (final String array : List.of("homes", "homeList", "homeSet")) {
                final String path = array + ".country";
                final String name = path + " under " + namingPolicy;

                assertTrue(rejection(namingPolicy, ArrayItem.class, Filters.isNull(path))
                        .startsWith("Cannot use '" + path + "' in a condition: property '" + array + "' of ArrayItem is a collection or array of beans"), name);
                assertTrue(rejection(namingPolicy, ArrayItem.class, Filters.isNotNull(array + ".phones"))
                        .startsWith("Cannot use '" + array + ".phones' in a condition: property '" + array + "'"), name);
                assertTrue(rejection(namingPolicy, ArrayItem.class, Filters.expr("ARRAY_LENGTH(" + array + ".phoneArr) > 1"))
                        .startsWith("Cannot use '" + array + ".phoneArr' in a condition"), name);
                assertTrue(selectionRejection(namingPolicy, ArrayItem.class, path).startsWith("Cannot select '" + path + "'"), name);
            }

            assertTrue(rejection(namingPolicy, ArrayItem.class, Filters.isNull("main.phones.number")).startsWith("Cannot use 'main.phones.number'"),
                    namingPolicy.name());
        }

        assertQuery(CAMEL, ArrayItem.class, null, Filters.and(Filters.expr("IS_DEFINED(main.country)"), Filters.expr("ARRAY_LENGTH(main.phones) > 1")),
                "SELECT * FROM arrayItem c WHERE (IS_DEFINED(c.main.country)) AND (ARRAY_LENGTH(c.main.phones) > 1)", List.of());
    }

    @Test
    void neighboursOfBeanArrayPath() {
        assertAll(
                () -> assertQuery(SNAKE, ArrayItem.class, List.of("id", "homes"),
                        Filters.and(Filters.isNotNull("homes"), Filters.expr("ARRAY_LENGTH(homes) > 1 AND homes[0].zipCode = 2")),
                        "SELECT VALUE { \"id\": c.id, \"homes\": c.homes } FROM array_item c WHERE (NOT IS_NULL(c.homes)) AND (ARRAY_LENGTH(c.homes) > 1"
                                + " AND c.homes[0].zip_code = 2)",
                        List.of()),
                () -> assertQuery(CAMEL, ArrayItem.class, null,
                        Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.homes WHERE t.city = ?", List.of("x"))),
                        "SELECT * FROM arrayItem c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.homes WHERE t.city = @p0)", List.of("x")),
                () -> assertQuery(CAMEL, ArrayItem.class, null, Filters.and(Filters.eq("homes.other", 1), Filters.eq("main.phoneArr.other", 2)),
                        "SELECT * FROM arrayItem c WHERE (c.homes.other = @p0) AND (c.main.phoneArr.other = @p1)", List.of(1, 2)),
                () -> assertQuery(SNAKE, ArrayItem.class, null,
                        Filters.and(Filters.eq("colHomes.zipCode", 1), Filters.eq("hiddenHomes.zipCode", 2), Filters.eq("tags.zipCode", 3)),
                        "SELECT * FROM array_item c WHERE (c.col_homes.zip_code = @p0) AND (c.hidden_homes.zip_code = @p1) AND (c.tags.zip_code = @p2)",
                        List.of(1, 2, 3)),
                () -> assertQuery(SNAKE, ArrayItem.class, null, Filters.and(Filters.eq("optHome.zipCode", 1), Filters.eq("homeMap.k.zipCode", 2)),
                        "SELECT * FROM array_item c WHERE (c.opt_home.zip_code = @p0) AND (c.home_map.k.zip_code = @p1)", List.of(1, 2)),
                () -> assertQuery(SNAKE, ArrayItem.class, null, Filters.eq("main.zipCode", 1), "SELECT * FROM array_item c WHERE c.main.zip_code = @p0",
                        List.of(1)),
                () -> assertQuery(CAMEL, ArrayOnlyItem.class, List.of("id"), Filters.eq("id", "1"),
                        "SELECT VALUE { \"id\": c.id } FROM arrayOnlyItem c WHERE c.id = @p0", List.of("1")));
    }

    @Test
    void selectionOfPathThroughBeanArrayOrCollectionNamesWorkingAdvice() {
        final String arrayItemMsg = "Cannot select '%s': property 'homes' of ArrayItem is a collection or array of beans, and a path through an array has no"
                + " value in Cosmos DB, so the projection would silently yield no value. Select the array itself with the bracket accessor, c[\"homes\"], and read the members from"
                + " its elements";

        assertAll(() -> assertEquals(String.format(arrayItemMsg, "homes.city"), selectionRejection(CAMEL, ArrayItem.class, "homes.city")),
                () -> assertEquals(String.format(arrayItemMsg, "UPPER(c.homes.city)"),
                        assertThrows(IllegalArgumentException.class, () -> snakeExecutor.streamItems(List.of("UPPER(c.homes.city)"), null, ArrayItem.class))
                                .getMessage()),
                () -> assertQuery(CAMEL, ArrayItem.class, List.of("homes[0].city"), null,
                        "SELECT VALUE { \"homes[0].city\": c.homes[0].city } FROM arrayItem c", List.of()),
                () -> assertEquals(personArraySelectionMessage("homes.city", "homes", "c[\"homes\"]"), selectionRejection(CAMEL, Person.class, "homes.city")),
                () -> assertEquals(personArraySelectionMessage("homes.City", "homes", "c[\"homes\"]"), selectionRejection(CAMEL, Person.class, "homes.City")),
                () -> assertEquals(personArraySelectionMessage("UPPER(c.homes.city)", "homes", "c[\"HOMES\"]"),
                        selectionRejection(SCREAMING, Person.class, "UPPER(c.homes.city)")),
                () -> assertEquals(personArraySelectionMessage("homeAddress.phones.areaCode", "homeAddress.phones", "c[\"home_address\"][\"phones\"]"),
                        selectionRejection(SNAKE, Person.class, "homeAddress.phones.areaCode")),
                () -> assertEquals(personArraySelectionMessage("homeArr.city", "homeArr", "c[\"home_arr\"]"),
                        selectionRejection(SNAKE, Person.class, "homeArr.city")),
                () -> assertEquals("SELECT VALUE { \"c[\\\"homes\\\"]\": c[\"homes\"], \"c[\\\"homeArr\\\"]\": c[\"homeArr\"] } FROM person c",
                        select(CAMEL, Person.class, "c[\"homes\"]", "c[\"homeArr\"]")),
                () -> assertEquals("SELECT VALUE { \"c[\\\"home_address\\\"][\\\"phones\\\"]\": c[\"home_address\"][\"phones\"] } FROM person c",
                        select(SNAKE, Person.class, "c[\"home_address\"][\"phones\"]")),
                () -> assertEquals("SELECT VALUE { \"c[\\\"HOMES\\\"]\": c[\"HOMES\"] } FROM PERSON c", select(SCREAMING, Person.class, "c[\"HOMES\"]")),
                () -> assertTrue(selectionRejection(CAMEL, Person.class, "homes")
                        .startsWith("Cannot select 'homes': property 'homes' of Person is a bean-typed (sub-entity) property")),
                () -> assertTrue(selectionRejection(CAMEL, Person.class, "homeAddress.city")
                        .startsWith("Cannot select 'homeAddress.city': property 'homeAddress' of Person is a bean-typed (sub-entity) property")));
    }

    @Test
    void pathsInArrayLiteralAndAfterGluedColonAreMappedOrRejected() {
        final String condition = arrayMessage("homes.city", "homes", "Person", "c.homes", "t.city");

        assertAll(() -> assertEquals(condition, rejection(CAMEL, Person.class, Filters.expr("ARRAY_CONTAINS([homes.city], 'x')"))),
                () -> assertEquals(condition, rejection(CAMEL, Person.class, Filters.expr("(id = 'a' ? id:homes.city) = 'x'"))),
                () -> assertEquals(condition.replace("homes", "homeArr"), rejection(CAMEL, Person.class, Filters.expr("[id, homeArr.city] = tags"))),
                () -> assertEquals(personArraySelectionMessage("[homes.city]", "homes", "c[\"homes\"]"),
                        selectionRejection(CAMEL, Person.class, "[homes.city]")),
                () -> assertEquals("SELECT * FROM person c WHERE [c.home_address.zip_code] = ['1'] AND (c.flag ? 1:c.home_address.city) = 'x'",
                        where(SNAKE, Person.class, Filters.expr("[homeAddress.zipCode] = ['1'] AND (flag ? 1:homeAddress.city) = 'x'"))),
                () -> assertTrue(selectionRejection(SNAKE, Person.class, "[homeAddress.zipCode]")
                        .startsWith("Cannot select '[homeAddress.zipCode]': property 'homeAddress' of Person is a bean-typed (sub-entity) property")));
    }

    @Test
    void rejectionExampleNamesMemberAsDocumentHasIt() {
        assertAll(
                () -> assertEquals(arrayMessage("homeList.zipCode", "homeList", "ArrayItem", "c.home_list", "t.zip_code"),
                        rejection(SNAKE, ArrayItem.class, Filters.eq("homeList.zipCode", 1))),
                () -> assertEquals(arrayMessage("homeList.zipCode", "homeList", "ArrayItem", "c.HOME_LIST", "t.ZIP_CODE"),
                        rejection(SCREAMING, ArrayItem.class, Filters.eq("homeList.zipCode", 1))),
                () -> assertEquals(arrayMessage("homeList.zipCode", "homeList", "ArrayItem", "c.homeList", "t.zipCode"),
                        rejection(CAMEL, ArrayItem.class, Filters.eq("homeList.zipCode", 1))),
                () -> assertEquals(arrayMessage("homeList.street", "homeList", "ArrayItem", "c.home_list", "t.streetName"),
                        rejection(SNAKE, ArrayItem.class, Filters.eq("homeList.street", "s"))),
                () -> assertEquals(arrayMessage("homeList.houseNo", "homeList", "ArrayItem", "c.home_list", "t[\\\"house-no\\\"]"),
                        rejection(SNAKE, ArrayItem.class, Filters.eq("homeList.houseNo", 1))),
                () -> assertEquals(arrayMessage("homeList.lat", "homeList", "ArrayItem", "c.home_list", "t.geo.lat"),
                        rejection(SNAKE, ArrayItem.class, Filters.eq("homeList.lat", 1))),
                () -> assertEquals(arrayMessage("homeList.first", "homeList", "ArrayItem", "c.home_list", "t[\\\"first.name\\\"]"),
                        rejection(SNAKE, ArrayItem.class, Filters.eq("homeList.first", "a"))),
                () -> assertEquals(arrayMessage("homeList.value", "homeList", "ArrayItem", "c.homeList", "t[\\\"value\\\"]"),
                        rejection(CAMEL, ArrayItem.class, Filters.eq("homeList.value", 1))),
                () -> assertEquals(arrayMessage("order.phones.number", "order.phones", "ReservedPathItem", "c[\\\"order\\\"].phones", "t.number"),
                        rejection(CAMEL, ReservedPathItem.class, Filters.eq("order.phones.number", "1"))),
                () -> assertEquals(arrayMessage("homeList.country.isoCode", "homeList", "ArrayItem", "c.home_list", "t.country.iso_code"),
                        rejection(SNAKE, ArrayItem.class, Filters.eq("homeList.country.isoCode", "x"))),
                () -> assertEquals(arrayMessage("main.phones.areaCode", "main.phones", "ArrayItem", "c.main.phones", "t.area_code"),
                        rejection(SNAKE, ArrayItem.class, Filters.eq("main.phones.areaCode", 1))),
                () -> assertEquals(arrayMessage("main.phones.ext", "main.phones", "ArrayItem", "c.MAIN.PHONES", "t.no"),
                        rejection(SCREAMING, ArrayItem.class, Filters.eq("main.phones.ext", 1))));
    }

    @Test
    void quotedArrayPathLiteralAndControlCharOrMarkerLikeUserText() {
        for (final String literal : List.of("'it''s items.id'", "'it\\'s items.id'")) {
            final String sql = select(SNAKE, Shipment.class, "CONCAT(" + literal + ", id)");
            assertTrue(sql.contains("CONCAT(" + literal + ", c.id)"), sql);
        }

        final String personMsg = arrayMessage("homes.city", "homes", "PersonItem", "c.homes", "t.city");
        final String marker = "\u0001homes\u0001city\u0001";

        assertAll(
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.expr("id = 'a\u0001b'"), "SELECT * FROM personItem c WHERE c.id = 'a\u0001b'",
                        List.of()),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.expr("id = '\u0001'"), "SELECT * FROM personItem c WHERE c.id = '\u0001'", List.of()),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.expr("id = '\u0001a\u0001b\u0001'"),
                        "SELECT * FROM personItem c WHERE c.id = '\u0001a\u0001b\u0001'", List.of()),
                () -> assertQuery(CAMEL, DecimalItem.class, null, Filters.expr("id = '\u0001' AND x > 1.5"),
                        "SELECT * FROM decimalItem c WHERE c.id = '\u0001' AND c.x > 1.5", List.of()),
                () -> assertQuery(CAMEL, PersonItem.class, null, Filters.eq("id", "a\u0001b"), "SELECT * FROM personItem c WHERE c.id = @p0",
                        List.of("a\u0001b")),
                () -> assertEquals(personMsg, rejection(CAMEL, PersonItem.class, Filters.expr("id = '\u0001' AND homes.city = 1"))),
                () -> assertEquals(personMsg,
                        rejection(CAMEL, PersonItem.class, Filters.and(Filters.expr("id = 'a\u0001b\u0001c'"), Filters.eq("homes.city", "x")))),
                () -> assertQuery(CAMEL, MarkerItem.class, List.of("ctl", "id"),
                        Filters.and(Filters.eq("ctl", "x"), Filters.expr("ctl IS NULL OR spelled = 1")),
                        "SELECT VALUE { \"ctl\": c[\"\\u0001foo\"], \"id\": c.id } FROM markerItem c WHERE (c[\"\\u0001foo\"] = @p0)"
                                + " AND (IS_NULL(c[\"\\u0001foo\"]) OR c[\"\\u0001homes\\u0001city\\u0001\"] = 1)",
                        List.of("x")),
                () -> assertQuery(SNAKE, MarkerItem.class, null, Filters.eq("spelled", 1),
                        "SELECT * FROM marker_item c WHERE c[\"\\u0001homes\\u0001city\\u0001\"] = @p0", List.of(1)),
                () -> assertQuery(CAMEL, MarkerItem.class, null, Filters.expr("id = '" + marker + "'"),
                        "SELECT * FROM markerItem c WHERE c.id = '" + marker + "'", List.of()),
                () -> assertQuery(CAMEL, MarkerItem.class, null, Filters.expr("id = 'x" + marker + "y' AND home.city = \"" + marker + "\""),
                        "SELECT * FROM markerItem c WHERE c.id = 'x" + marker + "y' AND c.home.city = \"" + marker + "\"", List.of()),
                () -> assertQuery(CAMEL, MarkerItem.class, null,
                        Filters.and(Filters.eq("id", marker),
                                Filters.exists(Filters.subQuery(
                                        "SELECT VALUE 1 FROM t IN c.homes WHERE t.city = '" + marker + "' /* " + marker + " */ AND t.x = ?", List.of(marker)))),
                        "SELECT * FROM markerItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE 1 FROM t IN c.homes WHERE t.city = '" + marker
                                + "'   AND t.x = @p1))",
                        List.of(marker, marker)),
                () -> assertQuery(CAMEL, MarkerItem.class, null, Filters.expr("id = '<path through an array of beans>'"),
                        "SELECT * FROM markerItem c WHERE c.id = '<path through an array of beans>'", List.of()),
                () -> assertEquals(arrayMessage("homes.city", "homes", "MarkerItem", "c.homes", "t.city"),
                        rejection(CAMEL, MarkerItem.class, Filters.expr("id = '" + marker + "' AND homes.city = 1"))),
                () -> assertEquals(arrayMessage("homes.city", "homes", "MarkerItem", "c.homes", "t.city"),
                        rejection(CAMEL, MarkerItem.class, Filters.and(Filters.eq("ctl", marker), Filters.eq("homes.city", "x")))));
    }

    @Test
    void pathThroughSelfReferentialArrayOrCollectionIsRejectedAndNeighboursWork() {
        assertAll(
                () -> assertEquals(arrayMessage("children.id", "children", "Node", "c.children", "t.id"),
                        rejection(CAMEL, Node.class, Filters.eq("children.id", "x"))),
                () -> assertEquals(arrayMessage("children.id", "children", "Node", "c.children", "t.id"),
                        rejection(CAMEL, Node.class, Filters.expr("id = '1' AND UPPER(c.children.id) = 'X'"))),
                () -> assertEquals(arrayMessage("children.zipCode", "children", "Node", "c.CHILDREN", "t.ZIP_CODE"),
                        rejection(SCREAMING, Node.class, Filters.in("children.zipCode", List.of(1, 2)))),
                () -> assertEquals(
                        subQueryMessage("children.children.zipCode", "children", "Node",
                                "SELECT VALUE 1 FROM t IN c.children WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.children WHERE t2.zip_code = ?)"),
                        rejection(SNAKE, Node.class, Filters.eq("children.children.zipCode", 1))),
                () -> assertEquals(arrayMessage("parent.children.id", "parent.children", "Node", "c.parent.children", "t.id"),
                        rejection(CAMEL, Node.class, Filters.eq("parent.children.id", "x"))),
                () -> assertEquals(
                        arrayMessage("parent.parent.children.parent.id", "parent.parent.children", "Node", "c.parent.parent.children", "t.parent.id"),
                        rejection(CAMEL, Node.class, Filters.eq("parent.parent.children.parent.id", "x"))),
                () -> assertEquals(arrayMessage("more.id", "more", "Node", "c.more", "t.id"), rejection(CAMEL, Node.class, Filters.eq("more.id", "x"))),
                () -> assertEquals(
                        subQueryMessage("more.children.id", "more", "Node",
                                "SELECT VALUE 1 FROM t IN c.more WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.children WHERE t2.id = ?)"),
                        rejection(CAMEL, Node.class, Filters.isNull("more.children.id"))),
                () -> assertEquals(
                        "Cannot select 'children.id': property 'children' of Node is a collection or array of beans, and a path through an array has no"
                                + " value in Cosmos DB, so the projection would silently yield no value. Select the array itself with the bracket"
                                + " accessor, c[\"children\"], and read the members from its elements",
                        selectionRejection(CAMEL, Node.class, "children.id")),
                () -> assertEquals(
                        "Cannot select 'LOWER(c.parent.more.id)': property 'parent.more' of Node is a collection or array of beans, and a path through an"
                                + " array has no value in Cosmos DB, so the projection would silently yield no value. Select the array itself with the bracket"
                                + " accessor, c[\"parent\"][\"more\"], and read the members from its elements",
                        selectionRejection(SNAKE, Node.class, "LOWER(c.parent.more.id)")),
                () -> assertEquals(arrayMessage("kids.id", "kids", "SelfArrayOnly", "c.kids", "t.id"),
                        rejection(CAMEL, SelfArrayOnly.class, Filters.eq("kids.id", "x"))),
                () -> assertEquals(subQueryMessage("kids.kids.kids.id", "kids", "SelfArrayOnly",
                        "SELECT VALUE 1 FROM t IN c.kids WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.kids WHERE EXISTS (SELECT VALUE 1 FROM t3 IN"
                                + " t2.kids WHERE t3.id = ?))"),
                        rejection(SNAKE, SelfArrayOnly.class, Filters.expr("kids.kids.kids.id = 1"))),
                () -> assertQuery(CAMEL, Node.class, null, Filters.and(Filters.eq("parent.id", "a"), Filters.eq("parent.parent.id", "b")),
                        "SELECT * FROM node c WHERE (c.parent.id = @p0) AND (c.parent.parent.id = @p1)", List.of("a", "b")),
                () -> assertQuery(SNAKE, Node.class, null, Filters.expr("parent.zipCode = 1 AND c.parent.parent.zipCode = 2"),
                        "SELECT * FROM node c WHERE c.parent.zip_code = 1 AND c.parent.parent.zip_code = 2", List.of()),
                () -> assertQuery(CAMEL, Node.class, List.of("id", "children"),
                        Filters.and(Filters.eq("children.other", 1), Filters.expr("children[0].id = '3' AND ARRAY_LENGTH(children) > 4")),
                        "SELECT VALUE { \"id\": c.id, \"children\": c.children } FROM node c WHERE (c.children.other = @p0)"
                                + " AND (c.children[0].id = '3' AND ARRAY_LENGTH(c.children) > 4)",
                        List.of(1)),
                () -> assertQuery(CAMEL, Node.class, null, Filters.eq("Parent.Id", "a"), "SELECT * FROM node c WHERE c.parent.id = @p0", List.of("a")),
                () -> assertQuery(CAMEL, Node.class, null,
                        Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.children WHERE t.children.id = ?", List.of("x"))),
                        "SELECT * FROM node c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.children WHERE t.children.id = @p0)", List.of("x")),
                () -> assertQuery(CAMEL, SelfArrayOnly.class, List.of("id"), Filters.eq("id", "1"),
                        "SELECT VALUE { \"id\": c.id } FROM selfArrayOnly c WHERE c.id = @p0", List.of("1")));
    }

    @Test
    void pathThroughArrayIsRejectedInAnySpelling() {
        for (final String path : List.of("children.Id", "CHILDREN.id", "Children.ID", "more.Id", "MORE.ID", "parent.Children.id", "children.zip_code",
                "children.ZIPCODE", "children.Children.Id")) {
            for (final NamingPolicy namingPolicy : POLICIES) {
                final String name = path + " under " + namingPolicy;
                assertTrue(rejection(namingPolicy, Node.class, Filters.eq(path, "x")).startsWith("Cannot use '" + path + "' in a condition: property '"), name);
                assertTrue(
                        rejection(namingPolicy, Node.class, Filters.expr("UPPER(" + path + ") = 'X'")).startsWith("Cannot use '" + path + "' in a condition"),
                        name);
            }
        }

        assertEquals(arrayMessage("CHILDREN.ZipCode", "CHILDREN", "Node", "c.children", "t.zip_code"),
                rejection(SNAKE, Node.class, Filters.eq("CHILDREN.ZipCode", 1)));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> camelExecutor.streamItems(List.of("children.Id"), null, Node.class)).getMessage()
                .startsWith("Cannot select 'children.Id'"));
    }

    @Test
    void pathThroughMutuallyRecursiveArraysIsRejected() {
        assertAll(() -> assertEquals(arrayMessage("bs.id", "bs", "MutualA", "c.bs", "t.id"), rejection(CAMEL, MutualA.class, Filters.eq("bs.id", "x"))),
                () -> assertEquals(arrayMessage("b.as.id", "b.as", "MutualA", "c.b[\\\"as\\\"]", "t.id"),
                        rejection(CAMEL, MutualA.class, Filters.eq("b.as.id", "x"))),
                () -> assertEquals(
                        subQueryMessage("bs.as.id", "bs", "MutualA",
                                "SELECT VALUE 1 FROM t IN c.bs WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t[\\\"as\\\"] WHERE t2.id = ?)"),
                        rejection(CAMEL, MutualA.class, Filters.eq("bs.as.id", "x"))),
                () -> assertEquals(
                        subQueryMessage("bs.a.bs.id", "bs", "MutualA",
                                "SELECT VALUE 1 FROM t IN c.bs WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.a.bs WHERE t2.id = ?)"),
                        rejection(CAMEL, MutualA.class, Filters.expr("bs.a.bs.id = 1"))),
                () -> assertEquals(arrayMessage("b.a.b.al.id", "b.a.b.al", "MutualA", "c.b.a.b.al", "t.id"),
                        rejection(CAMEL, MutualA.class, Filters.eq("b.a.b.al.id", "x"))),
                () -> assertQuery(CAMEL, MutualA.class, null, Filters.and(Filters.eq("b.id", "x"), Filters.eq("b.a.b.id", "y")),
                        "SELECT * FROM mutualA c WHERE (c.b.id = @p0) AND (c.b.a.b.id = @p1)", List.of("x", "y")));
    }

    @Test
    void mappingOfDenselyConnectedClassesStaysSmall() throws Exception {
        final Method mapping = method(cosmosSqlBuilder(), "mapping", Class.class, NamingPolicy.class);

        for (final NamingPolicy policy : POLICIES) {
            for (final Class<?> type : List.of(Dense1.class, Dense2.class, Dense3.class, Dense4.class, Node.class, MutualA.class, ArrayItem.class)) {
                final Object cached = mapping.invoke(null, type, policy);
                final Map<?, ?> cosmosMap = (Map<?, ?>) method(cached.getClass(), "map").invoke(cached);
                final int builderSize = QueryUtil.propToColumnInfoMap(type, policy).size();

                assertTrue(cosmosMap != null && cosmosMap.size() <= builderSize, () -> type.getSimpleName() + " " + policy + ": "
                        + (cosmosMap == null ? null : cosmosMap.size()) + " entries, the builder's " + builderSize);
                assertSame(cached, mapping.invoke(null, type, policy));
            }
        }

        assertAll(
                () -> assertEquals(subQueryMessage("d2s.d3.d4s.d1.d2List.id", "d2s", "Dense1",
                        "SELECT VALUE 1 FROM t IN c.d2s WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.d3.d4s WHERE EXISTS (SELECT VALUE 1 FROM t3 IN"
                                + " t2.d1.d2_list WHERE t3.id = ?))"),
                        rejection(SNAKE, Dense1.class, Filters.eq("d2s.d3.d4s.d1.d2List.id", "x"))),
                () -> assertQuery(CAMEL, Dense1.class, null, Filters.eq("d2.d3.d4.d1.id", "x"), "SELECT * FROM dense1 c WHERE c.d2.d3.d4.d1.id = @p0",
                        List.of("x")));
    }

    @Test
    @SuppressWarnings("unchecked")
    void pathLookupAndDiagnosticHelpers() throws Exception {
        final Class<?> builder = cosmosSqlBuilder();
        final Method mapping = method(builder, "mapping", Class.class, NamingPolicy.class);
        final Object metadata = mapping.invoke(null, Shipment.class, CAMEL);
        final Method arrayPathMap = method(metadata.getClass(), "arrayPathMap");
        final Map<String, ColumnInfo> paths = (Map<String, ColumnInfo>) arrayPathMap.invoke(metadata);
        final ColumnInfo fallback = new ColumnInfo("fallback", true);

        assertSame(fallback, paths.getOrDefault("unknown", fallback));
        assertSame(fallback, paths.getOrDefault("items..id", fallback));
        assertEquals("id", paths.getOrDefault("id", fallback).columnName());
        assertEquals("c.m.city", paths.getOrDefault("meta.city", fallback).columnName());
        assertTrue(assertThrows(IllegalArgumentException.class, () -> paths.getOrDefault("items.id", fallback)).getMessage().contains("items.id"));

        final Method nonPath = method(CosmosContainerExecutor.class, "nonPathCosmosColumnNames", Class.class, NamingPolicy.class);
        for (final Class<?> type : new Class<?>[] { Map.class, String.class }) {
            assertNull(nonPath.invoke(null, type, CAMEL));
        }
        for (final Class<?> type : new Class<?>[] { null, Map.class, String.class }) {
            assertNull(arrayPathMap.invoke(mapping.invoke(null, type, CAMEL)));
        }

        final Method reject = method(builder, "arrayPathRejection", Class.class, String.class, NamingPolicy.class, String.class);
        for (final String path : List.of("absent.id", "id.city")) {
            final IllegalArgumentException error = (IllegalArgumentException) reject.invoke(null, Shipment.class, path, CAMEL, null);
            assertEquals("Cannot use '" + path + "': a path through a collection or array of beans of Shipment has no value in Cosmos DB", error.getMessage());
        }

        final Method rest = method(builder, "renderedPathRest", String.class, String.class, int.class, NamingPolicy.class);
        assertEquals("home_city", rest.invoke(null, "geo.position.home_city", "meta.homeCity", 5, SNAKE));
        final Class<?> pathMap = Class.forName(builder.getName() + "$CosmosPathMap");
        final Method plain = method(pathMap, "isPlainSqlDottedName", String.class);
        assertEquals(false, plain.invoke(null, ""));
        assertEquals(true, plain.invoke(null, "meta.city"));
    }

    // ---- 5. Bounded generics, collection subclasses and enclosing-type bounds ----

    @Test
    void openOwnerArgumentsRetainDeclaredBoundsInConditionsAndProjections() {
        final String sql = where(SNAKE, BoundedOwner.class, Filters.eq("wild.value.street", "a"));
        assertTrue(sql.endsWith(" WHERE c.wild[\"value\"].streetName = @p0"), () -> sql);
        for (final String name : List.of("wild.value.more.street", "homes.street", "homes.location.lat")) {
            assertThrows(IllegalArgumentException.class, () -> snakeExecutor.streamItems(Filters.eq(name, "a"), BoundedOwner.class), name);
            assertThrows(IllegalArgumentException.class, () -> snakeExecutor.streamItems(List.of(name), null, BoundedOwner.class), name);
        }
    }

    @Test
    void iterableOfBeansNeedsArrayIteratorAndExactLeafName() {
        final CosmosContainer unused = mock(CosmosContainer.class);
        final CosmosContainerExecutor strict = new CosmosContainerExecutor(unused);
        final IllegalArgumentException filter = assertThrows(IllegalArgumentException.class,
                () -> strict.streamItems(Filters.eq("homes.lower", "a"), IterableAddresses.class));
        assertTrue(filter.getMessage().contains("FROM t IN c.homes WHERE t.upc = ?"), filter::getMessage);
        final IllegalArgumentException projection = assertThrows(IllegalArgumentException.class,
                () -> strict.streamItems(List.of("homes.lower"), null, IterableAddresses.class));
        assertTrue(projection.getMessage().contains("c[\"homes\"]"), projection::getMessage);
        verifyNoInteractions(unused);
    }

    @Test
    void arrayFilterExamplesUseExactColumnCaseEvenInsideGenericOwners() {
        final CosmosContainer unused = mock(CosmosContainer.class);
        final CosmosContainerExecutor strict = new CosmosContainerExecutor(unused);
        for (final String name : List.of("UPC", "upc")) {
            final IllegalArgumentException filter = assertThrows(IllegalArgumentException.class,
                    () -> strict.streamItems(Filters.eq("owner.entries." + name, "a"), Directory.class));
            assertTrue(filter.getMessage().contains("FROM t IN c.owner.entries WHERE t." + name + " = ?"), filter::getMessage);
        }
        verifyNoInteractions(unused);
    }

    @Test
    void entityWithOnlyOneCollectionAndCollectionSubclassCheckPaths() {
        final CosmosContainer unused = mock(CosmosContainer.class);
        final CosmosContainerExecutor strict = new CosmosContainerExecutor(unused);
        assertThrows(IllegalArgumentException.class, () -> strict.streamItems(Filters.eq("homes.street", "a"), OnlyAddresses.class));
        assertThrows(IllegalArgumentException.class, () -> strict.streamItems(List.of("homes.postalCode"), null, OnlyAddresses.class));

        final IllegalArgumentException filter = assertThrows(IllegalArgumentException.class,
                () -> strict.streamItems(Filters.eq("homes.street", "a"), Household.class));
        assertTrue(filter.getMessage().contains("SELECT VALUE 1 FROM t IN c.homes WHERE t.streetName = ?"), filter::getMessage);
        final IllegalArgumentException projection = assertThrows(IllegalArgumentException.class,
                () -> strict.streamItems(List.of("homes.street"), null, Household.class));
        assertTrue(projection.getMessage().contains("c[\"homes\"]"), projection::getMessage);
        verifyNoInteractions(unused);
    }

    @Test
    void unrelatedTypeArgumentRepeatedOwnersAndGenericBeanMembers() {
        final String taggedSql = where(SNAKE, Directory.class, Filters.eq("tagged.name", "a"));
        assertTrue(taggedSql.endsWith(" WHERE c.tagged.name = @p0"), () -> taggedSql);
        final String taggedProj = select(SNAKE, Directory.class, "tagged.name");
        assertTrue(taggedProj.contains("\"tagged.name\": c.tagged.name"), () -> taggedProj);

        final String folderSql = where(SNAKE, Folder.class, Filters.eq("next.next.owner.main.street", "a"));
        assertTrue(folderSql.endsWith(" WHERE c.next.next.owner.main.streetName = @p0"), () -> folderSql);
        final IllegalArgumentException folderErr = assertThrows(IllegalArgumentException.class,
                () -> snakeExecutor.streamItems(Filters.eq("next.next.owner.entries.street", "a"), Folder.class));
        assertTrue(folderErr.getMessage().contains("FROM t IN c.next.next.owner.entries WHERE t.streetName = ?"), folderErr::getMessage);

        final String genericBeanSql = where(SNAKE, Directory.class, Filters.eq("owner.main.street", "a"));
        assertTrue(genericBeanSql.endsWith(" WHERE c.owner.main.streetName = @p0"), () -> genericBeanSql);
        final String genericBeanExpr = where(SNAKE, Directory.class, Filters.expr("c.owner.main.street = 'a'"));
        assertTrue(genericBeanExpr.endsWith(" WHERE c.owner.main.streetName = 'a'"), () -> genericBeanExpr);

        for (final String path : List.of("direct.street", "ignored.street", "labels.street", "family.homes.other")) {
            final String sql = where(SNAKE, Directory.class, Filters.eq(path, "a"));
            assertTrue(sql.endsWith(" WHERE c." + path + " = @p0"), () -> sql);
        }
        final String indexed = where(SNAKE, Household.class, Filters.expr("homes[0].postalCode = 'a'"));
        assertTrue(indexed.endsWith(" WHERE c.homes[0].postal_code = 'a'"), () -> indexed);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = { "family.homes.street | c.family.homes", "bounded.street | c.bounded", "tagged.street | c.tagged",
            "owner.entries.street | c.owner.entries", "owner.units.street | c.owner.units", "residents.main.homes.street | c.residents.main.homes",
            "groups.main.street | c.groups", "teams.main.street | c.teams" })
    void memberChecksUseActualElementAndParentTypes(final String path, final String array) {
        final CosmosContainer unused = mock(CosmosContainer.class);
        final CosmosContainerExecutor strict = new CosmosContainerExecutor(unused);
        final IllegalArgumentException filter = assertThrows(IllegalArgumentException.class,
                () -> strict.streamItems(Filters.expr("c." + path + " = 'x'"), Directory.class));
        assertTrue(filter.getMessage().contains("FROM t IN " + array + " WHERE "), filter::getMessage);
        assertTrue(filter.getMessage().contains("streetName = ?"), filter::getMessage);
        final IllegalArgumentException selection = assertThrows(IllegalArgumentException.class,
                () -> strict.streamItems(List.of("id", path), null, Directory.class));
        assertTrue(selection.getMessage().startsWith("Cannot select '" + path + "'"), selection::getMessage);
        verifyNoInteractions(unused);
    }

    @Test
    void nestedArrayRemedyKeepsEachIteratorAndMappedLeaf() {
        final CosmosContainer unused = mock(CosmosContainer.class);
        final CosmosContainerExecutor strict = new CosmosContainerExecutor(unused);
        final IllegalArgumentException filter = assertThrows(IllegalArgumentException.class,
                () -> strict.streamItems(Filters.eq("groups.entries.street", "a"), Directory.class));
        assertTrue(filter.getMessage().contains("FROM t IN c.groups WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.entries WHERE t2.streetName = ?)"),
                filter::getMessage);
        verifyNoInteractions(unused);
    }

    @Test
    void rawBoundedSuperclassResolvesColumnPathsAndRejectsArrayPaths() {
        assertAll(() -> assertEquals("SELECT * FROM rawBox c WHERE c.item.streetName = @p0", where(CAMEL, RawBox.class, Filters.eq("item.street", "Main"))),
                () -> assertThrows(IllegalArgumentException.class, () -> select(CAMEL, RawBox.class, "item.street")),
                () -> assertEquals("SELECT VALUE { \"mappedItem.street\": c.mappedItem.streetName } FROM rawBox c",
                        select(CAMEL, RawBox.class, "mappedItem.street")),
                () -> {
                    final String message = assertThrows(IllegalArgumentException.class,
                            () -> camelExecutor.streamItems(Filters.eq("items.street", "Main"), RawBox.class)).getMessage();
                    assertTrue(message.contains("SELECT VALUE 1 FROM t IN c.items WHERE t.streetName = ?"), () -> message);
                }, () -> {
                    final String message = assertThrows(IllegalArgumentException.class,
                            () -> camelExecutor.streamItems(List.of("items.street"), null, RawBox.class)).getMessage();
                    assertTrue(message.contains("c[\"items\"]"), () -> message);
                }, () -> {
                    final String message = assertThrows(IllegalArgumentException.class,
                            () -> camelExecutor.streamItems(Filters.eq("item.more.street", "Main"), SingleRawBox.class)).getMessage();
                    assertTrue(message.contains("SELECT VALUE 1 FROM t IN c.item.more WHERE t.streetName = ?"), () -> message);
                }, () -> {
                    final String message = assertThrows(IllegalArgumentException.class,
                            () -> camelExecutor.streamItems(List.of("item.more.street"), null, SingleRawBox.class)).getMessage();
                    assertTrue(message.contains("c[\"item\"][\"more\"]"), () -> message);
                });
    }

    @Test
    void innerBeanBoundByEnclosingTypeUsesColumnName() {
        assertEquals("SELECT * FROM root c WHERE c.inner.child.zipCodeSaved = @p0", where(CAMEL, Root.class, Filters.eq("inner.child.zip", "02134")));
        assertEquals("SELECT VALUE { \"inner.child.zip\": c.inner.child.zipCodeSaved } FROM root c", select(CAMEL, Root.class, "inner.child.zip"));
    }

    // ---- 6. Metadata caching and concurrent publication ----

    @Test
    @SuppressWarnings("unchecked")
    void columnNamesOfColumnNamePassAreCachedPerClassAndNamingPolicy() throws Exception {
        final Method columnNames = method(cosmosSqlBuilder(), "columnNames", Class.class, NamingPolicy.class);

        for (final NamingPolicy policy : POLICIES) {
            final Object cached = columnNames.invoke(null, DashCacheItem.class, policy);

            assertSame(cached, columnNames.invoke(null, DashCacheItem.class, policy), policy.name());
            assertEquals(List.of("first-name x", "first-name", "o'clock"), component(cached, "names"), policy.name());
            assertThrows(UnsupportedOperationException.class, () -> ((List<String>) component(cached, "names")).add("x"));
            assertEquals(" FROM o'neil c", component(cached, "fromClause"));
            assertEquals(Boolean.TRUE, component(cached, "dropFromSource"));

            final Object plain = columnNames.invoke(null, PlainCacheItem.class, policy);
            assertSame(plain, columnNames.invoke(null, PlainCacheItem.class, policy));
            assertNull(component(plain, "names"));
            assertNull(component(plain, "fromClause"));
            assertEquals(Boolean.FALSE, component(plain, "dropFromSource"));
        }

        assertSame(columnNames.invoke(null, Map.class, CAMEL), columnNames.invoke(null, String.class, SNAKE));

        for (int i = 0; i < 2; i++) {
            assertEquals(
                    "SELECT VALUE { \"fn\": c[\"first-name\"], \"fnx\": c[\"first-name x\"] } FROM c WHERE (c[\"o'clock\"] = @p0) AND (c[\"first-name\"] = 'x')",
                    queryText(CAMEL, DashCacheItem.class, List.of("fn", "fnx"), Filters.and(Filters.eq("oclock", 1), Filters.expr("first-name = 'x'"))));
            assertEquals("SELECT * FROM c WHERE c[\"first-name x\"] = @p0", where(SCREAMING, DashCacheItem.class, Filters.eq("fnx", 1)));
        }
    }

    @Test
    void concurrentFirstLookupsPublishOneColumnDescriptionPerNamingPolicy() throws Exception {
        final Method lookup = method(cosmosSqlBuilder(), "columnNames", Class.class, NamingPolicy.class);
        final int workers = 8;
        final CyclicBarrier start = new CyclicBarrier(workers);
        final List<Future<Object>> lookups = new ArrayList<>();
        try (var pool = Executors.newFixedThreadPool(workers)) {
            for (int i = 0; i < workers; i++) {
                lookups.add(pool.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    return lookup.invoke(null, Depot.class, CAMEL);
                }));
            }
            final Object metadata = lookups.getFirst().get();
            assertEquals(List.of("service area"), method(metadata.getClass(), "names").invoke(metadata));
            for (final Future<Object> lookupResult : lookups) {
                assertSame(metadata, lookupResult.get());
            }
        }
    }

    @Test
    void concurrentCachePublicationReturnsIdenticalInstances() throws Exception {
        final Method mapping = method(cosmosSqlBuilder(), "mapping", Class.class, NamingPolicy.class);
        final Method columnNames = method(cosmosSqlBuilder(), "columnNames", Class.class, NamingPolicy.class);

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

    @Test
    void subEntityChecksColumnRewriteAndCosmosSqlBuilderCoverEdgeBranches() throws Exception {
        // checkNoSubEntitySelection & checkNoSubEntityCondition for empty/null, Map, non-bean, Cell with SubQuery, empty propName
        final Class<?> mappingType = Class.forName(CosmosContainerExecutor.class.getName() + "$CosmosSqlBuilder$Mapping");
        final var mappingCtor = mappingType.getDeclaredConstructor(ImmutableMap.class,
                Class.forName(CosmosContainerExecutor.class.getName() + "$CosmosSqlBuilder$CosmosPathMap"));
        mappingCtor.setAccessible(true);
        final Object nullMapMapping = mappingCtor.newInstance(null, null);

        final Method checkSel = method(CosmosContainerExecutor.class, "checkNoSubEntitySelection", Class.class, Collection.class, NamingPolicy.class,
                mappingType);
        checkSel.invoke(null, SubEntityHomeItem.class, List.of(), CAMEL, nullMapMapping);
        checkSel.invoke(null, Map.class, List.of("id"), CAMEL, nullMapMapping);
        checkSel.invoke(null, String.class, List.of("id"), CAMEL, nullMapMapping);

        final Method checkCond = method(CosmosContainerExecutor.class, "checkNoSubEntityCondition", Class.class, Condition.class, NamingPolicy.class);
        checkCond.invoke(null, SubEntityHomeItem.class, new Cell(Operator.EXISTS, Filters.subQuery("SELECT 1")) {
        }, CAMEL);
        assertThrows(InvocationTargetException.class, () -> checkCond.invoke(null, SubEntityHomeItem.class, new Where(Filters.eq("home", "x")), CAMEL));
        checkCond.invoke(null, SubEntityHomeItem.class, null, CAMEL);
        checkCond.invoke(null, Map.class, Filters.eq("home", "x"), CAMEL);
        checkCond.invoke(null, String.class, Filters.eq("home", "x"), CAMEL);

        final Method checkCondProp = method(CosmosContainerExecutor.class, "checkNoSubEntityConditionProperty", Class.class, BeanInfo.class, String.class,
                NamingPolicy.class);
        checkCondProp.invoke(null, SubEntityHomeItem.class, ParserUtil.getBeanInfo(SubEntityHomeItem.class), "", CAMEL);
        checkCondProp.invoke(null, SubEntityHomeItem.class, ParserUtil.getBeanInfo(SubEntityHomeItem.class), null, CAMEL);

        // cosmosSubEntityRemedy with null propInfo, @NonColumn, regular
        final Method remedy = method(CosmosContainerExecutor.class, "cosmosSubEntityRemedy", PropInfo.class, String.class, String.class, String.class);
        assertTrue(((String) remedy.invoke(null, null, "home", "select", "c[\"home\"]")).contains("Annotate 'home'"));

        // findSubEntityPathRoot with null mapping.map() and non-null mapping.map()
        assertEquals(false, method(mappingType, "isArrayPath", String.class).invoke(nullMapMapping, "homes.city"));
        final Method findRoot = method(CosmosContainerExecutor.class, "findSubEntityPathRoot", String.class, Map.class, mappingType);
        assertEquals("home", findRoot.invoke(null, "home.city", Map.of("home.city", "address.city"), nullMapMapping));
        assertNull(findRoot.invoke(null, "home.city", Map.of("home.city", "address.city"), mappingCtor.newInstance(ImmutableMap.empty(), null)));

        // findMappedPath: escaped quotes, trailing backslash, doubled quotes, double quotes, trailing dot, dot+digit, '.', '@', name part, '('
        final Method findMapped = method(CosmosContainerExecutor.class, "findMappedPath", String.class, Predicate.class);
        final Predicate<String> alwaysTrue = p -> true;
        assertAll(() -> assertNull(findMapped.invoke(null, "'a\\'b' 'a''b' \"a.b\" home. home.1 .home.city @home.city 1home.city home.city()", alwaysTrue)),
                () -> assertNull(findMapped.invoke(null, "home.", alwaysTrue)), () -> assertNull(findMapped.invoke(null, "'unterminated\\", alwaysTrue)),
                () -> assertEquals("home.city", findMapped.invoke(null, "c.home.city", alwaysTrue)));

        // nonPathCosmosColumnNames: duplicate @Column, @NonColumn with @Column, literal column, path column
        final Method nonPathCols = method(CosmosContainerExecutor.class, "nonPathCosmosColumnNames", Class.class, NamingPolicy.class);
        assertEquals(List.of("dup-col"), nonPathCols.invoke(null, DuplicateAndNonColumnItem.class, CAMEL));

        // rewriteCosmosColumnNames: fromClause at end, followed by non-space, column at index 0 / after . / @ / name, comments (--, /*, -, /, trailing -), unmatched closers
        final Method rewriteCols = method(CosmosContainerExecutor.class, "rewriteCosmosColumnNames", String.class, List.class, String.class, boolean.class,
                boolean.class);
        assertAll(() -> assertEquals("SELECT * FROM c", rewriteCols.invoke(null, "SELECT * FROM bad c", null, " FROM bad c", true, false)),
                () -> assertEquals("SELECT * FROM bad c2", rewriteCols.invoke(null, "SELECT * FROM bad c2", null, " FROM bad c", true, false)),
                () -> assertEquals("c[\"a-b\"] + .a-b + @a-b + xa-b + a-b.z + a-bx + c[\"a-b\"]",
                        rewriteCols.invoke(null, "a-b + .a-b + @a-b + xa-b + a-b.z + a-bx + a-b", List.of("a-b"), null, false, false)),
                () -> assertEquals("1 - 2 / 3  \n +   )]} -", rewriteCols.invoke(null, "1 - 2 / 3 -- c\n + /* d */ )]} -", null, null, false, true)));

        // isCosmosPathExpression: empty and non-name-start
        final Method isPathExpr = method(CosmosContainerExecutor.class, "isCosmosPathExpression", String.class);
        assertAll(() -> assertEquals(false, isPathExpr.invoke(null, "")), () -> assertEquals(false, isPathExpr.invoke(null, "1abc")));

        // CosmosPathMap & isPlainSqlDottedName edge cases
        final Class<?> pathMapType = Class.forName(CosmosContainerExecutor.class.getName() + "$CosmosSqlBuilder$CosmosPathMap");
        final var pathMapCtor = pathMapType.getDeclaredConstructor(Map.class, Class.class, NamingPolicy.class, boolean.class, boolean.class);
        pathMapCtor.setAccessible(true);
        final Map<?, ?> pathMapNoResolve = (Map<?, ?>) pathMapCtor.newInstance(Map.of(), PlainCacheItem.class, CAMEL, false, false);
        assertAll(() -> assertNull(pathMapNoResolve.get(123)), () -> assertNull(pathMapNoResolve.get("id")), () -> assertNull(pathMapNoResolve.get(".id")),
                () -> assertNull(pathMapNoResolve.get("a.b")));

        final Method isPlainDotted = method(pathMapType, "isPlainSqlDottedName", String.class);
        assertAll(() -> assertEquals(false, isPlainDotted.invoke(null, "")), () -> assertEquals(false, isPlainDotted.invoke(null, "abc")),
                () -> assertEquals(false, isPlainDotted.invoke(null, ".abc")), () -> assertEquals(false, isPlainDotted.invoke(null, "!a.b")),
                () -> assertEquals(false, isPlainDotted.invoke(null, "1a.b")), () -> assertEquals(false, isPlainDotted.invoke(null, "${a}.b")),
                () -> assertEquals(true, isPlainDotted.invoke(null, "$a.b")), () -> assertEquals(false, isPlainDotted.invoke(null, "a.")),
                () -> assertEquals(false, isPlainDotted.invoke(null, "c.a")), () -> assertEquals(false, isPlainDotted.invoke(null, "a..b")),
                () -> assertEquals(false, isPlainDotted.invoke(null, "a b.c")), () -> assertEquals(false, isPlainDotted.invoke(null, "a.${b}")),
                () -> assertEquals(true, isPlainDotted.invoke(null, "a.b$")), () -> assertEquals(true, isPlainDotted.invoke(null, "a.$x")));

        // CosmosSqlBuilder.columnNames with null and unclosed-quote @Table subquery
        final Method colNamesMethod = method(cosmosSqlBuilder(), "columnNames", Class.class, NamingPolicy.class);
        assertSame(colNamesMethod.invoke(null, Map.class, CAMEL), colNamesMethod.invoke(null, null, CAMEL));
        assertEquals(Boolean.TRUE, component(colNamesMethod.invoke(null, UnclosedQuoteSubqueryTableItem.class, CAMEL), "dropFromSource"));

        // CosmosSqlBuilder.cosmosPropColumnInfoMap: null, Map, String, preMapped-only (@NonColumn @Column("1.5")), raw bounded @Column/@NonColumn, same-name @Column, nested @NonColumn
        final Method propColMapMethod = method(cosmosSqlBuilder(), "cosmosPropColumnInfoMap", Class.class, NamingPolicy.class);
        assertSame(propColMapMethod.invoke(null, Map.class, CAMEL), propColMapMethod.invoke(null, null, CAMEL));
        assertSame(propColMapMethod.invoke(null, Map.class, CAMEL), propColMapMethod.invoke(null, String.class, CAMEL));
        assertNotNull(component(propColMapMethod.invoke(null, PreMappedOnlyNonColumnItem.class, CAMEL), "map"));
        assertNotNull(component(propColMapMethod.invoke(null, RawErasedMarkedColumnLeaf.class, CAMEL), "map"));
        // abacus-common can resolve the bounded type of ignored, but @Table excludes it from the mapped paths.
        assertEquals(Map.of("id", new ColumnInfo("id", true)), QueryUtil.propToColumnInfoMap(RawErasedNonColumnLeaf.class, CAMEL));
        assertNull(component(propColMapMethod.invoke(null, RawErasedNonColumnLeaf.class, CAMEL), "map"));
        assertNull(component(propColMapMethod.invoke(null, SameNameColumnItem.class, CAMEL), "map"));
        assertEquals("SELECT * FROM nestedNonColOwner c WHERE c.child.secret = @p0", where(CAMEL, NestedNonColOwner.class, Filters.eq("child.secret", "x")));
        final Method colPath = method(cosmosSqlBuilder(), "columnPath", Class.class, String.class, NamingPolicy.class);
        assertNull(colPath.invoke(null, NestedNonColOwner.class, "id.x", CAMEL));
        assertNull(colPath.invoke(null, NestedNonColOwner.class, "child.secret", CAMEL));

        // isPreMappedBracketColumn & isLiteralColumnName: backtick, dollar, empty, double quote
        final Method isPreMapped = method(cosmosSqlBuilder(), "isPreMappedBracketColumn", String.class);
        assertAll(() -> assertEquals(true, isPreMapped.invoke(null, "a`b")), () -> assertEquals(true, isPreMapped.invoke(null, "a$b-c")),
                () -> assertEquals(false, isPreMapped.invoke(null, "a$b")), () -> assertEquals(true, isPreMapped.invoke(null, "\"id\"")));
        final Method isLitCol = method(cosmosSqlBuilder(), "isLiteralColumnName", String.class);
        assertAll(() -> assertEquals(false, isLitCol.invoke(null, "")), () -> assertEquals(true, isLitCol.invoke(null, "\"id\"")),
                () -> assertEquals(true, isLitCol.invoke(null, "'id'")));

        // appendCosmosMemberName: bracketAccessors=true with path @Column vs plain @Column, @Column("c"), @Column("cat.x"), @Column("c.x"), @Column("c[\"x\"]")
        final Method appendMember = method(cosmosSqlBuilder(), "appendCosmosMemberName", StringBuilder.class, PropInfo.class, NamingPolicy.class,
                boolean.class);
        final BeanInfo memberBean = ParserUtil.getBeanInfo(MemberNameVariants.class);
        assertAll(() -> {
            final StringBuilder sb = new StringBuilder("c");
            appendMember.invoke(null, sb, memberBean.getPropInfo("pathCol"), CAMEL, true);
            assertEquals("c.a.b", sb.toString());
        }, () -> {
            final StringBuilder sb = new StringBuilder("c");
            appendMember.invoke(null, sb, memberBean.getPropInfo("plainCol"), CAMEL, true);
            assertEquals("c[\"plain\"]", sb.toString());
        }, () -> {
            final StringBuilder sb = new StringBuilder("c");
            appendMember.invoke(null, sb, memberBean.getPropInfo("singleC"), CAMEL, true);
            assertEquals("c[\"c\"]", sb.toString());
        }, () -> {
            final StringBuilder sb = new StringBuilder("c");
            appendMember.invoke(null, sb, memberBean.getPropInfo("catDot"), CAMEL, false);
            assertEquals("c.cat.x", sb.toString());
        }, () -> {
            final StringBuilder sb = new StringBuilder("c");
            appendMember.invoke(null, sb, memberBean.getPropInfo("cDot"), CAMEL, false);
            assertEquals("c.x", sb.toString());
        }, () -> {
            final StringBuilder sb = new StringBuilder("c");
            appendMember.invoke(null, sb, memberBean.getPropInfo("cBracket"), CAMEL, false);
            assertEquals("c[\"x\"]", sb.toString());
        }, () -> {
            final StringBuilder sb = new StringBuilder("c");
            appendMember.invoke(null, sb, memberBean.getPropInfo("singleDollar"), CAMEL, false);
            assertEquals("c.$", sb.toString());
        });

        // arrayPathRejection with an unresolved rest member falls back to iterator + "." + rest
        final Method arrayRej = method(cosmosSqlBuilder(), "arrayPathRejection", Class.class, String.class, NamingPolicy.class, String.class);
        final IllegalArgumentException rej = (IllegalArgumentException) arrayRej.invoke(null, ArrayFallbackOwner.class, "homes.unknownProp", CAMEL, null);
        assertTrue(rej.getMessage().contains("t.unknownProp = ?"), rej::getMessage);

        // CosmosSqlBuilder: appendStringExpr error paths, isPlainRenderedName, restoreMappedNames, setEntityClass / addPropColumnMapForAlias with other classes
        final Method builderSelect = method(cosmosSqlBuilder(), "select", Dsl.class, Collection.class, Class.class, ImmutableMap.class);
        final ImmutableMap<String, ColumnInfo> colMap = QueryUtil.propToColumnInfoMap(ColumnItem.class, CAMEL);
        final SqlBuilder sb1 = (SqlBuilder) builderSelect.invoke(null, Dsl.PSB, List.of("*"), ColumnItem.class, colMap);
        sb1.from("t c");
        final Method setEntity = method(cosmosSqlBuilder(), "setEntityClass", Class.class);
        final Method addAliasMap = method(cosmosSqlBuilder(), "addPropColumnMapForAlias", Class.class, String.class);
        setEntity.invoke(sb1, PlainCacheItem.class);
        setEntity.invoke(sb1, Map.class);
        addAliasMap.invoke(sb1, PlainCacheItem.class, "p");
        final Method appendExpr = method(cosmosSqlBuilder(), "appendStringExpr", String.class, boolean.class);
        assertThrows(InvocationTargetException.class, () -> appendExpr.invoke(sb1, "'unterminated", true));
        assertThrows(InvocationTargetException.class, () -> appendExpr.invoke(sb1, "", false));
        assertThrows(InvocationTargetException.class, () -> appendExpr.invoke(sb1, "a = 'unterminated", false));
        sb1.build();
        // setEntityClass with mappedClass == Map.class so mappedClass.equals(entityClass) is true while _propColumnNameMap == null
        final SqlBuilder sbMap = (SqlBuilder) builderSelect.invoke(null, Dsl.PSB, List.of("*"), Map.class, colMap);
        setEntity.invoke(sbMap, Map.class);
        sbMap.from("t c").build();

        final Method isPlainRendered = method(cosmosSqlBuilder(), "isPlainRenderedName", String.class);
        assertAll(() -> assertEquals(true, isPlainRendered.invoke(null, "A_z09$.x")), () -> assertEquals(false, isPlainRendered.invoke(null, "a!b")),
                () -> assertEquals(false, isPlainRendered.invoke(null, "a@b")), () -> assertEquals(false, isPlainRendered.invoke(null, "a[b")),
                () -> assertEquals(false, isPlainRendered.invoke(null, "a`b")), () -> assertEquals(false, isPlainRendered.invoke(null, "a{b")),
                () -> assertEquals(false, isPlainRendered.invoke(null, "a-b")));

        final SqlBuilder sb2 = (SqlBuilder) builderSelect.invoke(null, Dsl.PSB, List.of("*"), ColumnItem.class, colMap);
        final String prefix = "__cosmos_mapped_name_";
        sb2.from("t c").where(Filters.expr(prefix + "__ = " + prefix + "0 AND " + prefix + "0__"));
        method(cosmosSqlBuilder(), "restoreMappedNames", int.class, String.class, Map.class).invoke(sb2, "SELECT * FROM t c WHERE ".length(), prefix,
                Map.of(prefix + "0__", "c[\"x\"]"));
        assertEquals("SELECT * FROM t c WHERE " + prefix + "__ = " + prefix + "0 AND c[\"x\"]", sb2.build().query());
        final SqlBuilder sb3 = (SqlBuilder) builderSelect.invoke(null, Dsl.PSB, List.of("*"), ColumnItem.class, colMap);
        sb3.from("t c").where(Filters.expr(prefix + "0"));
        method(cosmosSqlBuilder(), "restoreMappedNames", int.class, String.class, Map.class).invoke(sb3, "SELECT * FROM t c WHERE ".length(), prefix,
                Map.of(prefix + "0__", "c[\"x\"]"));
        assertEquals("SELECT * FROM t c WHERE " + prefix + "0", sb3.build().query());
    }

    // ---- Helpers and fixtures ----

    private static Class<?> cosmosSqlBuilder() throws ClassNotFoundException {
        return Class.forName(CosmosContainerExecutor.class.getName() + "$CosmosSqlBuilder");
    }

    private static Method method(final Class<?> type, final String name, final Class<?>... signature) throws ReflectiveOperationException {
        final Method result = type.getDeclaredMethod(name, signature);
        result.setAccessible(true);
        return result;
    }

    @SuppressWarnings("unchecked")
    private static <T> T component(final Object record, final String name) throws Exception {
        return (T) method(record.getClass(), name).invoke(record);
    }

    private static String arrayMessage(final String path, final String arrayProp, final String className, final String arrayPath, final String member) {
        return subQueryMessage(path, arrayProp, className, "SELECT VALUE 1 FROM t IN " + arrayPath + " WHERE " + member + " = ?");
    }

    private static String subQueryMessage(final String path, final String arrayProp, final String className, final String subQuery) {
        return "Cannot use '" + path + "' in a condition: property '" + arrayProp + "' of " + className
                + " is a collection or array of beans, and a path through an array has no value in Cosmos DB, so the condition would silently match"
                + " nothing. Test its elements with a subquery, for example Filters.exists(Filters.subQuery(\"" + subQuery + "\", List.of(value)))";
    }

    private static String personArraySelectionMessage(final String selection, final String arrayProp, final String arrayAccessor) {
        return "Cannot select '" + selection + "': property '" + arrayProp + "' of Person is a collection or array of beans, and a path through an array"
                + " has no value in Cosmos DB, so the projection would silently yield no value. Select the array itself with the bracket accessor, "
                + arrayAccessor + ", and read the members from its elements";
    }

    private void assertWholeSubEntityRejected(final NamingPolicy namingPolicy, final Condition condition, final String propName, final String root) {
        assertWholeSubEntityRejected(namingPolicy, condition, propName, root, root);
    }

    private void assertWholeSubEntityRejected(final NamingPolicy namingPolicy, final Condition condition, final String propName, final String root,
            final String storedName) {
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, namingPolicy);
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> executor.streamItems(condition, WholeSubEntityItem.class));

        assertEquals("Cannot use '" + propName + "' in a condition: property '" + root + "' of WholeSubEntityItem is a bean-typed (sub-entity) property,"
                + " which the SQL builder expands into the sub-entity class's column list, a condition Cosmos DB rejects. Annotate '" + root
                + "' with @Column (without a name) to map it as an ordinary property, or write the condition with the bracket accessor, for example"
                + " Filters.expr(\"IS_NULL(c[\\\"" + storedName + "\\\"])\")", e.getMessage());
    }

    private void assertSubEntityHomeRejected(final String selected, final String... selectPropNames) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> camelExecutor.streamItems(Arrays.asList(selectPropNames), null, SubEntityHomeItem.class));

        assertEquals(
                "Cannot select '" + selected + "': property 'home' of SubEntityHomeItem is a bean-typed (sub-entity) property, which the SQL builder"
                        + " renders through the sub-entity class's table name, so the projection would silently yield no value. Annotate 'home' with @Column"
                        + " (without a name) to map it as an ordinary property, or select the path with the bracket accessor, for example c[\"home\"]",
                e.getMessage());
    }

    private void assertSubEntityItemRejected(final NamingPolicy namingPolicy, final String selected, final String root) {
        assertSubEntityItemRejected(namingPolicy, selected, root, root);
    }

    private void assertSubEntityItemRejected(final NamingPolicy namingPolicy, final String selected, final String root, final String storedName) {
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, namingPolicy);
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> executor.streamItems(Arrays.asList("id", selected), null, SubEntityItem.class));

        assertEquals("Cannot select '" + selected + "': property '" + root + "' of SubEntityItem is a bean-typed (sub-entity) property, which the SQL"
                + " builder renders through the sub-entity class's table name, so the projection would silently yield no value. Annotate '" + root
                + "' with @Column (without a name) to map it as an ordinary property, or select the path with the bracket accessor, for example c[\""
                + storedName + "\"]", e.getMessage());
    }

    private String selectionRejection(final NamingPolicy namingPolicy, final Class<?> type, final String selection) {
        return assertThrows(IllegalArgumentException.class,
                () -> new CosmosContainerExecutor(container, namingPolicy).streamItems(List.of("id", selection), null, type)).getMessage();
    }

    private String rejection(final NamingPolicy namingPolicy, final Class<?> type, final Condition condition) {
        return QueryBuilderLeakAssertions.assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                () -> new CosmosContainerExecutor(container, namingPolicy).streamItems(condition, type), "a rejected condition must release its SQL builders")
                .getMessage();
    }

    private String where(final NamingPolicy policy, final Class<?> type, final Condition condition) {
        return queryText(policy, type, null, condition);
    }

    private String select(final NamingPolicy policy, final Class<?> type, final String... selectPropNames) {
        return queryText(policy, type, List.of(selectPropNames), null);
    }

    private String queryText(final NamingPolicy policy, final Class<?> type, final List<String> selectPropNames, final Condition condition) {
        new CosmosContainerExecutor(container, policy).streamItems(selectPropNames, condition, type).toList();
        return query.getValue().getQueryText();
    }

    private void assertQuery(final NamingPolicy policy, final Class<?> type, final List<String> selectPropNames, final Condition condition,
            final String expectedQuery, final List<?> expectedParameters) {
        new CosmosContainerExecutor(container, policy).streamItems(selectPropNames, condition, type).toList();
        final SqlQuerySpec spec = query.getValue();
        assertEquals(expectedQuery, spec.getQueryText());
        assertEquals(expectedParameters, spec.getParameters().stream().map(p -> p.getValue(Object.class)).toList());
    }

    // ---- Fixture classes ----

    public static class ColumnItem {
        public String id;
        @Column("x.y")
        public String xy;
        @Column("first-name")
        public String dash;
        @Column("o'clock")
        public String oClock;
        @Column("a b")
        public String ab;
        @Column("q\"d")
        public String quote;
        @Column("c[\"a, b\"]")
        public String accessor;
        public Map<String, Object> meta;
    }

    @Table("o'neil")
    public static class QuotedTableItem {
        public String id;
        @Column("a b")
        public String ab;
    }

    public static class PrefixColumnItem {
        public String id;
        public String x;
        @Column("x-1")
        public String y;
        @Column("first-name")
        public String dash;
        public Map<String, Object> meta;
    }

    public static class EmailItem {
        public String id;
        public String e;
        @Column("e-mail")
        public String em;
    }

    public static class MailItem {
        public String id;
        public String mail;
        @Column("e-mail")
        public String em;
    }

    public static class EmailMailItem {
        public String id;
        public String e;
        public String mail;
        @Column("e-mail")
        public String em;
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

    public static class MixedCaseReservedItem {
        public String id;
        @Column("Value")
        public int amount;
        @Column("oRdEr")
        public int rank;
    }

    public static class YearlyItem {
        public String id;
        public int year;
        public List<String> tags;
        @Column("2023")
        public int y2023;
        @Column("-1")
        public int minusOne;
        @Column("2023 sum")
        public int total;
    }

    public static class DecimalItem {
        public String id;
        public int x;
        public List<String> tags;
        @Column("1.5")
        public int rate;
        @Column(".5")
        public int half;
        @Column("1.")
        public int one;
        @Column("+7")
        public int plus7;
        @Column("1e+5")
        public int exp;
        @Column("1e5")
        public int big;
        @Column("2023")
        public int year;
        @Column("2023 sum")
        public int total;
    }

    public static class QuotedPathItem {
        public String id;
        @Column("c[\"a\\\"b]c\"]")
        public String city;
    }

    public static class QuoteRetryItem {
        public String id;
        @Column("o'clock")
        public String oclock;
    }

    public static class NAddress {
        public String city;
        @Column("zc")
        public String zipCode;
    }

    public static class MetaCol {
        public String id;
        @Column("m")
        public Map<String, Object> meta;
        @Column("addr")
        public NAddress named;
        @Column
        public NAddress plain;
        @Column("first-name")
        public Map<String, Object> dash;
        public Map<String, Object> other;
        public List<String> tags;
    }

    public static class CItem {
        public String id;
        @Column("cc")
        public Map<String, Object> c;
        public String firstName;
        public List<String> tags;
    }

    public static class DollarItem {
        public String id;
        @Column("dd")
        public Map<String, Object> $d;
        @Column("ee")
        public Map<String, Object> ñm;
    }

    public static class DollarNameItem {
        public String id;
        public String $refId;
        @Column("dd")
        public Map<String, Object> $d;
        public List<HomeAddress> $homes;
        public List<String> tags;
    }

    public static class UnreadableTailItem {
        public String id;
        @Column("o'clock")
        public String clock;
        public String $refId;
        @Column("arr")
        public List<String> array;
        public List<String> tags;
    }

    @Test
    void namesThatCannotBeMappedAfterAnUnreadableColumnNameAreRejected() {
        final String dollar = rejection(SNAKE, UnreadableTailItem.class, Filters.expr("[o'clock] = tags AND $refId = 1"));
        final String array = rejection(SNAKE, UnreadableTailItem.class, Filters.expr("[o'clock] = tags AND array[0] = 1"));
        assertAll(() -> assertTrue(dollar.startsWith("Cannot map '$refId' in '$refId': the SQL builder copies this name as written"), dollar),
                () -> assertTrue(array.startsWith("Cannot map 'array' in"), array));
    }

    @Test
    void aSubscriptedDollarNameIsMappedWithItsMembers() {
        assertEquals("SELECT * FROM DOLLAR_NAME_ITEM c WHERE c.dd[0].FOO_BAR = 1", where(SCREAMING, DollarNameItem.class, Filters.expr("$d[0].fooBar = 1")));
    }

    public static class ArrayNameItem {
        public String id;
        public String firstName;
        @Column("arr")
        public List<String> array;
        public List<String> tags;
    }

    public static class SpacedItem {
        public String id;
        public String firstName;
        public int value;
        public double score;
        public boolean flag;
        public Map<String, Object> meta;
        public List<Map<String, Object>> tags;
    }

    public static class SpacedDot {
        public String id;
        public String firstName;
        public Map<String, Object> meta;
    }

    public static class MetaItem {
        public String id;
        @Column("m")
        public Map<String, Object> meta;
    }

    public static class Q {
        public String id;
        public Integer fooBar;
        public List<String> tags;
        public Map<String, Object> meta;
    }

    public static class Country {
        public String isoCode;
    }

    public static class Phone {
        public String number;
        public int areaCode;
        @Column("no")
        public int ext;
    }

    public static class RichAddress {
        public String city;
        public int zipCode;
        @Column("streetName")
        public String street;
        @Column("house-no")
        public int houseNo;
        public int value;
        @Column("1.5")
        public int rate;
        @Column("geo.lat")
        public int lat;
        public Country country;
        public List<Phone> phones;
    }

    public static class PersonItem {
        public String id;
        public boolean flag;
        public RichAddress homeAddress;
        public RichAddress workAddress;
        public List<RichAddress> homes;
        @Column
        public RichAddress billingInfo;
        @JsonXmlField(aliases = { "hq" })
        public RichAddress office;
        @NonColumn
        public RichAddress hidden;
        public List<String> tags;
    }

    public static class ReservedPathItem {
        public String id;
        public RichAddress order;
    }

    public static class SubEntityAddress {
        public String city;
    }

    public static class SubEntityOwner {
        public String id;
        public SubEntityAddress homeAddress;
    }

    public static class ColumnAddressOwner {
        public String id;
        @Column
        public SubEntityAddress homeAddress;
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

    public static class SubEntityItem {
        public String id;
        public boolean flag;
        public Map<String, Object> meta;
        public HomeAddress home;
        public List<HomeAddress> homes;
        @JsonXmlField(aliases = { "h2" })
        public HomeAddress other;
    }

    public static class WholeSubEntityItem {
        public String id;
        public HomeAddress homeAddress;
        public List<HomeAddress> homes;
        @Column
        public HomeAddress work;
        @JsonXmlField(aliases = { "hq" })
        public HomeAddress office;
        public List<String> tags;
    }

    public static class NonColumnItem {
        public String id;
        @NonColumn
        public HomeAddress hidden;
    }

    public static class SimpleAddr {
        public String city;
        public String zipCode;
        public Country country;
        public List<Phone> phones;
    }

    public static class Person {
        public String id;
        public boolean flag;
        public SimpleAddr homeAddress;
        public List<SimpleAddr> homes;
        public SimpleAddr[] homeArr;
        public List<String> tags;
    }

    public static class SS {
        public String id;
        public SimpleAddr homeAddress;
        public List<SimpleAddr> homes;
        public SimpleAddr[] arr;
    }

    public static class AliasHome {
        @Column("c[\"first.name\"]")
        public String first;
        @Column("c.geo.city")
        public String geoCity;
        @Column("geo.lat")
        public int lat;
        @Column("c")
        public int cee;
        @Column("c['second name']")
        public int second;
        @Column("c.a[\"b.c\"].d")
        public int deep;
    }

    public static class AliasItem {
        public String id;
        @Column("c[\"first.name\"]")
        public String first;
        @Column("c.geo.city")
        public String geoCity;
        @Column("geo.lat")
        public int lat;
        public AliasHome home;
    }

    public static class Home {
        public String city;
        public int zipCode;
        @Column("streetName")
        public String street;
        @Column("house-no")
        public int houseNo;
        public int value;
        @Column("geo.lat")
        public int lat;
        @Column("c[\"first.name\"]")
        public String first;
        public Country country;
        public List<Phone> phones;
        public Phone[] phoneArr;
    }

    public static class ArrayItem {
        public String id;
        public Home main;
        public Home[] homes;
        public List<Home> homeList;
        public Set<Home> homeSet;
        @Column
        public Home[] colHomes;
        @NonColumn
        public Home[] hiddenHomes;
        public Optional<Home> optHome;
        public Map<String, Home> homeMap;
        public String[] tags;
    }

    public static class ArrayOnlyItem {
        public String id;
        public Home[] homes;
    }

    public static class Level {
        public String id;
        @Column("house-no")
        public int houseNo;
        public Level[] levels;
        public Level next;
    }

    public static class MarkerItem {
        public String id;
        @Column("\u0001foo")
        public String ctl;
        @Column("\u0001homes\u0001city\u0001")
        public int spelled;
        public Home home;
        public List<Home> homes;
    }

    public static class Node {
        public String id;
        public int zipCode;
        public Node[] children;
        public Node parent;
        public List<Node> more;
    }

    public static class SelfArrayOnly {
        public String id;
        public SelfArrayOnly[] kids;
    }

    public static class MutualA {
        public String id;
        public MutualB[] bs;
        public MutualB b;
        public List<MutualB> bl;
    }

    public static class MutualB {
        public String id;
        public MutualA[] as;
        public MutualA a;
        public List<MutualA> al;
    }

    public static class Dense1 {
        public String id;
        public Dense1 d1;
        public Dense2 d2;
        public Dense3 d3;
        public Dense4 d4;
        public Dense1[] d1s;
        public Dense2[] d2s;
        public Dense3[] d3s;
        public Dense4[] d4s;
        public List<Dense1> d1List;
        public List<Dense2> d2List;
        public List<Dense3> d3List;
        public List<Dense4> d4List;
    }

    public static class Dense2 extends Dense1 {
    }

    public static class Dense3 extends Dense1 {
    }

    public static class Dense4 extends Dense1 {
    }

    public static class Coordinates {
        public String lat;
    }

    public static class GenericAddress {
        @Column(name = "geo")
        public Coordinates location;
        public List<GenericAddress> more;
        @Column(name = "streetName")
        public String street;
        public String postalCode;
        @Column(name = "UPC")
        public String upper;
        @Column(name = "upc")
        public String lower;
    }

    @SuppressWarnings("serial")
    public static class Addresses extends LinkedHashSet<GenericAddress> {
    }

    public static class Household {
        public String id;
        public Addresses homes;
    }

    public static class Box<T extends GenericAddress> {
        public T value;
    }

    public static class BoundedOwner<T extends GenericAddress> {
        public Box<?> wild;
        public List<T> homes;
    }

    public static class Group<T> {
        public T main;
        public T[] units;
        public List<T> entries;
    }

    @SuppressWarnings("serial")
    public static class Bounded<T extends GenericAddress> extends ArrayList<T> {
    }

    public static class NamedItem {
        public String id;
        public String name;
    }

    @SuppressWarnings("serial")
    public static class Tagged<T> extends ArrayList<GenericAddress> {
    }

    public static class Directory {
        public String id;
        public Household family;
        public Group<GenericAddress> owner;
        public Group<Household> residents;
        public List<Group<GenericAddress>> groups;
        public Group<GenericAddress>[] teams;
        public Bounded<?> bounded;
        public Tagged<NamedItem> tagged;
        @Column
        public Addresses direct;
        @NonColumn
        public Addresses ignored;
        public List<String> labels;
    }

    public static class OnlyAddresses {
        public List<GenericAddress> homes;
    }

    public static class IterableAddresses {
        public Iterable<GenericAddress> homes;
    }

    public static class Folder {
        public Folder next;
        public Group<GenericAddress> owner;
    }

    public static class RawAddress {
        @Column("streetName")
        public String street;
        public List<RawAddress> more;
    }

    public static class BaseBox<T extends RawAddress> {
        public T item;
        @Column
        public T mappedItem;
        public List<T> items;
    }

    @SuppressWarnings("rawtypes")
    public static class RawBox extends BaseBox {
        public String id;
    }

    public static class SingleBaseBox<T extends RawAddress> {
        public T item;
    }

    @SuppressWarnings("rawtypes")
    public static class SingleRawBox extends SingleBaseBox {
        public String id;
    }

    @Table("table_plain")
    public static class TableWithEmptyFieldLists {
        public String id;
        public RawAddress home;
    }

    @Table(name = "table_non_col", nonColumnFields = "secret")
    public static class TableWithNonColumnFields {
        public String id;
        public RawAddress secret;
    }

    @Table("o'neil")
    public static class DashCacheItem {
        public String id;
        @Column("first-name")
        public String fn;
        @Column("first-name x")
        public String fnx;
        @Column("o'clock")
        public String oclock;
    }

    public static class PlainCacheItem {
        public String id;
        public String name;
    }

    public static class Depot {
        public String id;
        @Column("service area")
        public String area;
    }

    public static class ConcurrentCacheItem {
        public String id;
        public RawAddress home;
        @Column("first-name")
        public String firstName;
    }

    public static class DuplicateAndNonColumnItem {
        public String id;
        @Column("dup-col")
        public String first;
        @Column("dup-col")
        public String second;
        @NonColumn
        @Column("ignored-col")
        public String ignored;
        @Column("1.5")
        public String numCol;
        @Column("a.b")
        public String pathCol;
    }

    @Table("(SELECT VALUE 'unclosed)")
    public static class UnclosedQuoteSubqueryTableItem {
        public String id;
    }

    public static class PreMappedOnlyNonColumnItem {
        public String id;
        @NonColumn
        @Column("1.5")
        public String hiddenNum;
    }

    public static class RawErasedMarkedBase<T> {
        @Column
        public T marked;
    }

    public static class RawErasedMarkedMid<T extends RawAddress> extends RawErasedMarkedBase<T> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawErasedMarkedColumnLeaf extends RawErasedMarkedMid {
        public String id;
    }

    public static class RawErasedNonColBase<T> {
        public T ignored;
    }

    public static class RawErasedNonColMid<T extends RawAddress> extends RawErasedNonColBase<T> {
    }

    @Table(nonColumnFields = "ignored")
    @SuppressWarnings("rawtypes")
    public static class RawErasedNonColumnLeaf extends RawErasedNonColMid {
        public String id;
    }

    public static class SameNameColumnItem {
        @Column("id")
        public String id;
    }

    public static class NestedNonColChild {
        public String city;
        @NonColumn
        public String secret;
    }

    public static class NestedNonColOwner {
        public String id;
        public NestedNonColChild child;
    }

    public static class MemberNameVariants {
        @Column("a.b")
        public String pathCol;
        @Column("plain")
        public String plainCol;
        @Column("c")
        public String singleC;
        @Column("cat.x")
        public String catDot;
        @Column("c.x")
        public String cDot;
        @Column("c[\"x\"]")
        public String cBracket;
        @Column("$")
        public String singleDollar;
    }

    public static class ArrayFallbackOwner {
        public String id;
        public List<RawAddress> homes;
    }
}
