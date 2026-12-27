/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.da.QueryBuilderLeakAssertions;
import com.landawn.abacus.da.azure.CosmosTestFixtures.Shipment;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Dsl;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.query.QueryUtil.ColumnInfo;
import com.landawn.abacus.query.SqlBuilder;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Cosmos DB SQL subquery scoping, {@code FROM}-less subqueries, raw subquery name mapping,
 * array-literal and object-literal copied-name mapping, and side-by-side query comparison guards.
 */
public class CosmosSubquerySqlTest extends MockitoTestBase {

    private static final NamingPolicy CAMEL = NamingPolicy.CAMEL_CASE;
    private static final NamingPolicy SNAKE = NamingPolicy.SNAKE_CASE;
    private static final NamingPolicy SCREAMING = NamingPolicy.SCREAMING_SNAKE_CASE;
    private static final String WHERE_PREFIX = "SELECT * FROM t c WHERE ";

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

    // ---- 1. Subquery scoping and FROM-less subqueries ----

    @Test
    void structuredSubqueryRetainsLocalAliasesParametersAndNullRewrite() {
        final Condition condition = Filters.and(Filters.eq("id", "root"),
                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE (t.score > 0) AND t.name IS NULL AND t.value = ?", List.of("child"))));

        final SqlQuerySpec spec = captureSpec(SNAKE, ScopeItem.class, condition);

        assertEquals(
                "SELECT * FROM scope_item c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE (t.score > 0) AND IS_NULL(t.name) AND t[\"value\"] = @p1))",
                spec.getQueryText());
        assertEquals(List.of("@p0", "@p1"), spec.getParameters().stream().map(parameter -> parameter.getName()).toList());
        assertEquals(List.of("root", "child"), spec.getParameters().stream().map(parameter -> parameter.getValue(String.class)).toList());
    }

    @Test
    void nestedSubqueriesAndQuotedParenthesesPreserveScopeBeforeOuterQualificationResumes() {
        final Condition condition = Filters
                .expr("EXISTS (SELECT * FROM c WHERE c.id = ')' AND EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t = 1)) AND NOT group");

        assertEquals(
                "SELECT * FROM scope_item c WHERE EXISTS (SELECT * FROM c WHERE c.id = ')' AND EXISTS (SELECT value t FROM t IN c.tags WHERE t = 1)) AND NOT c[\"group\"]",
                where(SNAKE, ScopeItem.class, condition));
    }

    @Test
    void subqueryAliasesSurviveScreamingSnakeLiteralNormalization() {
        final Condition condition = Filters.exists(
                Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.active = TRUE AND t.deleted = FALSE AND t.missing = NULL AND t.other = UNDEFINED"));

        assertEquals(
                "SELECT * FROM SCOPE_ITEM c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t.active = true AND t.deleted = false AND t.missing = null AND t.other = undefined)",
                where(SCREAMING, ScopeItem.class, condition));
    }

    @ParameterizedTest
    @ValueSource(strings = { "SELECT VALUE c.name", "SELECT VALUE 1", "SELECT c.name", "SELECT c.name AS name WHERE c.active = true",
            "SELECT VALUE (SELECT VALUE c.name)", "SELECT VALUE {'name': c.name, 'close': ')'}", "SELECT VALUE [c.name, c.id]",
            "SELECT VALUE CONCAT(c.name, ')')", "SELECT undefined", "SELECT -1", "SELECT +1", "SELECT [c.id]", "SELECT []", "SELECT (c.id) AS id",
            "SELECT(c.id) AS id", "SELECT [c.id, ')'] AS ids WHERE c.active = true" })
    void subqueriesWithoutFromPreserveProjectionAndResumeOuterQualification(final String subquery) {
        final SqlQuerySpec spec = captureSpec(SNAKE, ScopeItem.class, Filters.and(Filters.exists(Filters.subQuery(subquery)), Filters.eq("id", "root")));

        assertEquals("SELECT * FROM scope_item c WHERE (EXISTS (" + subquery + ")) AND (c.id = @p0)", spec.getQueryText());
        assertEquals(1, spec.getParameters().size());
        assertEquals("root", spec.getParameters().getFirst().getValue(String.class));
    }

    @Test
    void scalarSubqueryWithoutFromRetainsParameterAndLiteralNormalization() {
        final SqlQuerySpec spec = captureSpec(SCREAMING, ScopeItem.class,
                Filters.exists(Filters.subQuery("SELECT VALUE TRUE WHERE c.id = ?", List.of("root"))));

        assertEquals("SELECT * FROM SCOPE_ITEM c WHERE EXISTS (SELECT VALUE true WHERE c.id = @p0)", spec.getQueryText());
        assertEquals(List.of("@p0"), spec.getParameters().stream().map(parameter -> parameter.getName()).toList());
        assertEquals("root", spec.getParameters().getFirst().getValue(String.class));
    }

    @ParameterizedTest
    @ValueSource(strings = { "SELECT -1", "SELECT [c.id]", "SELECT (c.id) AS id" })
    void notExistsWithoutFromPreservesScopeAndParametersForEveryNamingPolicy(final String projection) {
        for (final NamingPolicy policy : List.of(SNAKE, SCREAMING, CAMEL)) {
            final Condition condition = Filters.and(Filters.notExists(Filters.subQuery(projection + " WHERE c.id = ?", List.of("child"))),
                    Filters.eq("id", "root"));
            final SqlQuerySpec spec = captureSpec(policy, ScopeItem.class, condition);
            final String table = policy == SCREAMING ? "SCOPE_ITEM" : policy == CAMEL ? "scopeItem" : "scope_item";
            final String outerId = policy == SCREAMING ? "ID" : "id";

            assertEquals("SELECT * FROM " + table + " c WHERE (NOT EXISTS (" + projection + " WHERE c.id = @p0)) AND (c." + outerId + " = @p1)",
                    spec.getQueryText());
            assertEquals(List.of("child", "root"), spec.getParameters().stream().map(parameter -> parameter.getValue(String.class)).toList());
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = { "(SELECT VALUE 1) = 1 | (SELECT value 1) = 1", "EXISTS (SELECT VALUE c.name) | EXISTS (SELECT value c.name)",
            "(select * 2) > 1 | (c[\"select\"] * 2) > 1", "(select + 2) > 1 | (c[\"select\"] + 2) > 1", "(select IS NULL) | (IS_NULL(c[\"select\"]))",
            "(select AND active) | (c[\"select\"] AND c.active)", "(select[0] = 1) | (c[\"select\"][0] = 1)", "(select - 1) > 0 | (c[\"select\"] - 1) > 0",
            "EXISTS (SELECT -1) | EXISTS (SELECT -1)", "EXISTS (SELECT [c.id]) | EXISTS (SELECT [c.id])",
            "NOT EXISTS (SELECT (c.id) AS projection) | NOT EXISTS (SELECT (c.id) AS projection)", "exists(SELECT -1) | exists(SELECT -1)" })
    void rawSubqueriesAndSelectPropertiesRemainDistinct(final String condition, final String expected) {
        assertEquals("SELECT * FROM scope_item c WHERE " + expected + " AND NOT c[\"group\"]",
                where(SNAKE, ScopeItem.class, Filters.expr(condition + " AND NOT group")));
    }

    @ParameterizedTest
    @ValueSource(strings = { "SELECT []", "SELECT [ ]", "SELECT [  ]" })
    void emptyArrayFromLessSubqueryIsUnambiguousForEveryNamingPolicy(final String subquery) {
        for (final NamingPolicy policy : List.of(SNAKE, SCREAMING, CAMEL)) {
            final Condition condition = Filters.and(Filters.expr("IS_DEFINED((" + subquery + "))"), Filters.eq("id", "root"));
            final SqlQuerySpec spec = captureSpec(policy, ScopeItem.class, condition);
            final String table = policy == SCREAMING ? "SCOPE_ITEM" : policy == CAMEL ? "scopeItem" : "scope_item";
            final String outerId = policy == SCREAMING ? "ID" : "id";

            assertEquals("SELECT * FROM " + table + " c WHERE (IS_DEFINED((" + subquery + "))) AND (c." + outerId + " = @p0)", spec.getQueryText());
            assertEquals("root", spec.getParameters().getFirst().getValue(String.class));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "SELECT -1", "SELECT +1", "SELECT -0.5", "SELECT +1.25", "SELECT -1e3" })
    void unaryFromLessSubqueriesUseKeywordCasingToAvoidPropertyAmbiguity(final String subquery) {
        for (final NamingPolicy policy : List.of(SNAKE, CAMEL)) {
            final Condition condition = Filters.and(Filters.expr("IS_DEFINED((" + subquery + "))"), Filters.eq("id", "root"));
            final SqlQuerySpec spec = captureSpec(policy, ScopeItem.class, condition);
            final String table = policy == CAMEL ? "scopeItem" : "scope_item";

            assertEquals("SELECT * FROM " + table + " c WHERE (IS_DEFINED((" + subquery + "))) AND (c.id = @p0)", spec.getQueryText());
            assertEquals("root", spec.getParameters().getFirst().getValue(String.class));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "SELECT [c.id]", "SELECT [c.id] AS ids", "SELECT [c.id] WHERE c.id = 'x'", "SELECT [c.id] AS ids WHERE c.id = 'x'",
            "SELECT -1 AS value" })
    void nonExistsFromLessProjectionsRetainLocalAliasesAndClauses(final String subquery) {
        assertEquals("SELECT * FROM scope_item c WHERE IS_DEFINED((" + subquery + ")) AND NOT c[\"group\"]",
                where(SNAKE, ScopeItem.class, Filters.expr("IS_DEFINED((" + subquery + ")) AND NOT group")));
    }

    @Test
    void nonExistsUnarySubqueryCanBeUsedAsScalarOperand() {
        assertEquals("SELECT * FROM scope_item c WHERE (SELECT -1) = -1 AND NOT c[\"group\"]",
                where(SNAKE, ScopeItem.class, Filters.expr("(SELECT -1) = -1 AND NOT group")));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = { "SELECT (id) | SELECT (c.id)", "SELECT (id) AS id | SELECT (c.id) AS id" })
    void parenthesizedFromLessProjectionKeepsAliasBare(final String subquery, final String expectedSubquery) {
        final String sql = where(SNAKE, ScopeItem.class, Filters.expr("IS_DEFINED((" + subquery + ")) AND NOT group"));
        assertEquals("SELECT * FROM scope_item c WHERE IS_DEFINED((" + expectedSubquery + ")) AND NOT c[\"group\"]", sql);
        assertFalse(sql.contains("AS c."), sql);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = { "SELECT (category) AS label | SELECT (c.category) AS label", "SELECT (id + bonus) | SELECT (c.id + c.bonus)" })
    void parenthesizedFromLessProjectionQualifiesNamesLeftBareByAbacusQuery(final String subquery, final String expectedSubquery) {
        assertEquals("SELECT * FROM scope_item c WHERE IS_DEFINED((" + expectedSubquery + ")) AND NOT c[\"group\"]",
                where(SNAKE, ScopeItem.class, Filters.expr("IS_DEFINED((" + subquery + ")) AND NOT group")));
    }

    @Test
    void quotedTextThatLooksLikeQualifiedAliasAndLowercaseAsAlias() {
        assertAll(
                () -> assertEquals("SELECT * FROM scope_item c WHERE IS_DEFINED((SELECT (c.id) AS id)) AND c.note = 'AS c.x'",
                        where(SNAKE, ScopeItem.class, Filters.expr("IS_DEFINED((SELECT (id) AS id)) AND note = 'AS c.x'"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE IS_DEFINED((SELECT (c.id) AS id))",
                        where(SNAKE, ScopeItem.class, Filters.expr("IS_DEFINED((SELECT (id) as id))"))));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = { "(select -1) > 0 | (c[\"select\"] -1) > 0", "(select [0]) = 1 | (c[\"select\"] [0]) = 1" })
    void ambiguousFromLessPropertyFormsRemainQualified(final String condition, final String expected) {
        assertEquals("SELECT * FROM scope_item c WHERE " + expected + " AND NOT c[\"group\"]",
                where(SNAKE, ScopeItem.class, Filters.expr(condition + " AND NOT group")));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = { "(SELECT -1) > 0 | (c[\"SELECT\"] -1) > 0", "(SELECT [0]) = 1 | (c[\"SELECT\"] [0]) = 1" })
    void ambiguousUppercaseFormsRemainPropertiesUnderScreamingSnake(final String condition, final String expected) {
        assertEquals("SELECT * FROM SCOPE_ITEM c WHERE " + expected + " AND NOT c[\"GROUP\"]",
                where(SCREAMING, ScopeItem.class, Filters.expr(condition + " AND NOT group")));
    }

    @ParameterizedTest
    @ValueSource(strings = { "+", "-", "*", "/" })
    void fromPropertyFollowedByArithmeticDoesNotStartSubqueryScope(final String operator) {
        assertEquals("SELECT * FROM scope_item c WHERE (c[\"select\"] * c[\"from\"] " + operator + " 1) > 0 AND NOT c[\"group\"]",
                where(SNAKE, ScopeItem.class, Filters.expr("(select * from " + operator + " 1) > 0 AND NOT group")));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = { "(select * from IN (1, 2)) | (c[\"select\"] * c[\"from\"] IN (1, 2))",
            "(select * from LIKE 'x%') | (c[\"select\"] * c[\"from\"] LIKE 'x%')" })
    void fromPropertyFollowedByPredicateDoesNotStartSubqueryScope(final String condition, final String expected) {
        assertEquals("SELECT * FROM scope_item c WHERE " + expected + " AND NOT c[\"group\"]",
                where(SNAKE, ScopeItem.class, Filters.expr(condition + " AND NOT group")));
    }

    @ParameterizedTest
    @ValueSource(strings = { "[0]", "[ 0 ]", "['x']" })
    void fromPropertySubscriptDoesNotStartSubqueryScope(final String subscript) {
        assertEquals("SELECT * FROM scope_item c WHERE (c[\"select\"] * c[\"from\"] " + subscript + ") > 0 AND NOT c[\"group\"]",
                where(SNAKE, ScopeItem.class, Filters.expr("(select * from " + subscript + ") > 0 AND NOT group")));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = { "SELECT * FROM c | SELECT * FROM c",
            "SELECT * FROM (SELECT VALUE 1) AS nested | SELECT * FROM (SELECT value 1) AS nested" })
    void validFromSourcesStillEnableNonExistsSubqueryScope(final String subquery, final String expectedSubquery) {
        assertEquals("SELECT * FROM scope_item c WHERE IS_DEFINED((" + expectedSubquery + ")) AND NOT c[\"group\"]",
                where(SNAKE, ScopeItem.class, Filters.expr("IS_DEFINED((" + subquery + ")) AND NOT group")));
    }

    @Test
    void fromLessProjectionAndSubqueryFromClauseSyntaxEdges() throws Exception {
        assertAll(() -> assertEquals("SELECT * FROM scope_item c WHERE (c[\"SELECT\"]", where(SNAKE, ScopeItem.class, Filters.expr("(SELECT"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE IS_DEFINED((SELECT ['a\\'b', 'c''d']))",
                        where(SNAKE, ScopeItem.class, Filters.expr("IS_DEFINED((SELECT ['a\\'b', 'c''d']))"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE (c[\"SELECT\"] [c.x) > 0", where(SNAKE, ScopeItem.class, Filters.expr("(SELECT [x) > 0"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE (c[\"SELECT\"] - 1) > 0", where(SNAKE, ScopeItem.class, Filters.expr("(SELECT - 1) > 0"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE (c[\"SELECT\"] -c.x) > 0", where(SNAKE, ScopeItem.class, Filters.expr("(SELECT -x) > 0"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE IS_DEFINED((SELECT -1e+2))",
                        where(SNAKE, ScopeItem.class, Filters.expr("IS_DEFINED((SELECT -1e+2))"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE (c[\"SELECT\"] -1e) > 0", where(SNAKE, ScopeItem.class, Filters.expr("(SELECT -1e) > 0"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE (c[\"SELECT\"] -1e+) > 0",
                        where(SNAKE, ScopeItem.class, Filters.expr("(SELECT -1e+) > 0"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE (c[\"SELECT\"] -1x) > 0", where(SNAKE, ScopeItem.class, Filters.expr("(SELECT -1x) > 0"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE (c[\"SELECT\"] -1 c.foo) > 0",
                        where(SNAKE, ScopeItem.class, Filters.expr("(SELECT -1 foo) > 0"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE (c[\"SELECT\"] -1 AS 1) > 0",
                        where(SNAKE, ScopeItem.class, Filters.expr("(SELECT -1 AS 1) > 0"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE (select * 'a\\'b' 'c''d' FROM t)",
                        where(SNAKE, ScopeItem.class, Filters.expr("(select * 'a\\'b' 'c''d' FROM t)"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE (c[\"select\"] * c[\"from\"] [-1]) > 0 AND NOT c[\"group\"]",
                        where(SNAKE, ScopeItem.class, Filters.expr("(select * from [-1]) > 0 AND NOT group"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE (c[\"select\"] * c[\"from\"] [+2]) > 0 AND NOT c[\"group\"]",
                        where(SNAKE, ScopeItem.class, Filters.expr("(select * from [+2]) > 0 AND NOT group"))));

        final Method hasFrom = CosmosContainerExecutor.class.getDeclaredMethod("hasCosmosSubqueryFromClause", String.class, int.class);
        hasFrom.setAccessible(true);
        final String text = "(SELECT * FROM   ";
        assertEquals(Boolean.FALSE, hasFrom.invoke(null, text, text.indexOf("SELECT") + "SELECT".length()));
    }

    @Test
    void subqueryInsideSelectedExpression() {
        final String selected = "ARRAY(SELECT VALUE t FROM t IN c.tags WHERE t = 'a')";

        assertAll(
                () -> assertQuery(CAMEL, SelectedSubqueryItem.class, List.of(selected, "id"), Filters.eq("id", "x"),
                        "SELECT VALUE { \"" + selected
                                + "\": ARRAY(SELECT value t FROM t IN c.tags WHERE t = 'a'), \"id\": c.id } FROM selectedSubqueryItem c WHERE c.id = @p0",
                        List.of("x")),
                () -> assertQuery(SNAKE, SelectedSubqueryItem.class, List.of(selected), Filters.eq("firstName", "x"),
                        "SELECT VALUE { \"" + selected
                                + "\": ARRAY(SELECT value t FROM t IN c.tags WHERE t = 'a') } FROM selected_subquery_item c WHERE c.first_name = @p0",
                        List.of("x")));
    }

    @Test
    void screamingSnakeBracketAccessorKeepsItemAliasAndDocumentedLimitations() {
        assertAll(
                () -> assertEquals("SELECT * FROM SCOPE_ITEM c WHERE c['bonusPoints'] = 1",
                        where(SCREAMING, ScopeItem.class, Filters.expr("c['bonusPoints'] = 1"))),
                () -> assertEquals("SELECT * FROM SCOPE_ITEM c WHERE IS_NULL(c[\"first name\"])",
                        where(SCREAMING, ScopeItem.class, Filters.expr("c[\"first name\"] IS NULL"))),
                () -> assertEquals("SELECT * FROM SCOPE_ITEM c WHERE IS_DEFINED(c['x']) AND c ['y'] = 1 AND IS_NULL(c[0])",
                        where(SCREAMING, ScopeItem.class, Filters.expr("IS_DEFINED(c['x']) AND c ['y'] = 1 AND c[0] IS NULL"))),
                () -> assertEquals("SELECT * FROM SCOPE_ITEM c WHERE c['a']['b'] = 1 OR c.A['b'] = 2",
                        where(SCREAMING, ScopeItem.class, Filters.expr("c['a']['b'] = 1 OR c.a['b'] = 2"))),
                () -> assertEquals("SELECT * FROM SCOPE_ITEM c WHERE c.ID > c['bonusPoints'] * 2",
                        where(SCREAMING, ScopeItem.class, Filters.gt("id", Filters.expr("c['bonusPoints'] * 2")))),
                () -> assertEquals("SELECT * FROM SCOPE_ITEM c WHERE ARRAY_CONTAINS(c['tags'], 'x')",
                        where(SCREAMING, ScopeItem.class, Filters.expr("ARRAY_CONTAINS(c['tags'], 'x')"))),
                () -> assertEquals("SELECT * FROM SCOPE_ITEM c WHERE (ARRAY_CONTAINS(c['tags'], 'x')) AND (c.ID = @p0)",
                        where(SCREAMING, ScopeItem.class, Filters.and(Filters.expr("ARRAY_CONTAINS(c['tags'], 'x')"), Filters.eq("id", "root")))),
                () -> assertEquals("SELECT * FROM SCOPE_ITEM c WHERE EXISTS (SELECT VALUE C FROM C IN c.children WHERE C['x'] = 1)",
                        where(SCREAMING, ScopeItem.class, Filters.exists(Filters.subQuery("SELECT VALUE C FROM C IN c.children WHERE C['x'] = 1")))),
                () -> assertEquals("SELECT * FROM SCOPE_ITEM c WHERE c.C = @p0", where(SCREAMING, ScopeItem.class, Filters.eq("c", 1))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE c['bonusPoints'] = 1",
                        where(SNAKE, ScopeItem.class, Filters.expr("c['bonusPoints'] = 1"))),
                () -> assertEquals("SELECT * FROM scopeItem c WHERE c['bonusPoints'] = 1", where(CAMEL, ScopeItem.class, Filters.expr("c['bonusPoints'] = 1"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE c.name = 'O\\'Brien' AND c.bonusPoints > 1",
                        where(SNAKE, ScopeItem.class, Filters.expr("name = 'O\\'Brien' AND bonusPoints > 1"))),
                () -> assertEquals("SELECT * FROM scope_item c WHERE (c.name = 'O\\'Brien') AND (c.bonus_points > 1)",
                        where(SNAKE, ScopeItem.class, Filters.and(Filters.expr("name = 'O\\'Brien'"), Filters.expr("bonusPoints > 1")))),
                () -> assertEquals("SELECT * FROM SCOPE_ITEM c WHERE EXISTS(SELECT VALUE T FROM T IN c.CHILDREN WHERE T.X = C['y'])",
                        where(SCREAMING, ScopeItem.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.children WHERE t.x = c['y'])"))),
                () -> assertEquals("SELECT * FROM SCOPE_ITEM c WHERE EXISTS (SELECT VALUE t FROM t IN c.children WHERE t.x = c['y'])",
                        where(SCREAMING, ScopeItem.class, Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.children WHERE t.x = c['y']")))),
                () -> assertEquals("SELECT * FROM SCOPE_ITEM c WHERE (EXISTS (SELECT VALUE t FROM t IN c.children WHERE t.x = c['y'])) AND (c['z'] = 1)", where(
                        SCREAMING, ScopeItem.class,
                        Filters.and(Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.children WHERE t.x = c['y']")), Filters.expr("c['z'] = 1")))));
    }

    // ---- 2. Raw subquery name mapping and clause modifiers ----

    @Test
    void onlyQualifiedNamesArePropertiesInRawSubQuery() {
        final String qualified = "EXISTS(SELECT VALUE t FROM t IN c.pastJobs WHERE t = c.firstName)";
        final String unqualified = "EXISTS(SELECT VALUE t FROM t IN pastJobs WHERE t = firstName)";

        assertAll(() -> assertEquals("EXISTS(SELECT value t FROM t IN c.pastJobs WHERE t = c.fn)", wherePredicate(CAMEL, Person.class, qualified)),
                () -> assertEquals("EXISTS(SELECT value t FROM t IN c.past_jobs WHERE t = c.fn)", wherePredicate(SNAKE, Person.class, qualified)),
                () -> assertEquals("EXISTS(SELECT VALUE T FROM T IN c.PAST_JOBS WHERE T = c.fn)", wherePredicate(SCREAMING, Person.class, qualified)),
                () -> assertEquals("EXISTS(SELECT value t FROM t IN pastJobs WHERE t = firstName)", wherePredicate(CAMEL, Person.class, unqualified)),
                () -> assertEquals("EXISTS(SELECT value t FROM t IN past_jobs WHERE t = first_name)", wherePredicate(SNAKE, Person.class, unqualified)),
                () -> assertEquals("EXISTS(SELECT VALUE T FROM T IN PAST_JOBS WHERE T = FIRST_NAME)", wherePredicate(SCREAMING, Person.class, unqualified)),
                () -> assertEquals("ARRAY_LENGTH(ARRAY(SELECT value t FROM t IN c.past_jobs)) > 1 AND c.fn = 'x'",
                        wherePredicate(SNAKE, Person.class, "ARRAY_LENGTH(ARRAY(SELECT VALUE t FROM t IN c.pastJobs)) > 1 AND firstName = 'x'")));
    }

    @Test
    void aliasNamedLikePropertyNestedSubQueriesAndOwnSourceNamedC() {
        assertAll(
                () -> assertEquals("EXISTS(SELECT value firstName FROM firstName IN c.pastJobs WHERE firstName = c.fn)",
                        wherePredicate(CAMEL, Person.class, "EXISTS(SELECT VALUE firstName FROM firstName IN c.pastJobs WHERE firstName = c.firstName)")),
                () -> assertEquals("[c.fn] = c.past_jobs AND EXISTS(SELECT value first_name FROM first_name IN c.past_jobs WHERE first_name = c.fn)",
                        wherePredicate(SNAKE, Person.class,
                                "[firstName] = pastJobs AND EXISTS(SELECT VALUE firstName FROM firstName IN c.pastJobs WHERE firstName = c.firstName)")),
                () -> assertEquals(
                        "EXISTS(SELECT value t FROM t IN c.past_jobs WHERE EXISTS(SELECT value j FROM j IN c.past_jobs WHERE j != c.fn AND j != first_name))",
                        wherePredicate(SNAKE, Person.class,
                                "EXISTS(SELECT VALUE t FROM t IN c.pastJobs WHERE EXISTS(SELECT VALUE j FROM j IN c.pastJobs"
                                        + " WHERE j != c.firstName AND j != firstName))")),
                () -> assertEquals("EXISTS(SELECT value 1 FROM c WHERE c.first_name = 'x')",
                        wherePredicate(SNAKE, Person.class, "EXISTS(SELECT VALUE 1 FROM c WHERE c.firstName = 'x')")),
                () -> assertEquals("[c.id] = [1] AND EXISTS(SELECT value 1 FROM c WHERE c.first_name = 'x')",
                        wherePredicate(SNAKE, Person.class, "[id] = [1] AND EXISTS(SELECT VALUE 1 FROM c WHERE c.firstName = 'x')")));
    }

    @Test
    void keywordsStayKeywordsInRawSubQueriesAndAroundArrayLiterals() {
        for (final String subQuery : List.of("EXISTS(SELECT VALUE t FROM t IN c.tags)", "EXISTS(select VALUE t from t IN c.tags)",
                "EXISTS(Select Value t From t In c.tags)")) {
            assertAll(subQuery,
                    () -> assertEquals("exists(select value t from t in c.tags)", wherePredicate(CAMEL, KeywordColumns.class, subQuery).toLowerCase()),
                    () -> assertEquals("exists(select value t from t in c.tags)", wherePredicate(SNAKE, KeywordColumns.class, subQuery).toLowerCase()),
                    () -> assertEquals("EXISTS(SELECT VALUE T FROM T IN C.TAGS)", wherePredicate(SCREAMING, KeywordColumns.class, subQuery).toUpperCase()),
                    () -> assertEquals("c[\"value\"] = 1 and exists(select value t from t in c.tags)",
                            wherePredicate(CAMEL, KeywordColumns.class, "VALUE = 1 AND " + subQuery).toLowerCase()));
        }

        final String selected = "ARRAY(SELECT [f(c.tags[0])] from t in c.tags where t = from)";
        assertAll(
                () -> assertEquals("EXISTS(SELECT [f(c.tags[0])] from t in c.tags where t = c[\"value\"] order by t)",
                        wherePredicate(CAMEL, Keywords.class, "EXISTS(SELECT [f(c.tags[0])] from t in c.tags where t = c.value order by t)")),
                () -> assertEquals("[[c.id]] = c.tags AND EXISTS(select [f(1)] from t in c.tags where t = value order by t)",
                        wherePredicate(CAMEL, Keywords.class, "[[id]] = tags AND EXISTS(select [f(1)] from t in c.tags where t = value order by t)")),
                () -> assertEquals("[ARRAY(select t[0] from t in tags where t = value)] = c[\"from\"]",
                        wherePredicate(CAMEL, Keywords.class, "[ARRAY(select t[0] from t in tags where t = value)] = from")),
                () -> assertEquals("SELECT VALUE { \"from\": c[\"from\"], \"" + selected + "\": " + selected + " } FROM keywords c",
                        select(CAMEL, Keywords.class, "from", selected)),
                () -> assertEquals("(c[\"select\"][0] ? 'x' : c.fn) = [c.id]", wherePredicate(CAMEL, Keywords.class, "(select[0] ? 'x' : firstName) = [id]")),
                () -> assertEquals("(c[\"select\"] = 1 OR c.fn = 'x') AND [c.id] = c.tags",
                        wherePredicate(CAMEL, Keywords.class, "(c.select = 1 OR firstName = 'x') AND [id] = tags")));
    }

    @Test
    void clauseKeywordsAndModifierProjectionsInRawSubQueries() {
        assertAll(
                () -> assertEquals("SELECT * FROM valP c WHERE ARRAY_CONTAINS(ARRAY(SELECT value t FROM t IN c.tags), 'a')",
                        where(CAMEL, ValP.class, Filters.expr("ARRAY_CONTAINS(ARRAY(SELECT value t FROM t IN c.tags), 'a')"))),
                () -> assertEquals("SELECT * FROM val_p c WHERE ARRAY_CONTAINS(ARRAY(SELECT value t FROM t IN c.tags), 'a')",
                        where(SNAKE, ValP.class, Filters.expr("ARRAY_CONTAINS(ARRAY(SELECT value t FROM t IN c.tags), 'a')"))),
                () -> assertEquals("SELECT * FROM VAL_P c WHERE ARRAY_CONTAINS(ARRAY(SELECT VALUE T FROM T IN c.TAGS), 'a')",
                        where(SCREAMING, ValP.class, Filters.expr("ARRAY_CONTAINS(ARRAY(SELECT VALUE t FROM t IN c.tags), 'a')"))),
                () -> assertEquals("SELECT * FROM valP c WHERE EXISTS(SELECT value t FROM t IN c.tags WHERE t = c[\"value\"])",
                        where(CAMEL, ValP.class, Filters.expr("EXISTS(SELECT value t FROM t IN c.tags WHERE t = c.value)"))),
                () -> assertEquals(
                        "SELECT VALUE { \"id\": c.id, \"ARRAY(SELECT value t FROM t IN c.tags)\": ARRAY(SELECT value t FROM t IN c.tags) } FROM valP c",
                        select(CAMEL, ValP.class, "id", "ARRAY(SELECT value t FROM t IN c.tags)")),
                () -> assertEquals("SELECT * FROM kwColV c WHERE EXISTS(SELECT value t FROM t IN c.tags) AND (SELECT value COUNT(1) FROM t IN c.tags) > 1",
                        where(CAMEL, KwColV.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags) AND (SELECT VALUE COUNT(1) FROM t IN c.tags) > 1"))),
                () -> assertEquals("SELECT * FROM kw_col_v c WHERE ARRAY_LENGTH(ARRAY(SELECT TOP 1 value t FROM t IN c.tags)) = 1",
                        where(SNAKE, KwColV.class, Filters.expr("ARRAY_LENGTH(ARRAY(SELECT TOP 1 VALUE t FROM t IN c.tags)) = 1"))),
                () -> assertEquals("SELECT * FROM KW_COL_V c WHERE EXISTS(SELECT VALUE T FROM T IN c.TAGS)",
                        where(SCREAMING, KwColV.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM IN_ITEM c WHERE EXISTS(SELECT VALUE T FROM T IN c.TAGS)",
                        where(SCREAMING, InItem.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valP c WHERE ARRAY_LENGTH(ARRAY(SELECT TOP 1 c[\"value\"] FROM t IN c.tags)) = 1",
                        where(CAMEL, ValP.class, Filters.expr("ARRAY_LENGTH(ARRAY(SELECT TOP 1 c.value FROM t IN c.tags)) = 1"))),
                () -> assertEquals("SELECT * FROM valP c WHERE EXISTS(SELECT DISTINCT c[\"value\"] FROM t IN c.tags)",
                        where(CAMEL, ValP.class, Filters.expr("EXISTS(SELECT DISTINCT c.value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valP c WHERE EXISTS(SELECT c[\"value\"] FROM t IN c.tags)",
                        where(CAMEL, ValP.class, Filters.expr("EXISTS(SELECT c.value /* x */ FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM VAL_P c WHERE ARRAY_LENGTH(ARRAY(SELECT TOP 1 c[\"VALUE\"] FROM T IN c.TAGS)) = 1",
                        where(SCREAMING, ValP.class, Filters.expr("ARRAY_LENGTH(ARRAY(SELECT TOP 1 c.value FROM t IN c.tags)) = 1"))),
                () -> assertEquals("SELECT * FROM VAL_P c WHERE EXISTS(SELECT DISTINCT c[\"VALUE\"] FROM T IN c.TAGS)",
                        where(SCREAMING, ValP.class, Filters.expr("EXISTS(SELECT DISTINCT c.value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valP c WHERE EXISTS(SELECT value c[\"value\"] FROM t IN c.tags)",
                        where(CAMEL, ValP.class, Filters.expr("EXISTS(SELECT VALUE c.value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valP c WHERE EXISTS(SELECT DISTINCT value t FROM t IN c.tags)",
                        where(CAMEL, ValP.class, Filters.expr("EXISTS(SELECT DISTINCT VALUE t FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM VAL_P c WHERE EXISTS(SELECT TOP 1 VALUE T FROM T IN c.TAGS)",
                        where(SCREAMING, ValP.class, Filters.expr("EXISTS(SELECT TOP 1 VALUE t FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM IN_ITEM c WHERE EXISTS(SELECT TOP 1 c[\"IN\"] FROM T IN c.TAGS)",
                        where(SCREAMING, InItem.class, Filters.expr("EXISTS(SELECT TOP 1 c.in FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM inItem c WHERE EXISTS(SELECT value c[\"in\"] FROM t IN c.tags)",
                        where(CAMEL, InItem.class, Filters.expr("EXISTS(SELECT VALUE c.in FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valP c WHERE EXISTS(SELECT TOP 1 value FROM t IN c.tags)",
                        where(CAMEL, ValP.class, Filters.expr("EXISTS(SELECT TOP 1 value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM k1 c WHERE EXISTS(SELECT TOP 1 c[\"in\"] FROM t IN c.tags)",
                        where(CAMEL, K1.class, Filters.expr("EXISTS(SELECT TOP 1 c.in FROM t IN c.tags)"))));

        // Entity with both 'value' and 'from' properties
        assertAll(
                () -> assertEquals("SELECT * FROM valueFromItem c WHERE EXISTS(SELECT value c[\"value\"] FROM t IN c.tags)",
                        where(CAMEL, ValueFromItem.class, Filters.expr("EXISTS(SELECT VALUE c.value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valueFromItem c WHERE EXISTS(SELECT TOP 1 c[\"value\"] FROM t IN c.tags)",
                        where(CAMEL, ValueFromItem.class, Filters.expr("EXISTS(SELECT TOP 1 c.value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valueFromItem c WHERE EXISTS(SELECT value c[\"from\"] FROM t IN c.tags)",
                        where(CAMEL, ValueFromItem.class, Filters.expr("EXISTS(SELECT VALUE c.from FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valueFromItem c WHERE c[\"from\"] = @p0", where(CAMEL, ValueFromItem.class, Filters.eq("from", 1))),
                () -> assertEquals("SELECT * FROM VALUE_FROM_ITEM c WHERE EXISTS(SELECT VALUE c[\"VALUE\"] FROM T IN c.TAGS)",
                        where(SCREAMING, ValueFromItem.class, Filters.expr("EXISTS(SELECT VALUE c.value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM VALUE_FROM_ITEM c WHERE ARRAY_CONTAINS(ARRAY(SELECT VALUE c[\"VALUE\"] FROM T IN c.TAGS), 1)",
                        where(SCREAMING, ValueFromItem.class, Filters.expr("ARRAY_CONTAINS(ARRAY(SELECT VALUE c.value FROM t IN c.tags), 1)"))),
                () -> assertEquals("SELECT * FROM VALUE_FROM_ITEM c WHERE EXISTS(SELECT TOP 1 c[\"VALUE\"] FROM T IN c.TAGS)",
                        where(SCREAMING, ValueFromItem.class, Filters.expr("EXISTS(SELECT TOP 1 c.value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM VALUE_FROM_ITEM c WHERE EXISTS(SELECT DISTINCT c[\"VALUE\"] FROM T IN c.TAGS)",
                        where(SCREAMING, ValueFromItem.class, Filters.expr("EXISTS(SELECT DISTINCT c.value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM VALUE_FROM_ITEM c WHERE EXISTS(SELECT VALUE T FROM T IN c.TAGS)",
                        where(SCREAMING, ValueFromItem.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM VALUE_FROM_ITEM c WHERE EXISTS(SELECT DISTINCT VALUE c[\"VALUE\"] FROM T IN c.TAGS)",
                        where(SCREAMING, ValueFromItem.class, Filters.expr("EXISTS(SELECT DISTINCT VALUE c.value FROM t IN c.tags)"))));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', value = { "(select id from t)", "(select select from t)", "(select id from t order by id)",
            "(select id from t group by id)", "(select by from t)", "(select t.x by from t)", "(select @group by from t)", "(select * from t)",
            "(select ? from t)", "(select top ? id from t)", "(select t.id from t)", "(select @name from t)", "(select t[0] from t)", "(select {id: 1} from t)",
            "(select 'name' from t)", "(select ~~name~~ from t)", "(select COUNT(1) from t)", "(select distinct id from t)", "(select top 3 id from t)",
            "(select top 1 value from t)", "(select value value from t)", "(select value from from t)" })
    void unqualifiedNamesOfRawSubQueryAreSentAsWritten(final String quoted) {
        final String subQuery = quoted.replace("~~", "\"");
        assertEquals("SELECT * FROM allKeywordItem c WHERE c[\"from\"] = 1 AND EXISTS" + subQuery + " AND EXISTS(select value c[\"from\"] from t)",
                where(CAMEL, AllKeywordItem.class, Filters.expr("from = 1 AND EXISTS" + subQuery + " AND EXISTS(select value c.from from t)")));
    }

    @Test
    void subQueryKeywordsAndDeeplyNestedNamesStayAsWrittenWhereSideBySideReadIsDisabled() {
        final String nested = "(SELECT * FROM t WHERE EXISTS".repeat(6) + "(SELECT * FROM t WHERE t.x = 'order')" + ")".repeat(6);
        final String subQuery = "(SELECT * FROM t WHERE EXISTS" + nested + " AND (t.x = order) order BY t.x)";

        assertAll(
                () -> assertEquals("SELECT * FROM valClock c WHERE [c[\"o'clock\"]] = c.tags AND ARRAY_CONTAINS(ARRAY(SELECT value t FROM t IN c.tags), 'a')",
                        where(CAMEL, ValClock.class, Filters.expr("[o'clock] = tags AND ARRAY_CONTAINS(ARRAY(SELECT value t FROM t IN c.tags), 'a')"))),
                () -> assertEquals("SELECT * FROM vk c WHERE [c[\"o'clock\"]] = c.tags AND EXISTS(SELECT value t FROM t IN c.tags WHERE t = value)",
                        where(CAMEL, VK.class, Filters.expr("[o'clock] = tags AND EXISTS(SELECT value t FROM t IN c.tags WHERE t = value)"))),
                () -> assertEquals(
                        "SELECT * FROM vk c WHERE [c[\"o'clock\"]] = c.tags AND EXISTS(SELECT value t FROM t IN c.tags WHERE t = c[\"value\"] AND t > c[\"order\"])",
                        where(CAMEL, VK.class, Filters.expr("[o'clock] = tags AND EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t = c.value AND t > c.order)"))),
                () -> assertEquals("SELECT * FROM vk c WHERE [c[\"o'clock\"]] = c.tags AND EXISTS" + subQuery,
                        where(CAMEL, VK.class, Filters.expr("[o'clock] = tags AND EXISTS" + subQuery))));
    }

    @Test
    void runOfWordsNamedLikeProjectionKeywordIsReadInLinearTime() {
        final String run = "value ".repeat(30_000);
        final Condition condition = Filters.expr("EXISTS(SELECT " + run + "t FROM t IN c.tags)");
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, CAMEL);

        final String text = assertTimeoutPreemptively(Duration.ofSeconds(15), () -> {
            executor.streamItems(condition, K1.class).toList();
            return query.getValue().getQueryText();
        });

        assertTrue(text.equals("SELECT * FROM k1 c WHERE EXISTS(SELECT " + run + "t FROM t IN c.tags)"), () -> text.substring(0, 80));
    }

    // ---- 3. Array literals, subscripts, glued ':', object literals and copied-name mapping ----

    @Test
    void namesInArrayLiteralOfConditionAreMapped() {
        assertAll(
                () -> assertEquals("SELECT * FROM item c WHERE ARRAY_CONTAINS([c.first_name, c.last_name], 'a') AND c.first_name = c.last_name",
                        where(SNAKE, Item.class, Filters.expr("ARRAY_CONTAINS([firstName, lastName], 'a') AND firstName = lastName"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE [NOT -c.BITS > 0] = [true]",
                        where(SCREAMING, Item.class, Filters.expr("[NOT -bits > 0] = [true]"))),
                () -> assertEquals("SELECT * FROM col c WHERE ARRAY_CONTAINS([c.fn, c.lastName], 'a') AND c.tags = [c.lastName] AND c.fn = c.lastName",
                        where(CAMEL, Col.class, Filters.expr("ARRAY_CONTAINS([firstName, lastName], 'a') AND tags = [lastName] AND firstName = lastName"))),
                () -> assertEquals("SELECT * FROM col c WHERE ARRAY_CONTAINS([c.fn, c.last_name], 'a') AND c.tags = [c.last_name] AND c.fn = c.last_name",
                        where(SNAKE, Col.class, Filters.expr("ARRAY_CONTAINS([firstName, lastName], 'a') AND tags = [lastName] AND firstName = lastName"))),
                () -> assertEquals("SELECT * FROM COL c WHERE [c[\"first-name\"], c.fn] = c.TAGS",
                        where(SCREAMING, Col.class, Filters.expr("[dash, firstName] = tags"))),
                () -> assertEquals("SELECT * FROM num c WHERE [c[\"2.5\"]] = [1] AND c[\"2.5\"] > 1.5",
                        where(CAMEL, Num.class, Filters.expr("[score] = [1] AND score > 1.5"))),
                () -> assertEquals("SELECT * FROM item c WHERE [c.first_name, UPPER(c.last_name), c.meta.first_name, null, 'firstName'] = c.tags",
                        where(SNAKE, Item.class, Filters.expr("[c.firstName, UPPER(lastName), meta.firstName, null, 'firstName'] = tags"))),
                () -> assertEquals("SELECT * FROM item c WHERE (c.first_name = @p0) AND ([c.first_name] = c.tags) AND (c.last_name IN (@p1, @p2))",
                        where(SNAKE, Item.class,
                                Filters.and(Filters.eq("firstName", "v"), Filters.expr("[firstName] = tags"), Filters.in("lastName", List.of("a", "b"))))),
                () -> assertEquals("SELECT * FROM notItem c WHERE c.tags = [c[\"not\"] - 1] AND c.bits = c[\"not\"] - 1",
                        where(CAMEL, NotItem.class, Filters.expr("tags = [not - 1] AND bits = not - 1"))));
    }

    @Test
    void namesAndStructuredConditionsAfterNestedArrayLiteralAreMapped() {
        assertAll(
                () -> assertEquals("SELECT * FROM item c WHERE [[c.first_name], [c.last_name]] = c.tags AND c.last_name = 'x'",
                        where(SNAKE, Item.class, Filters.expr("[[firstName], [lastName]] = tags AND lastName = 'x'"))),
                () -> assertEquals("SELECT * FROM COL c WHERE ([[c.LAST_NAME]] = c.TAGS) AND (c.fn = @p0) AND (c.LAST_NAME = 2)",
                        where(SCREAMING, Col.class,
                                Filters.and(Filters.expr("[[lastName]] = tags"), Filters.eq("firstName", 1), Filters.expr("lastName = 2")))),
                () -> assertEquals("SELECT * FROM item c WHERE [c.x, [c.bits, c.first_name], c.last_name] = c.tags AND c.first_name = 1",
                        where(SNAKE, Item.class, Filters.expr("[x, [bits, firstName], lastName] = tags AND firstName = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE [IS_NULL(c.x), NOT IS_NULL(c.first_name)] = [true, IS_NULL(c.last_name)]",
                        where(SNAKE, Item.class, Filters.expr("[x IS NULL, firstName IS NOT NULL] = [true, lastName IS NULL]"))),
                () -> assertEquals("SELECT * FROM item c WHERE ['a]b', c.first_name] = c.tags AND c.last_name = 'foo bar'",
                        where(SNAKE, Item.class, Filters.expr("['a]b', firstName] = tags AND lastName = 'foo bar'"))));

        for (final NamingPolicy policy : List.of(CAMEL, SNAKE, SCREAMING)) {
            final boolean screaming = policy == SCREAMING;
            final String x = screaming ? "c.X" : "c.x";
            final String head = "SELECT * FROM " + (screaming ? "UK" : "uk") + " c WHERE ([[" + x + "]] = " + (screaming ? "c.TAGS" : "c.tags") + ") AND ";

            assertAll(policy.name(),
                    () -> assertEquals(head + "(" + x + " BETWEEN @p0 AND @p1)",
                            where(policy, UK.class, Filters.and(Filters.expr("[[x]] = tags"), Filters.between("x", 1, 2)))),
                    () -> assertEquals(head + "(IS_NULL(" + x + ")) AND (" + (screaming ? "c.ID" : "c.id") + " LIKE @p0)",
                            where(policy, UK.class, Filters.and(Filters.expr("[[x]] = tags"), Filters.isNull("x"), Filters.like("id", "a%")))),
                    () -> assertEquals(head + "(NOT IS_NULL(" + x + "))",
                            where(policy, UK.class, Filters.and(Filters.expr("[[x]] = tags"), Filters.isNotNull("x")))));
        }

        assertEquals("SELECT * FROM ukc c WHERE ([[c.x]] = c.tags) AND ([c[\"o'clock\"]] = c.tags) AND (c.x BETWEEN @p0 AND @p1)",
                where(CAMEL, UKC.class, Filters.and(Filters.expr("[[x]] = tags"), Filters.expr("[o'clock] = tags"), Filters.between("x", 1, 2))));
    }

    @Test
    void arrayLiteralMappingLeavesAccessorsLiteralsAndSubQueriesAlone() {
        assertAll(() -> assertEquals(
                "SELECT * FROM item c WHERE c[\"first name\"] = 1 AND c.meta[\"a\"][\"b\"] = 2 AND c.tags[0] = 'a' AND c.name = 'a[b:c?d' AND [c.first_name] = c.tags",
                where(SNAKE, Item.class,
                        Filters.expr("c[\"first name\"] = 1 AND meta[\"a\"][\"b\"] = 2 AND tags[0] = 'a' AND name = 'a[b:c?d' AND [firstName] = tags"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE c.TAGS[c.X] = c.NAME AND c['y'] = [c.FIRST_NAME]",
                        where(SCREAMING, Item.class, Filters.expr("tags[x] = name AND c['y'] = [firstName]"))),
                () -> assertEquals("SELECT * FROM personWithHomes c WHERE [c.id  , c.flag] = c.tags",
                        where(CAMEL, PersonWithHomes.class, Filters.expr("[id /* homes.city */, flag] = tags"))),
                () -> assertEquals(
                        "SELECT * FROM item c WHERE (c.first_name = @p0) AND (EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE ARRAY_CONTAINS([t.a, firstName],"
                                + " @p1) AND {k: t, lastName: 1} = t)) AND ([c.first_name] = c.tags)",
                        where(SNAKE, Item.class, Filters.and(Filters.eq("firstName", "v"),
                                Filters.exists(Filters.subQuery(
                                        "SELECT VALUE 1 FROM t IN c.tags WHERE ARRAY_CONTAINS([t.a, firstName], ?) AND {k: t, lastName: 1} = t", List.of(1))),
                                Filters.expr("[firstName] = tags")))),
                () -> assertEquals(List.of("v", 1), parameterValues()));
    }

    @Test
    void namesInSelectedArrayLiteralAreMapped() {
        assertAll(
                () -> assertEquals(
                        "SELECT VALUE { \"id\": c.id, \"[firstName, id]\": [c.first_name, c.id], \"[other]\": [c.other],"
                                + " \"ARRAY_LENGTH([firstName, lastName])\": ARRAY_LENGTH([c.first_name, c.last_name]) } FROM item c",
                        select(SNAKE, Item.class, "id", "[firstName, id]", "[other]", "ARRAY_LENGTH([firstName, lastName])")),
                () -> assertEquals(
                        "SELECT VALUE { \"[firstName, id]\": [c.FIRST_NAME, c.ID], \"[other]\": [c.OTHER], \"UPPER(other)\": UPPER(c.OTHER) } FROM ITEM c",
                        select(SCREAMING, Item.class, "[firstName, id]", "[other]", "UPPER(other)")),
                () -> assertEquals(
                        "SELECT VALUE { \"id\": c.id, \"ARRAY_LENGTH([firstName, lastName])\": ARRAY_LENGTH([c.fn, c.lastName]), \"[lastName]\": [c.lastName],"
                                + " \"firstName\": c.fn } FROM col c",
                        select(CAMEL, Col.class, "id", "ARRAY_LENGTH([firstName, lastName])", "[lastName]", "firstName")),
                () -> assertEquals("SELECT VALUE { \"[score]\": [c[\"2.5\"]], \"[firstName, score]\": [c.first_name, c[\"2.5\"]] } FROM num c",
                        select(SNAKE, Num.class, "[score]", "[firstName, score]")),
                () -> assertEquals(
                        "SELECT VALUE { \"[firstName]\": [c.first_name], \"[lastName,  id]\": [c.last_name,  c.id], \"[\\\"a\\\", firstName]\": [\"a\", c.first_name] } FROM item c",
                        select(SNAKE, Item.class, " [firstName] ", "[lastName,  id]", "[\"a\", firstName]")),
                () -> assertEquals("SELECT VALUE { \"[1, 2]\": [1, 2], \"[first_name]\": [c.first_name] } FROM item c",
                        select(SNAKE, Item.class, "[1, 2]", "[first_name]")),
                () -> assertEquals("Unexpected generated projection: [firstName]",
                        assertThrows(IllegalStateException.class,
                                () -> new CosmosContainerExecutor(container, SNAKE).streamItems(List.of("[firstName], lastName"), null, Item.class))
                                        .getMessage()),
                () -> assertEquals("Unexpected generated projection: [firstName] ",
                        assertThrows(IllegalStateException.class,
                                () -> new CosmosContainerExecutor(container, SNAKE).streamItems(List.of("[firstName] , [lastName]", "id"), null, Item.class))
                                        .getMessage()),
                () -> assertEquals("Unexpected generated projection: [firstName] AS x", assertThrows(IllegalStateException.class,
                        () -> new CosmosContainerExecutor(container, SNAKE).streamItems(List.of("[firstName] AS x"), null, Item.class)).getMessage()));
    }

    @Test
    void namesInArrayLiteralAreMappedNextToColumnNameHoldingQuote() {
        assertAll(() -> assertEquals(
                "SELECT VALUE { \"oclock\": c[\"o'clock\"], \"oclock = 'x' OR [fn, oclock] = id\": c[\"o'clock\"] = 'x' OR [c[\"first-name\"], c[\"o'clock\"]] = c.id } FROM c WHERE (c[\"o'clock\"] = @p0) AND ([c[\"first-name x\"], c.id] = [c[\"o'clock\"]])",
                queryText(CAMEL, DashItem.class, List.of("oclock", "oclock = 'x' OR [fn, oclock] = id"),
                        Filters.and(Filters.eq("oclock", 1), Filters.expr("[fnx, id] = [oclock]")))),
                () -> assertEquals("SELECT * FROM c WHERE c[\"o'clock\"] = 'it''s' AND {a:c[\"first-name\"], oclock: 1} = c.ID",
                        where(SCREAMING, DashItem.class, Filters.expr("oclock = 'it''s' AND {a:fn, oclock: 1} = id"))),
                () -> assertEquals(
                        "SELECT VALUE { \"id\": c.ID, \"[fn, id]\": [c[\"first-name\"], c.ID] } FROM c WHERE [c[\"first-name x\"]] = [c.ID] AND (c.ID = 'a' ? 1:c[\"first-name\"]) = 1",
                        queryText(SCREAMING, DashItem.class, List.of("id", "[fn, id]"), Filters.expr("[fnx] = [id] AND (id = 'a' ? 1:fn) = 1"))));
    }

    @Test
    void namesInSubscriptsCopiedByBuilderAreMapped() throws Exception {
        assertAll(() -> assertEquals("SELECT * FROM q c WHERE c.tags[c.foo_bar  ] = 1", where(SNAKE, Q.class, Filters.expr("tags[fooBar /* c */] = 1"))),
                () -> assertEquals("SELECT * FROM Q c WHERE c.TAGS[c.FOO_BAR  \n] = 1", where(SCREAMING, Q.class, Filters.expr("tags[fooBar -- c\n] = 1"))),
                () -> assertEquals("SELECT * FROM q c WHERE c[\"café\"][c.foo_bar] = 1", where(SNAKE, Q.class, Filters.expr("café[fooBar] = 1"))),
                () -> assertEquals("SELECT * FROM q c WHERE c[\"a­\"][c.foo_bar] = 1", where(SNAKE, Q.class, Filters.expr("a­[fooBar] = 1"))),
                () -> assertEquals("SELECT * FROM q c WHERE " + "c.meta[".repeat(9) + "c.foo_bar" + "]".repeat(9) + " = 1",
                        where(SNAKE, Q.class, Filters.expr("meta[".repeat(9) + "fooBar" + "]".repeat(9) + " = 1"))),
                () -> assertEquals("SELECT * FROM q c WHERE c.tags[c.foo_bar = 1", where(SNAKE, Q.class, Filters.expr("tags[fooBar = 1"))),
                () -> assertEquals("SELECT VALUE { \"id\": c.id, \"café[fooBar]\": c[\"café\"][c.foo_bar] } FROM q c",
                        select(SNAKE, Q.class, "id", "café[fooBar]")),
                () -> assertEquals("SELECT * FROM q c WHERE c.tags[c.foo_bar] = 1", where(SNAKE, Q.class, Filters.expr("tags[fooBar] = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE c[\"ñ\"][c.first_name] = 1", where(SNAKE, Item.class, Filters.expr("ñ[firstName] = 1"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE c.TAGS[c.X] = 1 AND c[\"Ñ\"][c.FIRST_NAME] = 1",
                        where(SCREAMING, Item.class, Filters.expr("tags[x] = 1 AND ñ[firstName] = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE 1a[c.first_name] = 1", where(SNAKE, Item.class, Filters.expr("1a[firstName] = 1"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE 1a[c.FIRST_NAME] = 1", where(SCREAMING, Item.class, Filters.expr("1a[firstName] = 1"))));

        final Method end = CosmosContainerExecutor.class.getDeclaredMethod("sqlSubscriptEnd", String.class, int.class);
        end.setAccessible(true);
        for (final String inner : List.of("'it''s ]'", "\"a\\\"]b\"", "a['key']", "`a]b`", "i /* ] */", "i -- ]\r\n", "i -- ]\n")) {
            final String text = "a[" + inner + "].name";
            assertEquals(text.lastIndexOf(']'), end.invoke(null, text, 2), text);
        }
        for (final String text : List.of("a['open]", "a[\"a\"\"", "a[i /* ]", "a[i -- ]", "a[b[0]", "a[-", "a[/")) {
            assertEquals(text.length(), end.invoke(null, text, 2), text);
        }
    }

    @Test
    void nonAsciiUnicodeIdentifiersAreMappedAndKeysRestored() throws Exception {
        assertAll(() -> assertEquals("SELECT * FROM ITEM c WHERE {ñ: 1, b: 2} = c.META", where(SCREAMING, Item.class, Filters.expr("{ñ: 1, b: 2} = meta"))),
                () -> assertEquals("SELECT * FROM item c WHERE {ñ: 1, b: 2} = c.meta", where(SNAKE, Item.class, Filters.expr("{ñ: 1, b: 2} = meta"))),
                () -> assertEquals("SELECT * FROM item c WHERE [c[\"über_name\"]] = c.tags", where(SNAKE, Item.class, Filters.expr("[überName] = tags"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE [c[\"ÜBER_NAME\"]] = c.TAGS", where(SCREAMING, Item.class, Filters.expr("[überName] = tags"))),
                () -> assertEquals("SELECT * FROM item c WHERE (c.flag ? 1:c[\"über_name\"]) = 1",
                        where(SNAKE, Item.class, Filters.expr("(flag ? 1:überName) = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE {a:c[\"über_name\"]} = c.meta", where(SNAKE, Item.class, Filters.expr("{a:überName} = meta"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE c[\"Ñ\"] = 1 AND [c.FIRST_NAME] = c.TAGS",
                        where(SCREAMING, Item.class, Filters.expr("ñ = 1 AND [firstName] = tags"))),
                () -> {
                    final IllegalArgumentException error = QueryBuilderLeakAssertions.assertRejectedWithoutBuilderLeak(
                            IllegalArgumentException.class, () -> new CosmosContainerExecutor(container, SCREAMING)
                                    .streamItems(Filters.expr("ñ = 1 AND ['a]b'] = tags AND name = 'foo bar'"), Item.class),
                            "changed literal rejection after non-ASCII identifier must release SQL builders");
                    assertTrue(error.getMessage().contains("the string literal 'foo bar': the SQL builder changed it to 'FOO bar'"), error::getMessage);
                });

        final Method check = CosmosContainerExecutor.class.getDeclaredMethod("checkNoCosmosNameLeftAsWritten", String.class, String.class, Class.class,
                ImmutableMap.class, NamingPolicy.class, List.class);
        check.setAccessible(true);
        final ImmutableMap<String, ?> snakeMap = QueryUtil.propToColumnInfoMap(Item.class, SNAKE);
        final InvocationTargetException thrown = assertThrows(InvocationTargetException.class,
                () -> check.invoke(null, "SELECT * FROM item c WHERE [überName] = c.tags", null, Item.class, snakeMap, SNAKE, null));
        assertTrue(thrown.getCause().getMessage().startsWith("Cannot map 'überName' in '[überName]'"), () -> thrown.getCause().getMessage());
    }

    @Test
    void dottedMemberAfterClosingDelimiterInsideArrayLiteralOrCopiedTailIsMapped() throws Exception {
        assertAll(
                () -> assertEquals("SELECT * FROM item c WHERE [[1]] = c.matrix AND c.tags[0].first_name = 'y'",
                        where(SNAKE, Item.class, Filters.expr("[[1]] = matrix AND tags[0].firstName = 'y'"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE [[1]] = c.MATRIX AND c.TAGS[0].FIRST_NAME = 'y'",
                        where(SCREAMING, Item.class, Filters.expr("[[1]] = matrix AND tags[0].firstName = 'y'"))),
                () -> assertEquals("SELECT * FROM item c WHERE [fn(c.x).first_name] = ['y']",
                        where(SNAKE, Item.class, Filters.expr("[fn(x).firstName] = ['y']"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE [fn(c.X).FIRST_NAME] = ['y']",
                        where(SCREAMING, Item.class, Filters.expr("[fn(x).firstName] = ['y']"))),
                () -> assertEquals("SELECT * FROM item c WHERE [{a: 1}.firstName] = ['y']",
                        where(SNAKE, Item.class, Filters.expr("[{a: 1}.firstName] = ['y']"))),
                () -> assertEquals("SELECT * FROM item c WHERE {a: 1}.firstName = 'y'", where(SNAKE, Item.class, Filters.expr("{a: 1}.firstName = 'y'"))),
                () -> assertEquals("SELECT * FROM item c WHERE [[1]] = c.matrix AND (c.x).first_name = 'y'",
                        where(SNAKE, Item.class, Filters.expr("[[1]] = matrix AND (x).firstName = 'y'"))),
                () -> assertEquals("SELECT VALUE { \"[fn(x).firstName]\": [fn(c.x).first_name] } FROM item c", select(SNAKE, Item.class, "[fn(x).firstName]")),
                () -> assertEquals("SELECT * FROM ITEM c WHERE [1.e5, fn(c.X).upper(c.Y)] = c.TAGS",
                        where(SCREAMING, Item.class, Filters.expr("[1.e5, fn(x).upper(y)] = tags"))));

        final Method check = CosmosContainerExecutor.class.getDeclaredMethod("checkNoCosmosNameLeftAsWritten", String.class, String.class, Class.class,
                ImmutableMap.class, NamingPolicy.class, List.class);
        check.setAccessible(true);
        final ImmutableMap<String, ?> snakeMap = QueryUtil.propToColumnInfoMap(Item.class, SNAKE);

        assertAll(
                () -> assertTrue(assertThrows(InvocationTargetException.class,
                        () -> check.invoke(null, "SELECT * FROM item c WHERE [fn(c.x).firstName] = ['y']", null, Item.class, snakeMap, SNAKE, null)).getCause()
                                .getMessage()
                                .startsWith("Cannot map 'firstName' in '[fn(c.x).firstName]'")),
                () -> assertTrue(assertThrows(InvocationTargetException.class,
                        () -> check.invoke(null, "SELECT * FROM item c WHERE [[1]] = c.matrix AND c.tags[0].firstName = 'y'", null, Item.class, snakeMap, SNAKE,
                                null)).getCause().getMessage().startsWith("Cannot map 'firstName' in '[[1]] = c.matrix AND c.tags[0].firstName'")),
                () -> check.invoke(null, "SELECT * FROM item c WHERE [fn(c.x).first_name] = ['y']", null, Item.class, snakeMap, SNAKE, null), () -> check
                        .invoke(null, "SELECT * FROM item c WHERE [[1]] = c.matrix AND c.tags[0].first_name = 'y'", null, Item.class, snakeMap, SNAKE, null));
    }

    @Test
    void nameGluedToColonIsMapped() {
        assertAll(
                () -> assertEquals("SELECT * FROM col c WHERE (c.id = 'a' ? c.lastName:c.fn) = 'x'",
                        where(CAMEL, Col.class, Filters.expr("(id = 'a' ? lastName:firstName) = 'x'"))),
                () -> assertEquals("SELECT * FROM col c WHERE (c.id = 'a' ? c.last_name:c.fn) = 'x'",
                        where(SNAKE, Col.class, Filters.expr("(id = 'a' ? lastName:firstName) = 'x'"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE (c.FLAG?c.X:c.FIRST_NAME) = 1",
                        where(SCREAMING, Item.class, Filters.expr("(flag?x:firstName) = 1"))),
                () -> assertEquals("SELECT * FROM num c WHERE (c.id = 'a' ? 1:c[\"2.5\"]) = 1 AND {a:c[\"2.5\"]} = {a: 1}",
                        where(CAMEL, Num.class, Filters.expr("(id = 'a' ? 1:score) = 1 AND {a:score} = {a: 1}"))),
                () -> assertEquals(
                        "SELECT VALUE { \"id\": c.id, \"id = 'a' ? lastName:firstName\": c.id = 'a' ? c.last_name:c.fn,"
                                + " \"id = 'a' ? lastName : firstName\": c.id = 'a' ? c.last_name : c.fn } FROM col c",
                        select(SNAKE, Col.class, "id", "id = 'a' ? lastName:firstName", "id = 'a' ? lastName : firstName")),
                () -> assertEquals("SELECT VALUE { \"flag?x:firstName\": c.FLAG?c.X:c.FIRST_NAME } FROM ITEM c",
                        select(SCREAMING, Item.class, "flag?x:firstName")),
                () -> assertEquals("SELECT * FROM item c WHERE (c.id = @p0) AND ((c.flag ? 'a:b':c.first_name) = 'x')",
                        where(SNAKE, Item.class, Filters.and(Filters.eq("id", "v"), Filters.expr("(flag ? 'a:b':firstName) = 'x'")))),
                () -> assertEquals(List.of("v"), parameterValues()));
    }

    @Test
    void objectLiteralKeysAreSentAsWrittenAndNotQualified() {
        assertAll(
                () -> assertEquals("SELECT * FROM keyItem c WHERE {a: c.name, b: c.id, flag: 1} = c.meta",
                        where(CAMEL, KeyItem.class, Filters.expr("{a: name, b: id, flag: 1} = meta"))),
                () -> assertEquals(
                        "SELECT VALUE { \"{a: name, b: id}\": {a: c.name, b: c.id}, \"{ a: 1, b : 2 }\": { a: 1, b : 2 },"
                                + " \"{k: flag ? a : b, b: 1}\": {k: c.flag ? c.a : c.b, b: 1} } FROM keyItem c",
                        select(CAMEL, KeyItem.class, "{a: name, b: id}", "{ a: 1, b : 2 }", "{k: flag ? a : b, b: 1}")),
                () -> assertEquals("SELECT VALUE { \"{a: name, b: id}\": {a: c.NAME, b: c.ID} } FROM KEY_ITEM c",
                        select(SCREAMING, KeyItem.class, "{a: name, b: id}")),
                () -> assertEquals("SELECT * FROM key_item c WHERE {a: 1, firstName: c.name} = c.meta",
                        where(SNAKE, KeyItem.class, Filters.expr("{a: 1, firstName: name} = meta"))),
                () -> assertEquals("SELECT * FROM keyItem c WHERE IIF(c.flag, c.a, c.b) = [c.a, c.b] AND (c.flag ? c.a : c.b) = 1",
                        where(CAMEL, KeyItem.class, Filters.expr("IIF(flag, a, b) = [a, b] AND (flag ? a : b) = 1"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE {a: c.NAME, b: c.X} = {a: 1, b: 2}",
                        where(SCREAMING, Item.class, Filters.expr("{a: name, b: x} = {a: 1, b: 2}"))),
                () -> assertEquals("SELECT VALUE { \"{a: name, b: x}\": {a: c.NAME, b: c.X}, \"{a: 1, bB: 2}\": {a: 1, bB: 2} } FROM ITEM c",
                        select(SCREAMING, Item.class, "{a: name, b: x}", "{a: 1, bB: 2}")),
                () -> assertEquals(
                        "SELECT * FROM item c WHERE {a: {b: c.name, firstName: c.x}, \"c\": c.id, 'e': [c.last_name, {f: c.first_name, lastName: 1}]} = c.meta",
                        where(SNAKE, Item.class, Filters.expr("{a: {b: name, firstName: x}, \"c\": id, 'e': [lastName, {f: firstName, lastName: 1}]} = meta"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE {a: {b: c.NAME, firstName: c.X}, \"c\": c.ID} = c.META",
                        where(SCREAMING, Item.class, Filters.expr("{a: {b: name, firstName: x}, \"c\": id} = meta"))),
                () -> assertEquals("SELECT * FROM col c WHERE { firstName: 1, lastName: c.fn, a : c.last_name } = c.tags",
                        where(SNAKE, Col.class, Filters.expr("{ firstName: 1, lastName: firstName, a : lastName } = tags"))),
                () -> assertEquals("SELECT * FROM COL c WHERE { firstName: 1, lastName: c.fn, a : c.LAST_NAME } = c.TAGS",
                        where(SCREAMING, Col.class, Filters.expr("{ firstName: 1, lastName: firstName, a : lastName } = tags"))),
                () -> assertEquals("SELECT VALUE { \"{b: firstName, firstName: 1}\": {b: c.fn, firstName: 1} } FROM col c",
                        select(SNAKE, Col.class, "{b: firstName, firstName: 1}")),
                () -> assertEquals("SELECT * FROM col c WHERE {a: c.id = 'a' ? c.fn : c.last_name, lastName: c.id = 'a' ? 1:c.fn} = c.tags",
                        where(SNAKE, Col.class, Filters.expr("{a: id = 'a' ? firstName : lastName, lastName: id = 'a' ? 1:firstName} = tags"))));
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "CAMEL_CASE", "SNAKE_CASE", "SCREAMING_SNAKE_CASE" })
    void objectLiteralMembersKeepSpellingOfKeysUnderEveryNamingPolicy(final NamingPolicy policy) {
        final String id = policy.convert("id");
        final String name = policy.convert("firstName");
        final String profile = policy.convert("profile");
        final Map<String, String> expected = new LinkedHashMap<>();
        for (final String dot : List.of(".", " .", ". ", " . ")) {
            expected.put("{\"order\": id}" + dot + "order = 1", "{\"order\": c." + id + "}[\"order\"] = 1");
            expected.put("{\"firstName\": id}" + dot + "firstName = 1", "{\"firstName\": c." + id + "}" + dot + "firstName = 1");
            expected.put("{\"a\": {\"firstName\": id}}" + dot + "a" + dot + "firstName = 1",
                    "{\"a\": {\"firstName\": c." + id + "}}" + dot + "a" + dot + "firstName = 1");
            expected.put("[{\"firstName\": id}" + dot + "firstName] = [firstName]", "[{\"firstName\": c." + id + "}" + dot + "firstName] = [c." + name + "]");
            // a nested literal in parentheses is the same object
            expected.put("{\"a\": ({\"firstName\": id})}" + dot + "a" + dot + "firstName = 1",
                    "{\"a\": ({\"firstName\": c." + id + "})}" + dot + "a" + dot + "firstName = 1");
            expected.put("{\"a\": (({\"firstName\": {\"lastName\": id}} )), \"b\": 1}" + dot + "a" + dot + "firstName" + dot + "lastName = 1",
                    "{\"a\": (({\"firstName\": {\"lastName\": c." + id + "}} )), \"b\": 1}" + dot + "a" + dot + "firstName" + dot + "lastName = 1");
            // any other value in parentheses, or a member of a literal, is no literal whose keys the path names
            expected.put("{\"a\": (profile)}" + dot + "a" + dot + "firstName = 1", "{\"a\": (c." + profile + ")}" + dot + "a" + dot + name + " = 1");
            expected.put("{\"a\": ({\"b\": profile}.b)}" + dot + "a" + dot + "firstName = 1",
                    "{\"a\": ({\"b\": c." + profile + "}.b)}" + dot + "a" + dot + name + " = 1");
            expected.put("{\"a\": {\"b\": profile}.b}" + dot + "a" + dot + "firstName = 1",
                    "{\"a\": {\"b\": c." + profile + "}.b}" + dot + "a" + dot + name + " = 1");
            expected.put("{\"a\": (profile ?? {\"firstName\": id})}" + dot + "a" + dot + "firstName = 1",
                    "{\"a\": (c." + profile + " ?? {\"firstName\": c." + id + "})}" + dot + "a" + dot + name + " = 1");
        }
        expected.put("{\"firstName\": id}\n.\nfirstName = 1", "{\"firstName\": c." + id + "} . firstName = 1");
        expected.put("{\"a\": [id]} . a[0] . firstName = 1", "{\"a\": [c." + id + "]} . a[0] . " + name + " = 1");
        expected.put("{\"firstName\": id} . firstName = firstName", "{\"firstName\": c." + id + "} . firstName = c." + name);
        expected.put("id = 1 ? {\"firstName\": 1} . firstName : firstName", "c." + id + " = 1 ? {\"firstName\": 1} . firstName : c." + name);
        expected.put("firstName . firstName = 1", "c." + name + " . " + name + " = 1");
        expected.put("id = '}' AND firstName . firstName = 1", "c." + id + " = '}' AND c." + name + " . " + name + " = 1");
        expected.forEach((input, output) -> {
            final String actual = where(policy, ScopeItem.class, Filters.expr(input));
            assertTrue(actual.endsWith(" WHERE " + output), () -> input + " => " + actual);
        });
    }

    @Test
    void consecutiveReservedMembersAreEscapedInConditionsAndSelections() {
        final String literal = "{\"order\": {\"order\": id}}";
        final String expected = "{\"order\": {\"order\": c.id}}[\"order\"][\"order\"]";
        for (final String dot : List.of(".", " .", ". ", " . ")) {
            final String path = literal + dot + "order . order";
            final String actual = where(CAMEL, ScopeItem.class, Filters.expr(path + " = 1"));
            assertTrue(actual.endsWith(" WHERE " + expected + " = 1"), actual);
            final String array = where(CAMEL, ScopeItem.class, Filters.expr("[" + path + "] = [1]"));
            assertTrue(array.endsWith(" WHERE [" + expected + "] = [1]"), array);
            final String selection = select(CAMEL, ScopeItem.class, path);
            assertTrue(selection.contains(expected), selection);
        }
    }

    @ParameterizedTest
    @EnumSource(value = NamingPolicy.class, names = { "CAMEL_CASE", "SNAKE_CASE", "SCREAMING_SNAKE_CASE" })
    void membersOfPropertySelectedFromObjectLiteralFollowNamingPolicy(final NamingPolicy policy) {
        final String profile = "c." + policy.convert("profile");
        final String name = policy.convert("firstName");
        for (final String dot : List.of(".", " .", ". ", " . ")) {
            final String input = "{\"p\": profile}" + dot + "p" + dot + "firstName";
            final String expected = "{\"p\": " + profile + "}" + dot + "p" + dot + name;
            final String actual = where(policy, ScopeItem.class, Filters.expr(input + " = profile . firstName"));
            assertTrue(actual.endsWith(" WHERE " + expected + " = " + profile + " . " + name), actual);
            final String selection = select(policy, ScopeItem.class, input);
            assertTrue(selection.contains(expected), selection);
        }

        final String nested = "{other: ['}', {p: {firstName: id}}], a: {'p': profile}}.a.p . firstName";
        final String result = where(policy, ScopeItem.class, Filters.expr(nested + " = 1"));
        assertTrue(result.endsWith("'p': " + profile + "}}.a.p . " + name + " = 1"), result);
    }

    @Test
    void objectLiteralPathWalkSkipsSiblingStringsCallsTokensAndStopsAtMissingOrMalformedKeys() throws Exception {
        // Sibling values of every shape (strings with single/double quotes, calls, arrays, objects, plain numbers/tokens)
        assertAll(() -> assertEquals(
                "SELECT * FROM scope_item c WHERE {\"s\": \"a,b\", 'q': 'c,d', f: fn(1, 2), arr: [1, 2], obj: {k: 1}, n: 123, a: {\"b\": c.profile}}.a.b.first_name = 1",
                where(SNAKE, ScopeItem.class,
                        Filters.expr("{\"s\": \"a,b\", 'q': 'c,d', f: fn(1, 2), arr: [1, 2], obj: {k: 1}, n: 123, a: {\"b\": profile}}.a.b.firstName = 1"))),
                // Key not found in object literal stops literal-key tracking so subsequent segment follows naming policy
                () -> assertEquals("SELECT * FROM scope_item c WHERE {\"x\": 1, \"y\": 2}.missing.first_name = 1",
                        where(SNAKE, ScopeItem.class, Filters.expr("{\"x\": 1, \"y\": 2}.missing.firstName = 1"))),
                // Trailing dot before non-name (e.g., numeric or end-of-expression) stops key walk
                () -> assertEquals("SELECT * FROM scope_item c WHERE {\"a\": 1}.1 = 1", where(SNAKE, ScopeItem.class, Filters.expr("{\"a\": 1}.1 = 1"))),
                // Object literal path with trailing-dot member spelling inside space-separated chain
                () -> assertEquals("SELECT * FROM scope_item c WHERE {\"a\": {\"b\": c.profile}} . a. b.first_name = 1",
                        where(SNAKE, ScopeItem.class, Filters.expr("{\"a\": {\"b\": profile}} . a. b.firstName = 1"))),
                // Same-length mismatch vs different-length mismatch in sibling keys
                () -> assertEquals("SELECT * FROM scope_item c WHERE {\"ab\": 1, \"z\": 2, \"a\": {\"b\": c.profile}}.a.b.first_name = 1",
                        where(SNAKE, ScopeItem.class, Filters.expr("{\"ab\": 1, \"z\": 2, \"a\": {\"b\": profile}}.a.b.firstName = 1"))),
                // Non-object value at matched key stops literal key walk
                () -> assertEquals("SELECT * FROM scope_item c WHERE {\"a\": 42}.a.first_name = 1",
                        where(SNAKE, ScopeItem.class, Filters.expr("{\"a\": 42}.a.firstName = 1"))),
                // Empty object literal and trailing comma before '}'
                () -> assertEquals("SELECT * FROM scope_item c WHERE {}.a.first_name = 1", where(SNAKE, ScopeItem.class, Filters.expr("{}.a.firstName = 1"))));

        // Direct boundary checks for cosmosLiteralKeyEnd and nestedCosmosObject on degenerate/malformed inputs
        final Method keyEnd = method(CosmosContainerExecutor.class, "cosmosLiteralKeyEnd", String.class, int.class, int.class, int.class);
        final Method nestedObj = method(CosmosContainerExecutor.class, "nestedCosmosObject", String.class, int.class, int.class, int.class, int.class);

        final String trailingDot = "{\"a\": 1}.";
        assertEquals(trailingDot.indexOf('}') + 1, keyEnd.invoke(null, trailingDot, 0, trailingDot.indexOf('}'), trailingDot.length()));
        final String nonNameAfterDot = "{\"a\": 1}.1";
        assertEquals(nonNameAfterDot.indexOf('}') + 1, keyEnd.invoke(null, nonNameAfterDot, 0, nonNameAfterDot.indexOf('}'), nonNameAfterDot.length()));
        final String singleKeyAtEnd = "{\"a\": 1}.a";
        assertEquals(singleKeyAtEnd.length(), keyEnd.invoke(null, singleKeyAtEnd, 0, singleKeyAtEnd.indexOf('}'), singleKeyAtEnd.length()));

        // Malformed object literals: missing colon (at closing and before comma), empty value at closing, unclosed delimiters, unterminated string
        final String missingColonAtClose = "{a}.b.c";
        assertEquals(-1, nestedObj.invoke(null, missingColonAtClose, 0, missingColonAtClose.indexOf('}'), 4, 5));
        final String missingColonBeforeComma = "{a, b: {c: 1}}.b.c";
        assertEquals(-1, nestedObj.invoke(null, missingColonBeforeComma, 0, missingColonBeforeComma.lastIndexOf('}'), 15, 16));
        final String emptyValueAtClose = "{a: }.a.b";
        assertEquals(-1, nestedObj.invoke(null, emptyValueAtClose, 0, emptyValueAtClose.indexOf('}'), 6, 7));
        final String unclosedParen = "{x: (1, a: {b: 1}}.a.b";
        assertEquals(-1, nestedObj.invoke(null, unclosedParen, 0, unclosedParen.lastIndexOf('}'), 19, 20));
        final String unclosedBracket = "{x: [1, a: {b: 1}}.a.b";
        assertEquals(-1, nestedObj.invoke(null, unclosedBracket, 0, unclosedBracket.lastIndexOf('}'), 19, 20));
        final String unclosedBrace = "{x: {1, a: {b: 1}}.a.b";
        assertEquals(-1, nestedObj.invoke(null, unclosedBrace, 0, unclosedBrace.length(), 19, 20));
        final String unterminatedSiblingString = "{x: \"abc}.a.b";
        assertEquals(-1, nestedObj.invoke(null, unterminatedSiblingString, 0, unterminatedSiblingString.indexOf('}'), 10, 11));
        final String trailingCommaBeforeClose = "{x: 1, }.a.b";
        assertEquals(-1, nestedObj.invoke(null, trailingCommaBeforeClose, 0, trailingCommaBeforeClose.indexOf('}') + 1, 9, 10));
        final String siblingEndsAtClosingBrace = "{x: 1}.a.b";
        assertEquals(-1, nestedObj.invoke(null, siblingEndsAtClosingBrace, 0, siblingEndsAtClosingBrace.indexOf('}') + 1, 7, 8));
    }

    @Test
    void upperCaseKeywordAndClauseKeywordColumnsInArrayLiteral() {
        assertAll(
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE [NOT IS_NULL(c.X)] = c.TAGS",
                        where(SCREAMING, KeywordItem.class, Filters.expr("[x IS NOT NULL] = tags"))),
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE [c.X NOT IN (1, 2), NOT c.FLAG, c.X > 1 AND NOT c.FLAG] = c.TAGS",
                        where(SCREAMING, KeywordItem.class, Filters.expr("[x NOT IN (1, 2), NOT flag, x > 1 AND NOT flag] = tags"))),
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE (c.FLAG ? 1:NOT c.FLAG) = 1",
                        where(SCREAMING, KeywordItem.class, Filters.expr("(flag ? 1:NOT flag) = 1"))),
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE [c[\"NOT\"] - 1, c[\"IN\"], c[\"AS\"]] = c.TAGS",
                        where(SCREAMING, KeywordItem.class, Filters.expr("[not - 1, in, as] = tags"))),
                () -> assertEquals("SELECT * FROM keyword_item c WHERE [c[\"not\"] - 1, c[\"in\"], c[\"as\"], NOT c.flag] = c.tags",
                        where(SNAKE, KeywordItem.class, Filters.expr("[not - 1, in, as, NOT flag] = tags"))),
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE NOT IS_NULL(c.X)", where(SCREAMING, KeywordItem.class, Filters.expr("x IS NOT NULL"))),
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE c[\"NOT\"] - 1 = 0", where(SCREAMING, KeywordItem.class, Filters.expr("not - 1 = 0"))),
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE (NOT IS_NULL(c.X)) AND (NOT (c.FLAG = @p0)) AND ([NOT IS_NULL(c.X)] = c.TAGS)",
                        where(SCREAMING, KeywordItem.class,
                                Filters.and(Filters.isNotNull("x"), Filters.not(Filters.eq("flag", true)), Filters.expr("[x IS NOT NULL] = tags")))));

        for (final NamingPolicy policy : List.of(CAMEL, SNAKE, SCREAMING)) {
            final String table = policy == CAMEL ? "kwCol" : policy == SNAKE ? "kw_col" : "KW_COL";
            final String tags = policy == SCREAMING ? "c.TAGS" : "c.tags";
            final String flag = policy == SCREAMING ? "c.FLAG" : "c.flag";
            final String x = policy == SCREAMING ? "c.X" : "c.x";

            assertAll(policy.name(),
                    () -> assertEquals(
                            "SELECT * FROM " + table + " c WHERE [c[\"VALUE\"], c[\"ORDER\"], c[\"TOP\"]] = " + tags
                                    + " AND c[\"VALUE\"] = 1 AND c[\"ORDER\"] = 2 AND c[\"TOP\"] = 3",
                            where(policy, KwCol.class, Filters.expr("[VALUE, ORDER, TOP] = tags AND VALUE = 1 AND ORDER = 2 AND TOP = 3"))),
                    () -> assertEquals("SELECT * FROM " + table + " c WHERE (" + flag + " ? 1:c[\"VALUE\"]) = 1 AND [[1]] = " + tags + " AND c[\"VALUE\"] = 1",
                            where(policy, KwCol.class, Filters.expr("(flag ? 1:VALUE) = 1 AND [[1]] = tags AND VALUE = 1"))),
                    () -> assertEquals("SELECT VALUE { \"[VALUE, ORDER]\": [c[\"VALUE\"], c[\"ORDER\"]], \"VALUE\": c[\"VALUE\"] } FROM " + table + " c",
                            select(policy, KwCol.class, "[VALUE, ORDER]", "VALUE")),
                    () -> assertEquals(
                            "SELECT * FROM " + table + " c WHERE [NOT IS_NULL(" + x + "), " + x + " NOT IN (1, 2), " + x + " > 1 AND NOT " + flag + ", " + x
                                    + " BETWEEN 1 AND 2, " + (policy == SCREAMING ? "c.NAME LIKE 'a!%' ESCAPE" : "c.name LIKE 'a!%' escape")
                                    + " '!', c[\"ESCAPE\"], true, null] = " + tags,
                            where(policy, KwCol.class, Filters.expr("[x IS NOT NULL, x NOT IN (1, 2), x > 1 AND NOT flag, x BETWEEN 1 AND 2,"
                                    + " name LIKE 'a!%' ESCAPE '!', ESCAPE, TRUE, NULL] = tags"))));

            final String qkwTable = policy == CAMEL ? "qKw" : policy == SCREAMING ? "Q_KW" : "q_kw";
            assertEquals("SELECT * FROM " + qkwTable + " c WHERE [c[\"o'clock\"], c[\"ORDER\"]] = " + tags,
                    where(policy, QKw.class, Filters.expr("[o'clock, ORDER] = tags")), policy.name());
        }

        assertAll(
                () -> assertEquals("SELECT * FROM Q_KW c WHERE [c[\"o'clock\"]] = c.TAGS AND [c[\"VALUE\"]] = [1]",
                        where(SCREAMING, QKw.class, Filters.expr("[o'clock] = tags AND [VALUE] = [1]"))),
                () -> assertEquals("SELECT * FROM Q_KW c WHERE [c[\"o'clock\"]] = c.TAGS AND (c.FLAG ? 1:c[\"VALUE\"]) = 1",
                        where(SCREAMING, QKw.class, Filters.expr("[o'clock] = tags AND (flag ? 1:VALUE) = 1"))));
    }

    @Test
    void subQueryIsReadPastBracketAccessorColumnsAndComments() {
        for (final NamingPolicy policy : List.of(CAMEL, SNAKE, SCREAMING)) {
            final boolean screaming = policy == SCREAMING;
            final String tags = screaming ? "c.TAGS" : "c.tags";
            final String sub = screaming ? "SELECT VALUE T FROM T IN c.TAGS" : "SELECT value t FROM t IN c.tags";
            final String brkCol = policy == CAMEL ? "brkCol" : screaming ? "BRK_COL" : "brk_col";
            final String kwCol = policy == CAMEL ? "kwCol" : screaming ? "KW_COL" : "kw_col";
            final String geoCondition = "[x] = tags AND EXISTS(SELECT VALUE t FROM t IN c.tags WHERE c.geo[\"k\"] = 'x')";
            final String geoRendered = "[" + (screaming ? "c.X" : "c.x") + "] = " + tags + " AND EXISTS(" + sub + " WHERE c[\"geo.city\"][\"k\"] = 'x')";

            assertAll(policy.name(),
                    () -> assertEquals("SELECT * FROM " + brkCol + " c WHERE " + geoRendered, where(policy, BrkCol.class, Filters.expr(geoCondition))),
                    () -> assertEquals("SELECT VALUE { \"id\": c." + (screaming ? "ID" : "id") + ", \"" + geoCondition.replace("\"", "\\\"") + "\": "
                            + geoRendered + " } FROM " + brkCol + " c", select(policy, BrkCol.class, "id", geoCondition)),
                    () -> assertEquals(
                            "SELECT * FROM " + (screaming ? "NUM" : "num") + " c WHERE ["
                                    + (policy == CAMEL ? "c.firstName" : screaming ? "c.FIRST_NAME" : "c.first_name") + "] = " + tags + " AND EXISTS(" + sub
                                    + " WHERE c[\"2.5\"][\"k\"] = 'x')",
                            where(policy, Num.class,
                                    Filters.expr("[firstName] = tags AND EXISTS(SELECT VALUE t FROM t IN c.tags WHERE c.score[\"k\"] = 'x')"))),
                    () -> assertEquals("SELECT * FROM " + kwCol + " c WHERE [EXISTS( SELECT VALUE 1 FROM t IN c.tags)] = [true]",
                            where(policy, KwCol.class, Filters.expr("[EXISTS(/*c*/SELECT VALUE 1 FROM t IN c.tags)] = [true]"))),
                    () -> assertEquals(
                            "SELECT * FROM " + kwCol + " c WHERE [[1]] = " + tags + " AND EXISTS(  SELECT VALUE t FROM t IN c.tags) AND c[\"VALUE\"] = 1",
                            where(policy, KwCol.class, Filters.expr("[[1]] = tags AND EXISTS(/* c */ SELECT VALUE t FROM t IN c.tags) AND VALUE = 1"))),
                    () -> assertEquals("SELECT * FROM " + kwCol + " c WHERE [( \n SELECT VALUE t FROM t IN c.tags)] = " + tags,
                            where(policy, KwCol.class, Filters.expr("[(-- c\n SELECT VALUE t FROM t IN c.tags)] = tags"))));
        }
    }

    @Test
    void unclosedArrayLiteralsAreReadInLinearTime() {
        final Condition condition = Filters.expr("[ ".repeat(100_000) + "firstName");
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, SNAKE);

        final String sql = assertTimeoutPreemptively(Duration.ofSeconds(60), () -> {
            executor.streamItems(condition, Item.class).toList();
            return query.getValue().getQueryText();
        });

        assertTrue(sql.startsWith("SELECT * FROM item c WHERE [ [ ") && sql.endsWith("[ c.first_name"), () -> sql.substring(sql.length() - 40));
    }

    @Test
    void deeplyNestedNotBeforeBracketsIsReadInLinearTime() {
        final Condition condition = Filters.expr("x = 1 AND " + "NOT [".repeat(20_000));
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, SNAKE);

        // Scanning each NOT [ to its end took ten seconds.
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> executor.streamItems(condition, Item.class).toList());
    }

    @Test
    void longRunOfQuestionMarksIsReadInLinearTime() {
        final Condition condition = Filters.expr("firstName " + "?".repeat(400_000));
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, SNAKE);

        final String sql = assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
            executor.streamItems(condition, Item.class).toList();
            return query.getValue().getQueryText();
        });

        assertTrue(sql.startsWith("SELECT * FROM item c WHERE c.first_name ???") && sql.endsWith("???"), () -> sql.substring(0, 60));
    }

    // ---- 4. Side-by-side query comparison and fallback safety ----

    @Test
    void stringLiteralChangedBySqlBuilderIsRejected() {
        final String message = "Cannot send the string literal 'foo bar': the SQL builder changed it to 'FOO bar', because it read the text before it"
                + " differently from Cosmos DB (it ends an array literal at the first ']', also at one inside a string literal). Supply the string values"
                + " of this expression through value conditions such as Filters.eq, which send them as parameters, or keep the array literal in a"
                + " Filters.expr or selection of its own";
        final String spaces = message.replace("'foo bar'", "'x  y'").replace("'FOO bar'", "'x y'");
        final Condition condition = Filters.expr("['a]b', firstName] = tags AND name = 'foo bar'");

        assertAll(() -> assertEquals(message, rejection(SCREAMING, Item.class, condition)),
                () -> assertEquals(message, rejection(SCREAMING, Item.class, Filters.expr("['a]b'] = tags AND name = 'foo bar'"))),
                () -> assertEquals(message, rejection(SCREAMING, Item.class, Filters.expr("['a]b', 1] = [1] AND 'foo bar' = 'x'"))),
                () -> assertEquals(message,
                        assertThrows(IllegalArgumentException.class,
                                () -> new CosmosContainerExecutor(container, SCREAMING).streamItems(List.of("id", "['a]b', 'foo bar']"), null, Item.class))
                                        .getMessage()),
                () -> assertEquals("SELECT * FROM item c WHERE ['a]b', c.first_name] = c.tags AND c.name = 'foo bar'", where(SNAKE, Item.class, condition)),
                // spaces collapsed or comment-like text removed inside the literal, under a policy that converts no word of it
                () -> assertEquals(spaces, rejection(CAMEL, Item.class, Filters.expr("['a]b'] = tags AND name = 'x  y'"))),
                () -> assertEquals(spaces, rejection(SNAKE, Item.class, Filters.expr("['a]b', 'x  y'] = tags"))),
                () -> assertEquals(spaces.replace("'x  y'", "'x /* n */ y'"),
                        rejection(SNAKE, Item.class, Filters.expr("['a]b'] = tags AND name = 'x /* n */ y'"))),
                () -> assertEquals(spaces,
                        assertThrows(IllegalArgumentException.class, () -> select(SNAKE, Item.class, "id", "['a]b'] = tags || 'x  y'")).getMessage()),
                () -> assertEquals("SELECT * FROM item c WHERE ['ab', [1]] = c.tags AND c.name = 'x  y' AND ['a]b'] = c.tags",
                        where(SNAKE, Item.class, Filters.expr("['ab', [1]] = tags AND name = 'x  y' AND ['a]b'] = tags"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE (['a]b', c.FIRST_NAME] = c.TAGS) AND (c.NAME = @p0)",
                        where(SCREAMING, Item.class, Filters.and(Filters.expr("['a]b', firstName] = tags"), Filters.eq("name", "foo bar")))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE (['a]b', c.FIRST_NAME] = c.TAGS) AND (c.NAME = 'foo bar')",
                        where(SCREAMING, Item.class, Filters.and(Filters.expr("['a]b', firstName] = tags"), Filters.expr("name = 'foo bar'")))),
                () -> assertEquals(message.replace("'foo bar'", "'fooBar baz'").replace("'FOO bar'", "'foo_bar baz'"),
                        rejection(SNAKE, Item.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags WHERE ['a]b'] = [t] AND t = 'fooBar baz')"))),
                () -> assertEquals(message,
                        rejection(SCREAMING, Item.class,
                                Filters.expr("[x] = tags AND ARRAY_LENGTH(ARRAY(SELECT VALUE t FROM t IN c.tags WHERE ['a]b'] = [t] AND t = 'foo bar')) > 0"))),
                () -> assertEquals(
                        "SELECT * FROM item c WHERE EXISTS(SELECT value t FROM t IN c.tags WHERE t = 'fooBar baz' AND t != c.first_name) AND [c.first_name] = c.tags",
                        where(SNAKE, Item.class,
                                Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t = 'fooBar baz' AND t != c.firstName) AND [firstName] = tags"))),
                () -> assertEquals("SELECT * FROM CLOCK c WHERE [c[\"o'clock\"]] = c.TAGS AND c.ID = 'x'",
                        where(SCREAMING, Clock.class, Filters.expr("[o'clock] = tags AND id = 'x'"))),
                () -> assertEquals("SELECT * FROM c WHERE [c[\"o'clock\"]] = c.ID", where(SCREAMING, DashItem.class, Filters.expr("[o'clock] = id"))));

        // an apostrophe in a comment inside the array literal does not hide the string literal after it
        assertAll(() -> assertEquals(spaces, rejection(CAMEL, Item.class, Filters.expr("[flag /* it's */, 'a]b'] = tags AND name = 'x  y'"))),
                () -> assertEquals(spaces, rejection(SNAKE, Item.class, Filters.expr("[flag -- it's\n, 'a]b'] = tags AND name = 'x  y'"))),
                () -> assertEquals(spaces,
                        rejection(CAMEL, Item.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags WHERE [t /* it's */, 'a]b'] = [t] AND t = 'x  y')"))),
                () -> assertEquals("SELECT * FROM item c WHERE [c.flag  , 'a]b'] = c.tags AND c.first_name = 'ab'",
                        where(SNAKE, Item.class, Filters.expr("[flag /* it's */, 'a]b'] = tags AND firstName = 'ab'"))),
                () -> assertEquals("SELECT * FROM item c WHERE [c.flag  , 'ab'] = c.tags AND c.first_name = 'x  y'",
                        where(SNAKE, Item.class, Filters.expr("[flag /* it's */, 'ab'] = tags AND firstName = 'x  y'"))));
    }

    @Test
    void changedStringLiteralGluedToKeywordIsRejected() {
        final String text = "Cannot send the string literal 'x  y': the SQL builder changed it to 'x y', because ";
        final String word = "Cannot send the string literal 'foo bar': the SQL builder changed it to 'FOO bar', because ";

        assertAll(() -> assertStartsWith(text, rejection(CAMEL, Item.class, Filters.expr("['a]b'] = tags AND name BETWEEN'a'AND'x  y'"))),
                () -> assertStartsWith(text, rejection(CAMEL, Item.class, Filters.expr("['a]b'] = tags AND name LIKE '%' ESCAPE'!' AND id = 'x  y'"))),
                () -> assertStartsWith(text,
                        rejection(CAMEL, Item.class, Filters.expr("['a]b'] = tags AND EXISTS(SELECT VALUE'%' FROM t IN c.tags WHERE t = 'x  y')"))),
                () -> assertStartsWith(word, rejection(SCREAMING, Item.class, Filters.expr("['a]b'] = tags AND name LIKE'foo bar'"))),
                () -> assertStartsWith(word,
                        rejection(SCREAMING, Item.class, Filters.expr("['a]b'] = tags AND EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t LIKE'foo bar')"))),
                // unchanged literals are sent
                () -> assertEquals("SELECT * FROM ITEM c WHERE ['a]b'] = c.TAGS AND c.NAME BETWEEN'a'AND'b' AND c.FIRST_NAME LIKE'%'",
                        where(SCREAMING, Item.class, Filters.expr("['a]b'] = tags AND name BETWEEN'a'AND'b' AND firstName LIKE'%'"))),
                // a quote glued to any other name is a part of it, as in a column o'clock
                () -> assertEquals("SELECT * FROM CLOCK c WHERE [c[\"o'clock\"]] = c.TAGS AND c.ID LIKE'x  y'",
                        where(SCREAMING, Clock.class, Filters.expr("[o'clock] = tags AND id LIKE'x  y'"))));
    }

    private static void assertStartsWith(final String expected, final String actual) {
        assertTrue(actual.startsWith(expected), actual);
    }

    @Test
    void nameThatCannotBeMappedReliablyIsRejected() throws Exception {
        final Method check = CosmosContainerExecutor.class.getDeclaredMethod("checkNoCosmosNameLeftAsWritten", String.class, String.class, Class.class,
                ImmutableMap.class, NamingPolicy.class, List.class);
        check.setAccessible(true);
        final ImmutableMap<String, ?> snake = QueryUtil.propToColumnInfoMap(Item.class, SNAKE);
        final String advice = "': the SQL builder copies a name inside an array literal, after a nested array literal or glued to ':' as written, and the"
                + " query it generated could not be compared with the query as written to tell which names it copied, so the name cannot be mapped"
                + " reliably. Write the name as the document has it, with the bracket accessor (c[\"stored name\"]), which is sent as written, or move"
                + " the array literal or the ternary into a Filters.expr or selection of its own";

        assertAll(
                () -> assertEquals("Cannot map 'firstName' in '[id, firstName]" + advice,
                        assertThrows(InvocationTargetException.class,
                                () -> check.invoke(null, "SELECT * FROM item c WHERE [id, firstName] = c.tags", null, Item.class, snake, SNAKE, null))
                                        .getCause()
                                        .getMessage()),
                () -> assertEquals("Cannot map 'NAME' in '[NAME]" + advice,
                        assertThrows(InvocationTargetException.class,
                                () -> check.invoke(null, "SELECT * FROM ITEM c WHERE [NAME] = c.TAGS", null, Item.class, snake, SNAKE, null)).getCause()
                                        .getMessage()),
                () -> assertEquals("Cannot map 'lastName' in ':lastName" + advice,
                        assertThrows(InvocationTargetException.class,
                                () -> check.invoke(null, "SELECT * FROM item c WHERE c.flag ? 1:lastName", null, Item.class, snake, SNAKE, null)).getCause()
                                        .getMessage()),
                () -> assertEquals("Cannot map 'lastName' in '[[1]] = c.tags AND lastName" + advice,
                        assertThrows(InvocationTargetException.class,
                                () -> check.invoke(null, "SELECT * FROM item c WHERE [[1]] = c.tags AND lastName = 1", null, Item.class, snake, SNAKE, null))
                                        .getCause()
                                        .getMessage()),
                () -> assertEquals("Cannot map 'not' in '[not - 1]" + advice,
                        assertThrows(InvocationTargetException.class,
                                () -> check.invoke(null, "SELECT * FROM notItem c WHERE [not - 1] = c.tags", null, NotItem.class,
                                        QueryUtil.propToColumnInfoMap(NotItem.class, CAMEL), CAMEL, null)).getCause().getMessage()),
                () -> check.invoke(null,
                        "SELECT c.id AS \"[firstName]\" FROM item c WHERE [c.first_name, first_name, UPPER(c.x), x is NULL, c[\"firstName\"], 'firstName']"
                                + " = c.tags AND EXISTS (SELECT VALUE [firstName] FROM t IN c.tags) AND {firstName: 1} = c.meta AND c.last_name = 1",
                        null, Item.class, snake, SNAKE, null),
                () -> check.invoke(null, "SELECT * FROM item c WHERE ([[1]] = c.tags) AND (lastName = 1)", null, Item.class, snake, SNAKE,
                        List.of("[[1]] = c.tags")));
    }

    @Test
    void unexpectedClauseLayoutDisablesOptionalRewrite() throws Exception {
        final String simple = "SELECT * FROM t c";
        assertNull(reconcile(simple, "VALUES (1)", 0));
        assertNull(reconcile("SELECT *", simple, 0));
        assertNull(reconcile(simple, "SELECT * LIMIT 1", 0));
        assertNull(reconcile(WHERE_PREFIX + "id = ?", simple, 0));
        assertNull(reconcile("SELECT 'before', id FROM t c", "SELECT 'after', id FROM t c", 1));
        final InvocationTargetException error = assertThrows(InvocationTargetException.class,
                () -> reconcile("SELECT 'before' FROM t c", "SELECT 'after' FROM t c", 1));
        assertTrue(assertInstanceOf(IllegalArgumentException.class, error.getCause()).getMessage().contains("the string literal 'before'"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', value = { "/* first */ id | /* second */ id", "(SELECT VALUE 1) | 1", "items.id | other", "id | other",
            "meta[0].city | meta[0].country", "id + 1 | id - 1" })
    void unrecognizedConditionChangesAreNeverPartiallyApplied(final String written, final String generated) throws Exception {
        assertNull(reconcile(WHERE_PREFIX + written, WHERE_PREFIX + generated, 0));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', value = { "F(id) | G(id)", "id | other", "items.id | itemId" })
    void subqueryWithUnrecognizedNamesFallsBackToWholeRenderedGroup(final String written, final String generated) throws Exception {
        final String select = WHERE_PREFIX + "EXISTS(SELECT VALUE ";
        final String from = " FROM s)";
        final String expected = select + generated + from;
        assertEquals(expected, reconcile(select + written + from, expected, 0));
    }

    @Test
    void unchangedSubqueryProjectionAndCommentHiddenArrayPath() throws Exception {
        final String projection = "SELECT (SELECT VALUE id FROM s) FROM t c";
        assertEquals(projection, reconcile(projection, projection, 1));
        final Method end = method(CosmosContainerExecutor.class, "renderedCosmosNameEnd", String.class, int.class, int.class, String.class);
        assertEquals(2, end.invoke(null, "id = 1", 0, 6, "c.id"));
        assertEquals(-1, end.invoke(null, "identifier", 0, 10, "c.id"));

        final Method check = method(CosmosContainerExecutor.class, "checkNoCosmosNameLeftAsWritten", String.class, String.class, Class.class,
                ImmutableMap.class, NamingPolicy.class, List.class);
        assertNull(check.invoke(null, WHERE_PREFIX + "1 = 1 /* [items.id] */", null, Shipment.class, shipmentMapping(), CAMEL, List.of()));
    }

    @Test
    void optionalSecondRenderingOffsetIndexAndPlaceholderRestoration() throws Exception {
        final Class<?> asWrittenType = Class.forName(CosmosContainerExecutor.class.getName() + "$AsWrittenSqlBuilder");
        final Method ranges = method(asWrittenType, "rawRanges", String.class);
        final SqlBuilder original = (SqlBuilder) method(asWrittenType, "select", Collection.class).invoke(null, List.of("*"));
        assertNull(ranges.invoke(original, ""));
        original.from("t c").where(Filters.expr("id = 1")).build();
        assertNull(ranges.invoke(original, "SELECT * FROM t c WHERE id = 2"));

        final Method render = method(CosmosContainerExecutor.class, "asWrittenCosmosQuery", Collection.class, Condition.class);
        assertNull(render.invoke(null, List.of("id", " "), null));
        assertNull(render.invoke(null, List.of("id = 'unfinished"), Filters.eq("id", 1)));
        assertNull(render.invoke(null, List.of("id"), Filters.expr("id = 'unfinished")));

        // a changed string literal found before the failure is still rejected
        final InvocationTargetException changed = assertThrows(InvocationTargetException.class,
                () -> render.invoke(null, List.of("id"), Filters.and(Filters.expr("['a]b'] = tags AND name = 'x  y'"), Filters.expr("id = 'unfinished"))));
        assertTrue(assertInstanceOf(IllegalArgumentException.class, changed.getCause()).getMessage()
                .startsWith("Cannot send the string literal 'x  y': the SQL builder changed it to 'x y'"));

        final Object result = render.invoke(null, List.of("id"), Filters.eq("name", "Ada"));
        assertEquals("SELECT id FROM t c WHERE name = ?", method(result.getClass(), "query").invoke(result));
        final Method tails = method(result.getClass(), "copiedTails");
        final Method rawEnd = method(result.getClass(), "rawExpressionEnd", int.class);
        assertEquals(List.of(), tails.invoke(result));

        final var withoutRanges = result.getClass().getDeclaredConstructor(String.class, int[].class);
        withoutRanges.setAccessible(true);
        final Object unindexed = withoutRanges.newInstance("SELECT id FROM t c WHERE name = ?", null);
        assertNull(tails.invoke(unindexed));
        assertEquals(-1, rawEnd.invoke(unindexed, 0));

        final Object raw = render.invoke(null, null, Filters.expr("id = '[[x]]' /* [[y]] */ AND EXISTS(SELECT VALUE [id] FROM c) AND [[id]] = 1"));
        assertEquals(List.of("[[id]] = 1"), tails.invoke(raw));

        final String withComment = "SELECT * FROM t c WHERE /* [[x]] */ [[id]] = 2";
        final int[] range = { withComment.indexOf("/*"), withComment.length() };
        assertEquals(List.of("[[id]] = 2"), tails.invoke(withoutRanges.newInstance(withComment, range)));

        final Method plain = method(cosmosSqlBuilder(), "isPlainRenderedName", String.class);
        assertEquals(false, plain.invoke(null, ""));
        assertEquals(true, plain.invoke(null, "c.$item_2"));
        assertEquals(false, plain.invoke(null, "c[\"city\"]"));

        final Method select = method(cosmosSqlBuilder(), "select", Dsl.class, Collection.class, Class.class, ImmutableMap.class);
        final SqlBuilder built = (SqlBuilder) select.invoke(null, Dsl.PSB, List.of("*"), Shipment.class, shipmentMapping());
        final String prefix = "__cosmos_mapped_name_";
        final String literal = prefix + "12__";
        built.from("t c").where(Filters.expr(literal + " = " + prefix + "9__ AND " + prefix + "x = 3"));
        method(cosmosSqlBuilder(), "restoreMappedNames", int.class, String.class, Map.class).invoke(built, WHERE_PREFIX.length(), prefix,
                Map.of(literal, "c[\"city\"]"));
        assertEquals(WHERE_PREFIX + "c[\"city\"] = " + prefix + "9__ AND " + prefix + "x = 3", built.build().query());
    }

    @Test
    void subqueryComparisonSkipsAccessorsAndCommentsButRejectsChangedStringValues() throws Exception {
        final Method check = method(CosmosContainerExecutor.class, "checkNoCosmosLiteralChangedInSubQuery", String.class, int.class, int.class, String.class,
                int.class, int.class, ImmutableMap.class, NamingPolicy.class);
        final ImmutableMap<String, ColumnInfo> names = ImmutableMap.wrap(Map.of("geo", new ColumnInfo("c[\"geo.city\"]", false)));
        final String written = "(SELECT geo[\"k\"] /* 'x' */ FROM t WHERE t.x = 'New York')";
        final String mapped = written.replace("geo", "c[\"geo.city\"]");
        final String changed = mapped.replace("New York", "new_york");
        assertNull(check.invoke(null, written, 0, written.length(), mapped, 0, mapped.length(), names, SNAKE));

        final InvocationTargetException thrown = assertThrows(InvocationTargetException.class,
                () -> check.invoke(null, written, 0, written.length(), changed, 0, changed.length(), names, SNAKE));
        final IllegalArgumentException error = assertInstanceOf(IllegalArgumentException.class, thrown.getCause());
        assertTrue(error.getMessage().contains("the string literal 'New York': the SQL builder changed it to 'new_york'"), error::getMessage);

        // a literal glued to a keyword is compared too
        final InvocationTargetException glued = assertThrows(InvocationTargetException.class,
                () -> check.invoke(null, "(t LIKE'New York')", 0, 18, "(t LIKE'new_york')", 0, 18, names, SNAKE));
        assertStartsWith("Cannot send the string literal 'New York': the SQL builder changed it to 'new_york'", glued.getCause().getMessage());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', value = { "'x' | 7", "o'clock | o'store", "/* note */ | /* changed */", "word | ?", "id + 1 | id - 1" })
    void incompatibleSubqueryTokensStopComparisonBeforeUnrelatedLiterals(final String before, final String after) throws Exception {
        final Method check = method(CosmosContainerExecutor.class, "checkNoCosmosLiteralChangedInSubQuery", String.class, int.class, int.class, String.class,
                int.class, int.class, ImmutableMap.class, NamingPolicy.class);
        final String written = "(SELECT " + before + ", 'first' FROM c)";
        final String generated = "(SELECT " + after + ", 'second' FROM c)";
        assertNull(check.invoke(null, written, 0, written.length(), generated, 0, generated.length(), null, SNAKE));
    }

    @Test
    void fallbackScannerAndLowLevelTokenizersCoverBoundaryConditions() throws Exception {
        // checkedSelection with non-List Collection
        final Method checkedSelection = method(CosmosContainerExecutor.class, "checkedSelection", Collection.class);
        assertEquals(List.of("id"), checkedSelection.invoke(null, Set.of("id")));

        // mapCosmosNamesLeftAsWritten with asWritten == null (blank selection) and with columnNames != null
        final Class<?> columnNamesType = Class.forName(CosmosContainerExecutor.class.getName() + "$CosmosSqlBuilder$ColumnNames");
        final var colNamesCtor = columnNamesType.getDeclaredConstructor(List.class, String.class, boolean.class);
        colNamesCtor.setAccessible(true);
        final Object colNamesWithNonPath = colNamesCtor.newInstance(List.of("a b"), null, false);
        final Object colNamesEmpty = colNamesCtor.newInstance(null, null, false);
        final Method mapLeft = method(CosmosContainerExecutor.class, "mapCosmosNamesLeftAsWritten", SP.class, Class.class, Collection.class, Condition.class,
                columnNamesType, ImmutableMap.class, NamingPolicy.class);
        final SP spWithArray = new SP("SELECT * FROM item c WHERE [c.id] = c.tags", ImmutableList.empty());
        assertEquals(spWithArray, mapLeft.invoke(null, spWithArray, Item.class, List.of(" "), null, colNamesWithNonPath, null, SNAKE));
        assertEquals(spWithArray, mapLeft.invoke(null, spWithArray, Map.class, List.of(" "), null, colNamesEmpty, null, SNAKE));

        // cosmosNamesMapped edge cases: asWritten without SELECT, fromClause matching/mismatching, WHERE missing after matched fromClause
        final Class<?> asWrittenType = Class.forName(CosmosContainerExecutor.class.getName() + "$AsWrittenQuery");
        final var asWrittenCtor = asWrittenType.getDeclaredConstructor(String.class, int[].class);
        asWrittenCtor.setAccessible(true);
        final Method cosmosNamesMapped = method(CosmosContainerExecutor.class, "cosmosNamesMapped", String.class, asWrittenType, String.class, int.class,
                Class.class, ImmutableMap.class, NamingPolicy.class);
        assertNull(cosmosNamesMapped.invoke(null, "SELECT * FROM t c", asWrittenCtor.newInstance("VALUES (1)", null), null, 0, Item.class, null, SNAKE));
        final Object asWrittenWhere = asWrittenCtor.newInstance("SELECT * FROM t c WHERE id = 1", new int[] { 24, 30 });
        assertEquals("SELECT * FROM t c WHERE id = 1",
                cosmosNamesMapped.invoke(null, "SELECT * FROM t c WHERE id = 1", asWrittenWhere, " FROM t c", 0, Item.class, null, SNAKE));
        assertEquals("SELECT * FROM t c WHERE id = 1",
                cosmosNamesMapped.invoke(null, "SELECT * FROM t c WHERE id = 1", asWrittenWhere, " FROM other c", 0, Item.class, null, SNAKE));
        assertNull(cosmosNamesMapped.invoke(null, "SELECT * FROM t c ORDER BY id", asWrittenWhere, " FROM t c", 0, Item.class, null, SNAKE));
        // Alias at end of select list / non-matching suffix after AS "..."
        assertNull(cosmosNamesMapped.invoke(null, "SELECT a AS \"a\"", asWrittenCtor.newInstance("SELECT a FROM t c", null), null, 1, Item.class, null, SNAKE));
        assertNull(cosmosNamesMapped.invoke(null, "SELECT a AS \"a\" + 1 FROM t c", asWrittenCtor.newInstance("SELECT a FROM t c", null), null, 1, Item.class,
                null, SNAKE));

        // checkNoCosmosNameLeftAsWritten branches: comments, unbalanced delimiters, colons, glued quotes, ESCAPE, members after '.', unclosed arrays
        final Method checkNoLeft = method(CosmosContainerExecutor.class, "checkNoCosmosNameLeftAsWritten", String.class, String.class, Class.class,
                ImmutableMap.class, NamingPolicy.class, List.class);
        final ImmutableMap<String, ?> snakeMap = QueryUtil.propToColumnInfoMap(Item.class, SNAKE);
        final ImmutableMap<String, ?> screamingKwMap = QueryUtil.propToColumnInfoMap(KwCol.class, SCREAMING);
        // Line comment, block comment, non-comment '-' and '/', trailing '-', unmatched/mismatched closers, double colon, glued quotes, ARRAY, object keys vs ternary inside {}, ESCAPE, lowercase reserved (including udf)
        checkNoLeft.invoke(null,
                "SELECT * FROM item c WHERE -- line\n /* block */ (1 - 2 / 3) = 0 AND 1a = @p AND [x'a', x\"b\", x`c`, ARRAY, true, null, udf, escape, x LIKE 'a' escape '!', x LIKE 'a' escape \"!\"] = c.tags"
                        + " AND [{a: flag ? id : 1, b: 2}, id: 1] = c.meta AND ::id = 1 AND [c.tags[0]] = c.tags AND [fn(x).id, fn(x).firstName(), 1.firstName] = c.tags AND (] ) } -",
                " FROM item c", Item.class, snakeMap, SNAKE, List.of());
        checkNoLeft.invoke(null, " id", null, Item.class, snakeMap, SNAKE, null);
        checkNoLeft.invoke(null, ".1", null, Item.class, snakeMap, SNAKE, null);
        checkNoLeft.invoke(null, ":id:1", null, Item.class, snakeMap, SNAKE, null);
        assertThrows(InvocationTargetException.class, () -> checkNoLeft.invoke(null, "[x LIKE 'a' ESCAPE '!']", null, Item.class, snakeMap, SNAKE, null));
        assertThrows(InvocationTargetException.class, () -> checkNoLeft.invoke(null, "[x LIKE 'a' ESCAPE \"!\"]", null, Item.class, snakeMap, SNAKE, null));
        // Starts at index 0 with '[' or name or ':name'
        checkNoLeft.invoke(null, "id = 1", null, Item.class, snakeMap, SNAKE, null);
        checkNoLeft.invoke(null, "[[1]] = 1 AND [2] = 2 AND x[[3]] = 3", null, Item.class, snakeMap, SNAKE, List.of("[[1]] = 1"));
        assertThrows(InvocationTargetException.class, () -> checkNoLeft.invoke(null, ":firstName", null, Item.class, snakeMap, SNAKE, null));
        assertThrows(InvocationTargetException.class, () -> checkNoLeft.invoke(null, "[firstName", null, Item.class, snakeMap, SNAKE, null));
        // Member after '.' inside array literal (closed, unclosed, at end of text) and inside copied tail
        assertThrows(InvocationTargetException.class, () -> checkNoLeft.invoke(null, "[fn(x).firstName]", null, Item.class, snakeMap, SNAKE, null));
        assertThrows(InvocationTargetException.class, () -> checkNoLeft.invoke(null, "[fn(x).firstName", null, Item.class, snakeMap, SNAKE, null));
        assertThrows(InvocationTargetException.class,
                () -> checkNoLeft.invoke(null, "[[1]] = c.tags AND fn(x).firstName = 1", null, Item.class, snakeMap, SNAKE, null));
        // Member after '.' outside array literal and copied tail, and after spaced '.' vs non-member '.'
        checkNoLeft.invoke(null, "fn(x).firstName = 1 AND [1 .firstName, meta .id] = c.tags", null, Item.class, snakeMap, SNAKE, null);
        // Keyword in different case under SCREAMING_SNAKE_CASE (rendered equalsIgnoreCase word & condition keyword) + copiedTail with upper-case expression keyword
        checkNoLeft.invoke(null, "[[1]] = c.TAGS AND [and] = c.TAGS", null, KwCol.class, screamingKwMap, SCREAMING, null);
        // Copied tail where word is an expression keyword (AND) -> passes; non-keyword inside copied tail -> rejected
        checkNoLeft.invoke(null, "[[1]] = c.TAGS AND 1 = 1", null, KwCol.class, screamingKwMap, SCREAMING, List.of("[[1]] = c.TAGS AND 1 = 1"));
        // Leading colon followed by object key inside '(' vs '{'
        assertThrows(InvocationTargetException.class,
                () -> checkNoLeft.invoke(null, "(firstName: 1) AND [firstName: 1]", null, Item.class, snakeMap, SNAKE, null));
        // Trailing '.' or name after '.' at end of query
        checkNoLeft.invoke(null, "c.id.", null, Item.class, snakeMap, SNAKE, null);

        // isKeptBySqlBuilder & isMemberAfterCosmosDelimiter
        final Method isKept = method(CosmosContainerExecutor.class, "isKeptBySqlBuilder", String.class, char.class, char.class);
        assertAll(() -> assertEquals(true, isKept.invoke(null, "fn", '(', ' ')), () -> assertEquals(true, isKept.invoke(null, "x", ' ', '\'')),
                () -> assertEquals(true, isKept.invoke(null, "x", ' ', '"')), () -> assertEquals(true, isKept.invoke(null, "x", ' ', '`')),
                () -> assertEquals(true, isKept.invoke(null, "array", ' ', '[')), () -> assertEquals(false, isKept.invoke(null, "tags", ' ', '[')));

        final Method isMember = method(CosmosContainerExecutor.class, "isMemberAfterCosmosDelimiter", String.class, int.class, int.class);
        assertAll(() -> assertEquals(false, isMember.invoke(null, ".a", 1, 0)), () -> assertEquals(true, isMember.invoke(null, "f().a", 4, 0)),
                () -> assertEquals(true, isMember.invoke(null, "x[0].a", 5, 0)), () -> assertEquals(true, isMember.invoke(null, "{}.a", 3, 0)),
                () -> assertEquals(true, isMember.invoke(null, "meta .a", 6, 0)), () -> assertEquals(false, isMember.invoke(null, "1 .a", 3, 0)),
                () -> assertEquals(false, isMember.invoke(null, "x.a", 2, 0)));

        // mayHoldCosmosNamesLeftAsWritten, mayCopySqlSubscriptInterior, sqlSubscriptEnd, sqlBackslashEscapedQuoteEnd, isSubscriptOfConvertedSqlName
        final Method mayHold = method(CosmosContainerExecutor.class, "mayHoldCosmosNamesLeftAsWritten", String.class);
        assertAll(() -> assertEquals(true, mayHold.invoke(null, ":a")), () -> assertEquals(false, mayHold.invoke(null, "a:")),
                () -> assertEquals(false, mayHold.invoke(null, ":1")), () -> assertEquals(false, mayHold.invoke(null, "::a")),
                () -> assertEquals(true, mayHold.invoke(null, "a[0] a[1] a[2] a[3] a[4] a[5] a[6] a[7]")),
                () -> assertEquals(true, mayHold.invoke(null, "a[x /* c */]")));

        final Method mayCopySub = method(CosmosContainerExecutor.class, "mayCopySqlSubscriptInterior", String.class, int.class);
        assertAll(() -> assertEquals(false, mayCopySub.invoke(null, "[x]", 0)), () -> assertEquals(true, mayCopySub.invoke(null, "a[x#y]", 1)),
                () -> assertEquals(true, mayCopySub.invoke(null, "a[x$y]", 1)), () -> assertEquals(true, mayCopySub.invoke(null, "a[x -- c\n]", 1)),
                () -> assertEquals(true, mayCopySub.invoke(null, "a[x /* c */]", 1)), () -> assertEquals(false, mayCopySub.invoke(null, "a[x - y / z]", 1)),
                () -> assertEquals(false, mayCopySub.invoke(null, "a[x-]", 1)), () -> assertEquals(false, mayCopySub.invoke(null, "a[x/]", 1)),
                () -> assertEquals(true, mayCopySub.invoke(null, "a[0][x[1]]", 4)), () -> assertEquals(true, mayCopySub.invoke(null, "a[0]['k']", 4)),
                () -> assertEquals(true, mayCopySub.invoke(null, "a[0][\"k\"]", 4)), () -> assertEquals(true, mayCopySub.invoke(null, "a[0][`k`]", 4)),
                () -> assertEquals(false, mayCopySub.invoke(null, "a[0][1]", 4)), () -> assertEquals(true, mayCopySub.invoke(null, "a[unclosed", 1)));

        final Method subEnd = method(CosmosContainerExecutor.class, "sqlSubscriptEnd", String.class, int.class);
        assertAll(() -> assertEquals(7, subEnd.invoke(null, "a[x / y]  ", 2)), () -> assertEquals(8, subEnd.invoke(null, "a[x /* c", 2)),
                () -> assertEquals(7, subEnd.invoke(null, "a[x -- ", 2)), () -> assertEquals(7, subEnd.invoke(null, "a[`x''`]", 2)),
                () -> assertEquals(5, subEnd.invoke(null, "a['a']", 2)));

        final Method quoteEnd = method(CosmosContainerExecutor.class, "sqlBackslashEscapedQuoteEnd", String.class, int.class, char.class);
        assertAll(() -> assertEquals(3, quoteEnd.invoke(null, "'ab'", 1, '\'')), () -> assertEquals(5, quoteEnd.invoke(null, "'a''b'", 1, '\'')),
                () -> assertEquals(4, quoteEnd.invoke(null, "'a\\'", 1, '\'')));

        final Method isSubConv = method(CosmosContainerExecutor.class, "isSubscriptOfConvertedSqlName", String.class, int.class);
        assertAll(() -> assertEquals(false, isSubConv.invoke(null, "[a]", 0)), () -> assertEquals(true, isSubConv.invoke(null, "a[0][1]", 4)),
                () -> assertEquals(true, isSubConv.invoke(null, "a[0]", 1)), () -> assertEquals(false, isSubConv.invoke(null, " [0]", 1)),
                () -> assertEquals(false, isSubConv.invoke(null, "@p[0]", 2)), () -> assertEquals(false, isSubConv.invoke(null, "1a[0]", 2)),
                () -> assertEquals(false, isSubConv.invoke(null, ".a[0]", 2)));

        // copiedTails with double quotes, -- comments, non-comment - / /, non-SELECT '(', glued '[', non-copied '['
        final String tailQuery = "SELECT * FROM t c WHERE \"[[x]]\" = 1 -- [[y]]\n AND (1 - 2 / 3) = 0 AND tags[0] = 1 AND [1] = 1 AND [[a]] = 1";
        final int whereStart = tailQuery.indexOf("WHERE ") + 6;
        final Object rawTailObj = asWrittenCtor.newInstance(tailQuery, new int[] { whereStart, tailQuery.length() });
        assertEquals(List.of("[[a]] = 1"), method(asWrittenType, "copiedTails").invoke(rawTailObj));
        final String startBracketQuery = "SELECT * FROM t c WHERE [[b]] = 1";
        assertEquals(List.of("[[b]] = 1"),
                method(asWrittenType, "copiedTails").invoke(asWrittenCtor.newInstance(startBracketQuery, new int[] { 24, startBracketQuery.length() })));
        // copiedTails starting at index 0 when query has no FROM clause
        assertEquals(List.of("[[b]] = 1"), method(asWrittenType, "copiedTails").invoke(asWrittenCtor.newInstance("[[b]] = 1", new int[] { 0, 9 })));

        // copiedTailEnd with multiple tails (longer match overrides shorter, non-matching skipped)
        final Method copiedTailEnd = method(CosmosContainerExecutor.class, "copiedTailEnd", String.class, int.class, List.class);
        assertEquals(11, copiedTailEnd.invoke(null, "[[1]] AND x", 0, List.of("[[1]]", "other", "[[1]] AND x", "[[1]] A")));

        // mappedCosmosName with null map, non-bean class, ESCAPE with ' and ", property named exactly AND vs not
        final Method mappedName = method(CosmosContainerExecutor.class, "mappedCosmosName", String.class, char.class, Class.class, ImmutableMap.class,
                NamingPolicy.class);
        assertEquals("AND", mappedName.invoke(null, "AND", ' ', Item.class, null, SNAKE));
        assertEquals("AND", mappedName.invoke(null, "AND", ' ', Map.class, snakeMap, SNAKE));
        assertEquals("ESCAPE", mappedName.invoke(null, "ESCAPE", '"', KwCol.class, screamingKwMap, SCREAMING));
        assertEquals("ESCAPE", mappedName.invoke(null, "ESCAPE", '\'', KwCol.class, screamingKwMap, SCREAMING));
        assertEquals("c.ESCAPE", mappedName.invoke(null, "ESCAPE", ' ', KwCol.class, screamingKwMap, SCREAMING));
        // Bean with a property literally named "AND" (upper case) matches propInfo.name.equals(word)
        assertEquals("c.AND",
                mappedName.invoke(null, "AND", ' ', UpperKeywordPropBean.class, QueryUtil.propToColumnInfoMap(UpperKeywordPropBean.class, CAMEL), CAMEL));

        // isCosmosSubQueryText with TOP and DISTINCT without FROM
        final Method isSubText = method(CosmosContainerExecutor.class, "isCosmosSubQueryText", String.class, int.class);
        assertAll(() -> assertEquals(true, isSubText.invoke(null, "(SELECT TOP 1 1)", 0)),
                () -> assertEquals(true, isSubText.invoke(null, "(SELECT DISTINCT 1)", 0)),
                () -> assertEquals(true, isSubText.invoke(null, "(SELECT VALUE 1)", 0)), () -> assertEquals(false, isSubText.invoke(null, "(SELECT(1))", 0)),
                () -> assertEquals(false, isSubText.invoke(null, "(SELECT 1)", 0)));

        // renderedCosmosNameEnd boundaries
        final Method renderedEnd = method(CosmosContainerExecutor.class, "renderedCosmosNameEnd", String.class, int.class, int.class, String.class);
        assertAll(() -> assertEquals(4, renderedEnd.invoke(null, "c.id", 0, 4, "c.id")), () -> assertEquals(-1, renderedEnd.invoke(null, "c.id", 0, 3, "c.id")),
                () -> assertEquals(-1, renderedEnd.invoke(null, "other", 0, 5, "c.id")), () -> assertEquals(-1, renderedEnd.invoke(null, "other", 0, 5, "id")));

        // cosmosStringEnd, cosmosCommentEnd, cosmosSubQueryEnd, cosmosParenthesisEnd, closingDelimiter, isAtCosmosObjectMemberStart, sqlNameEnd, isSqlNameChar/Start/Glue
        final Method strEnd = method(CosmosContainerExecutor.class, "cosmosStringEnd", String.class, int.class, int.class);
        assertEquals(4, strEnd.invoke(null, "'ab\\", 0, 4));
        final Method comEnd = method(CosmosContainerExecutor.class, "cosmosCommentEnd", String.class, int.class, int.class);
        assertAll(() -> assertEquals(5, comEnd.invoke(null, "/* ab", 0, 5)), () -> assertEquals(6, comEnd.invoke(null, "/* ab */", 0, 6)),
                () -> assertEquals(8, comEnd.invoke(null, "/* ab */", 0, 8)));
        final Method subQEnd = method(CosmosContainerExecutor.class, "cosmosSubQueryEnd", String.class, int.class, int.class);
        assertEquals(5, subQEnd.invoke(null, "(abc ", 0, 5));
        final Method parenEnd = method(CosmosContainerExecutor.class, "cosmosParenthesisEnd", String.class, int.class, int.class);
        assertEquals(5, parenEnd.invoke(null, "(abc ", 0, 5));
        final Method closeDelim = method(CosmosContainerExecutor.class, "closingDelimiter", String.class, int.class, int.class, char.class, char.class,
                boolean.class);
        assertAll(() -> assertEquals(16, closeDelim.invoke(null, "(1 - 2 / 3 /*)*/)", 0, 17, '(', ')', true)),
                () -> assertEquals(10, closeDelim.invoke(null, "(-- )\n - /)", 0, 11, '(', ')', true)),
                () -> assertEquals(-1, closeDelim.invoke(null, "(-", 0, 2, '(', ')', true)));
        final Method atObjMember = method(CosmosContainerExecutor.class, "isAtCosmosObjectMemberStart", String.class, int.class, int.class);
        assertAll(() -> assertEquals(false, atObjMember.invoke(null, "   a", 3, 0)), () -> assertEquals(false, atObjMember.invoke(null, "a", 0, 0)),
                () -> assertEquals(true, atObjMember.invoke(null, "{ a", 2, 0)), () -> assertEquals(true, atObjMember.invoke(null, ", a", 2, 0)));
        final Method sqlNameEnd = method(CosmosContainerExecutor.class, "sqlNameEnd", String.class, int.class, int.class);
        assertAll(() -> assertEquals(2, sqlNameEnd.invoke(null, "a.", 0, 2)), () -> assertEquals(2, sqlNameEnd.invoke(null, "a$", 0, 2)),
                () -> assertEquals(1, sqlNameEnd.invoke(null, "a.\"x\"", 0, 5)), () -> assertEquals(1, sqlNameEnd.invoke(null, "a.`x`", 0, 5)),
                () -> assertEquals(1, sqlNameEnd.invoke(null, "a.[x]", 0, 5)), () -> assertEquals(1, sqlNameEnd.invoke(null, "a${x}", 0, 5)),
                () -> assertEquals(3, sqlNameEnd.invoke(null, "a$b", 0, 3)));
        final Method isSqlChar = method(CosmosContainerExecutor.class, "isSqlNameChar", char.class);
        assertAll(() -> assertEquals(true, isSqlChar.invoke(null, 'é')), () -> assertEquals(true, isSqlChar.invoke(null, '\uD840')),
                () -> assertEquals(false, isSqlChar.invoke(null, '©')));
        final Method isSqlStart = method(CosmosContainerExecutor.class, "isSqlNameStart", CharSequence.class, int.class);
        assertAll(() -> assertEquals(true, isSqlStart.invoke(null, "é", 0)), () -> assertEquals(false, isSqlStart.invoke(null, "©", 0)),
                () -> assertEquals(true, isSqlStart.invoke(null, "_", 0)), () -> assertEquals(true, isSqlStart.invoke(null, "a", 0)),
                () -> assertEquals(true, isSqlStart.invoke(null, "z", 0)), () -> assertEquals(true, isSqlStart.invoke(null, "A", 0)),
                () -> assertEquals(true, isSqlStart.invoke(null, "Z", 0)), () -> assertEquals(false, isSqlStart.invoke(null, "@", 0)),
                () -> assertEquals(false, isSqlStart.invoke(null, "[", 0)), () -> assertEquals(false, isSqlStart.invoke(null, "`", 0)),
                () -> assertEquals(false, isSqlStart.invoke(null, "{", 0)), () -> assertEquals(false, isSqlStart.invoke(null, "1", 0)));
        final Method isGlue = method(CosmosContainerExecutor.class, "isSqlSubscriptGlueChar", char.class);
        assertAll(() -> assertEquals(true, isGlue.invoke(null, '_')), () -> assertEquals(true, isGlue.invoke(null, '$')),
                () -> assertEquals(true, isGlue.invoke(null, 'a')), () -> assertEquals(false, isGlue.invoke(null, ' ')));
    }

    @Test
    void appendCosmosNamesMappedAndSubQueryCheckCoverTruncatedAndDeepNestingEdges() throws Exception {
        final Class<?> asWrittenType = Class.forName(CosmosContainerExecutor.class.getName() + "$AsWrittenQuery");
        final var asWrittenCtor = asWrittenType.getDeclaredConstructor(String.class, int[].class);
        asWrittenCtor.setAccessible(true);
        final Method appendMapped = method(CosmosContainerExecutor.class, "appendCosmosNamesMapped", StringBuilder.class, String.class, int.class, int.class,
                asWrittenType, int.class, int.class, int.class, boolean.class, Class.class, ImmutableMap.class, NamingPolicy.class);
        final ImmutableMap<String, ColumnInfo> snakeMap = QueryUtil.propToColumnInfoMap(Item.class, SNAKE);

        // Truncated 'out' on string literal (throws when quote matches, returns -1 when empty), comment, subquery, name, member after '.', and unmatched char
        assertAll(
                () -> assertThrows(InvocationTargetException.class,
                        () -> appendMapped.invoke(null, new StringBuilder(), "'ab", 0, 3, asWrittenCtor.newInstance("'abcd'", null), 0, 6, 0, false, Item.class,
                                snakeMap, SNAKE)),
                () -> assertEquals(-1,
                        appendMapped.invoke(null, new StringBuilder(), "", 0, 0, asWrittenCtor.newInstance("'abcd'", null), 0, 6, 0, false, Item.class,
                                snakeMap, SNAKE)),
                () -> assertEquals(-1,
                        appendMapped.invoke(null, new StringBuilder(), "x", 0, 1, asWrittenCtor.newInstance("'abcd'", null), 0, 6, 0, false, Item.class,
                                snakeMap, SNAKE)),
                // Select-list mid-loop AS "..." ending at outEnd vs followed by non-comma/non-FROM
                () -> assertEquals(-1,
                        appendMapped.invoke(null, new StringBuilder(), "c.id AS \"id\"", 0, 12, asWrittenCtor.newInstance("id, x", null), 0, 5, 0, true,
                                Item.class, snakeMap, SNAKE)),
                () -> assertEquals(-1,
                        appendMapped.invoke(null, new StringBuilder(), "c.id AS \"id\" + 1", 0, 16, asWrittenCtor.newInstance("id + 1", null), 0, 6, 0, true,
                                Item.class, snakeMap, SNAKE)),
                // Parenthesized (SELECT 1) with rawExpressionEnd >= 0 (isCosmosSubQueryText == false) and with rawRanges == null (rawExpressionEnd < 0)
                () -> {
                    final String expr = "(SELECT 1)";
                    assertEquals(expr.length(), appendMapped.invoke(null, new StringBuilder(), expr, 0, expr.length(),
                            asWrittenCtor.newInstance(expr, new int[] { 0, expr.length() }), 0, expr.length(), 0, false, Item.class, snakeMap, SNAKE));
                }, () -> {
                    final String expr = "(SELECT VALUE 1)";
                    assertEquals(expr.length(), appendMapped.invoke(null, new StringBuilder(), expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0,
                            expr.length(), 0, false, Item.class, snakeMap, SNAKE));
                },
                // Subquery where outSubQueryLast < outEnd and charAt != ')'
                () -> {
                    final String inSub = "(SELECT VALUE 1)";
                    final String outSub = "(SELECT VALUE 1 + 2)";
                    assertEquals(outSub.length(), appendMapped.invoke(null, new StringBuilder(), outSub, 0, outSub.length(),
                            asWrittenCtor.newInstance(inSub, new int[] { 0, inSub.length() }), 0, inSub.length(), 0, false, Item.class, snakeMap, SNAKE));
                },
                // Name preceded by digit / '@' in appendCosmosNamesMapped, prefix-match longer word (same == false), trailing '{a:', mismatched closer '(]'
                () -> {
                    final String expr = "1a = @p AND {a:";
                    assertEquals(expr.length(), appendMapped.invoke(null, new StringBuilder(), expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0,
                            expr.length(), 0, false, Item.class, snakeMap, SNAKE));
                },
                () -> assertEquals(2,
                        appendMapped.invoke(null, new StringBuilder(), "idx", 0, 3, asWrittenCtor.newInstance("id", null), 0, 2, 0, false, Item.class, snakeMap,
                                SNAKE)),
                () -> assertEquals(6, appendMapped.invoke(null, new StringBuilder(), "f().idx", 0, 7, asWrittenCtor.newInstance("f().id", null), 0, 6, 0, false,
                        Item.class, snakeMap, SNAKE)),
                () -> {
                    final String expr = "(] [) {]";
                    assertEquals(expr.length(), appendMapped.invoke(null, new StringBuilder(), expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0,
                            expr.length(), 0, false, Item.class, snakeMap, SNAKE));
                },
                // Object literal member changed in same == true path (both after '.' and after spaced '.') and trailing-dot member after '.'
                () -> {
                    final String expr = "[{\"a\": p}.a.firstName]";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(expr.length(), appendMapped.invoke(null, sb, expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0, expr.length(),
                            0, true, Item.class, snakeMap, SNAKE));
                    assertTrue(sb.toString().contains(".a.first_name"), sb::toString);
                }, () -> {
                    final String expr = "[{\"a\": p} . a.firstName]";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(expr.length(), appendMapped.invoke(null, sb, expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0, expr.length(),
                            0, true, Item.class, snakeMap, SNAKE));
                    assertTrue(sb.toString().contains(" . a.first_name"), sb::toString);
                }, () -> {
                    final String expr = "{\"a\": {\"b\": 1}}.a. b";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(expr.length(), appendMapped.invoke(null, sb, expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0, expr.length(),
                            0, false, Item.class, snakeMap, SNAKE));
                },
                // Member after '.' inside subquery array, object literal, and keptByBuilder
                () -> {
                    final String expr = "[f().fn()]";
                    assertEquals(expr.length(), appendMapped.invoke(null, new StringBuilder(), expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0,
                            expr.length(), 1, false, Item.class, snakeMap, SNAKE));
                }, () -> {
                    final String expr = "[f().fn()]";
                    assertEquals(expr.length(), appendMapped.invoke(null, new StringBuilder(), expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0,
                            expr.length(), 0, false, Item.class, snakeMap, SNAKE));
                },
                () -> assertEquals(-1,
                        appendMapped.invoke(null, new StringBuilder(), "/* a", 0, 4, asWrittenCtor.newInstance("/* abc */", null), 0, 9, 0, false, Item.class,
                                snakeMap, SNAKE)),
                () -> assertEquals(-1,
                        appendMapped.invoke(null, new StringBuilder(), "-- a", 0, 4, asWrittenCtor.newInstance("-- abc", null), 0, 6, 0, false, Item.class,
                                snakeMap, SNAKE)),
                () -> assertEquals(-1,
                        appendMapped.invoke(null, new StringBuilder(), "", 0, 0, asWrittenCtor.newInstance("(SELECT VALUE 1)", null), 0, 16, 0, false,
                                Item.class, snakeMap, SNAKE)),
                () -> assertEquals(-1,
                        appendMapped.invoke(null, new StringBuilder(), "1", 0, 1, asWrittenCtor.newInstance("1 + 2", null), 0, 5, 0, false, Item.class,
                                snakeMap, SNAKE)),
                // Unclosed subquery in 'in' and missing ')' at outSubQueryLast in 'out'
                () -> {
                    final String unclosed = "(SELECT VALUE 1";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(unclosed.length(),
                            appendMapped.invoke(null, sb, unclosed, 0, unclosed.length(),
                                    asWrittenCtor.newInstance(unclosed, new int[] { 0, unclosed.length() }), 0, unclosed.length(), 0, false, Item.class,
                                    snakeMap, SNAKE));
                }, () -> {
                    final String inSub = "(SELECT VALUE 1)";
                    final String outSub = "(SELECT VALUE 1";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(outSub.length(), appendMapped.invoke(null, sb, outSub, 0, outSub.length(),
                            asWrittenCtor.newInstance(inSub, new int[] { 0, inSub.length() }), 0, inSub.length(), 0, false, Item.class, snakeMap, SNAKE));
                },
                // Subquery depth >= MAX_COSMOS_SUB_QUERY_READ_DEPTH (32) falls back to copying generated group
                () -> {
                    final String inSub = "(SELECT VALUE 1)";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(inSub.length(), appendMapped.invoke(null, sb, inSub, 0, inSub.length(),
                            asWrittenCtor.newInstance(inSub, new int[] { 0, inSub.length() }), 0, inSub.length(), 32, false, Item.class, snakeMap, SNAKE));
                },
                // Select list subquery changed with same length triggers char-by-char comparison
                () -> {
                    final ImmutableMap<String, ColumnInfo> sameLenMap = ImmutableMap.wrap(Map.of("xy", new ColumnInfo("ab", true)));
                    final String inSub = "(SELECT VALUE xy FROM s)";
                    final String outSub = "(SELECT VALUE ab FROM s)";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(outSub.length(), appendMapped.invoke(null, sb, outSub, 0, outSub.length(),
                            asWrittenCtor.newInstance(inSub, new int[] { 0, inSub.length() }), 0, inSub.length(), 0, true, Item.class, sameLenMap, CAMEL));
                    assertTrue(sb.toString().contains(" AS \""), sb::toString);
                },
                // Unquoted name with '::' (not objectKey / not gluedToColon), dotted word before ':', and ':firstName' at inStart
                () -> {
                    final String expr = "{a::1, a.b:1} AND ::id = 1";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(expr.length(), appendMapped.invoke(null, sb, expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0, expr.length(),
                            0, false, Item.class, snakeMap, SNAKE));
                }, () -> {
                    final String expr = ":firstName";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(expr.length(), appendMapped.invoke(null, sb, expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0, expr.length(),
                            0, false, Item.class, snakeMap, SNAKE));
                    assertEquals(":c.first_name", sb.toString());
                },
                // Non-same keptByBuilder in non-subquery, and truncated rendered name in non-subquery
                () -> assertEquals(-1,
                        appendMapped.invoke(null, new StringBuilder(), "G(x)", 0, 4, asWrittenCtor.newInstance("F(x)", null), 0, 4, 0, false, Item.class,
                                snakeMap, SNAKE)),
                () -> assertEquals(-1,
                        appendMapped.invoke(null, new StringBuilder(), "c.first", 0, 7, asWrittenCtor.newInstance("firstName", null), 0, 9, 0, false,
                                Item.class, snakeMap, SNAKE)),
                // Member after '.' at end of expression (next == inEnd, wordEnd == inEnd), same & non-same truncated
                () -> {
                    final String expr = "[f().id]";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(expr.length(), appendMapped.invoke(null, sb, expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0, expr.length(),
                            0, false, Item.class, snakeMap, SNAKE));
                }, () -> {
                    final String expr = "f().firstName";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(expr.length(), appendMapped.invoke(null, sb, expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0, expr.length(),
                            0, false, Item.class, snakeMap, SNAKE));
                },
                () -> assertEquals(-1,
                        appendMapped.invoke(null, new StringBuilder(), "f().first", 0, 9, asWrittenCtor.newInstance("f().firstName", null), 0, 13, 0, false,
                                Item.class, snakeMap, SNAKE)),
                // Trailing AS "..." at end of out (aliasEnd == outEnd) and unmatched closers
                () -> {
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(12, appendMapped.invoke(null, sb, "c.id AS \"id\"", 0, 12, asWrittenCtor.newInstance("id", null), 0, 2, 0, true, Item.class,
                            snakeMap, SNAKE));
                }, () -> {
                    final String expr = ")]}";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(expr.length(), appendMapped.invoke(null, sb, expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0, expr.length(),
                            0, false, Item.class, snakeMap, SNAKE));
                },
                // Non-comment '-' and '/' in appendCosmosNamesMapped
                () -> {
                    final String expr = "1 - 2 / 3";
                    final StringBuilder sb = new StringBuilder();
                    assertEquals(expr.length(), appendMapped.invoke(null, sb, expr, 0, expr.length(), asWrittenCtor.newInstance(expr, null), 0, expr.length(),
                            0, false, Item.class, snakeMap, SNAKE));
                });

        // checkNoCosmosLiteralChangedInSubQuery boundary edges: truncated out, -- comment, @param, .member, double-quoted string, accessor truncation, out ending early
        final Method checkSubLit = method(CosmosContainerExecutor.class, "checkNoCosmosLiteralChangedInSubQuery", String.class, int.class, int.class,
                String.class, int.class, int.class, ImmutableMap.class, NamingPolicy.class);
        final ImmutableMap<String, ColumnInfo> geoMap = ImmutableMap.wrap(Map.of("geo", new ColumnInfo("c[\"geo.city\"]", false)));
        assertAll(() -> assertNull(checkSubLit.invoke(null, "1 = 1", 0, 5, "1", 0, 1, null, SNAKE)),
                () -> assertNull(checkSubLit.invoke(null, "\"a\" = 1 -- c\n AND @p = x.y AND 1 - 2 / 3", 0, 39, "\"a\" = 1 -- c\n AND @p = x.y AND 1 - 2 / 3",
                        0, 39, null, SNAKE)),
                () -> assertNull(checkSubLit.invoke(null, "-- abc", 0, 6, "-- a", 0, 4, null, SNAKE)),
                () -> assertNull(checkSubLit.invoke(null, "word", 0, 4, ".word", 0, 5, null, SNAKE)),
                () -> assertNull(checkSubLit.invoke(null, "geo", 0, 3, "c[\"geo.city\"]", 0, 5, geoMap, SNAKE)),
                () -> assertNull(checkSubLit.invoke(null, "geo", 0, 3, "other", 0, 5, geoMap, SNAKE)),
                () -> assertNull(checkSubLit.invoke(null, "(SELECT .a + .5 FROM c)", 0, 23, "(SELECT .a + .5 FROM c)", 0, 23, geoMap, SNAKE)),
                () -> assertNull(checkSubLit.invoke(null, "word", 0, 4, "w", 0, 1, null, SNAKE)),
                () -> assertThrows(InvocationTargetException.class, () -> checkSubLit.invoke(null, "'abcdef'", 0, 8, "'ab", 0, 3, null, SNAKE)),
                () -> assertThrows(InvocationTargetException.class, () -> checkSubLit.invoke(null, "'a'", 0, 3, "'b'", 0, 3, null, SNAKE)));

        // AsWrittenSqlBuilder rawRanges with shift == 1
        final Class<?> asWrittenBuilderType = Class.forName(CosmosContainerExecutor.class.getName() + "$AsWrittenSqlBuilder");
        final SqlBuilder builder = (SqlBuilder) method(asWrittenBuilderType, "select", Collection.class).invoke(null, List.of("*"));
        builder.from("t c").where(Filters.expr("id = 1"));
        final String builtSql = builder.build().query();
        final Method rawRanges = method(asWrittenBuilderType, "rawRanges", String.class);
        // Shift == 1 when leading space is omitted relative to recorded start
        assertEquals(4, ((int[]) rawRanges.invoke(builder, builtSql.substring(1))).length);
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

    private static Object shipmentMapping() throws ReflectiveOperationException {
        final Object metadata = method(cosmosSqlBuilder(), "mapping", Class.class, NamingPolicy.class).invoke(null, Shipment.class, CAMEL);
        return method(metadata.getClass(), "map").invoke(metadata);
    }

    private static String reconcile(final String written, final String generated, final int selections) throws ReflectiveOperationException {
        final Class<?> statement = Class.forName(CosmosContainerExecutor.class.getName() + "$AsWrittenQuery");
        final var constructor = statement.getDeclaredConstructor(String.class, int[].class);
        constructor.setAccessible(true);
        final int start = written.startsWith(WHERE_PREFIX) ? WHERE_PREFIX.length() : "SELECT ".length();
        final Object original = constructor.newInstance(written, new int[] { start, written.length() });
        final Method compare = method(CosmosContainerExecutor.class, "cosmosNamesMapped", String.class, statement, String.class, int.class, Class.class,
                ImmutableMap.class, NamingPolicy.class);

        return (String) compare.invoke(null, generated, original, null, selections, Shipment.class, shipmentMapping(), CAMEL);
    }

    private SqlQuerySpec captureSpec(final NamingPolicy policy, final Class<?> type, final Condition condition) {
        new CosmosContainerExecutor(container, policy).streamItems(condition, type).toList();
        return query.getValue();
    }

    private String wherePredicate(final NamingPolicy policy, final Class<?> type, final String expression) {
        final String text = where(policy, type, Filters.expr(expression));
        return text.substring(text.indexOf(" c WHERE ") + " c WHERE ".length());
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
        assertEquals(expectedQuery, query.getValue().getQueryText());
        assertEquals(expectedParameters, parameterValues());
    }

    private List<Object> parameterValues() {
        return query.getValue().getParameters().stream().map(p -> p.getValue(Object.class)).toList();
    }

    private String rejection(final NamingPolicy policy, final Class<?> type, final Condition condition) {
        return QueryBuilderLeakAssertions
                .assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                        () -> new CosmosContainerExecutor(container, policy).streamItems(condition, type), "a rejected condition must release its SQL builders")
                .getMessage();
    }

    public static class ScopeItem {
        public String id;
    }

    public static class UpperKeywordPropBean {
        public String AND;
    }

    public static class SelectedSubqueryItem {
        public String id;
        public String firstName;
        public List<Map<String, Object>> tags;
    }

    public static class Person {
        public String id;
        @Column("fn")
        public String firstName;
        public List<String> pastJobs;
    }

    public static class KeywordColumns {
        public String id;
        @Column("SELECT")
        public String s;
        @Column("VALUE")
        public String v;
        @Column("FROM")
        public String f;
        @Column("IN")
        public String i;
        public List<String> tags;
    }

    public static class Keywords {
        public String id;
        @Column("fn")
        public String firstName;
        public String select;
        public String value;
        public String from;
        public String in;
        public String where;
        public String order;
        public String by;
        public List<String> tags;
    }

    public static class AllKeywordItem {
        public String id;
        public String select;
        public String by;
        public String from;
        public String distinct;
        public String top;
        public String value;
        public String order;
        public String group;
    }

    public static class ValP {
        public String id;
        public Integer value;
        public List<String> tags;
    }

    public static class InItem {
        public String id;
        public Integer in;
        public List<String> tags;
    }

    public static class ValueFromItem {
        public String id;
        public Integer value;
        public Integer from;
        public List<String> tags;
    }

    public static class KwColV {
        public String id;
        @Column("VALUE")
        public Integer val;
        public List<String> tags;
    }

    public static class ValClock {
        public String id;
        public Integer value;
        public List<String> tags;
        @Column("o'clock")
        public String clock;
    }

    public static class VK {
        public String id;
        public Integer value;
        public Integer order;
        @Column("o'clock")
        public String clock;
        public List<String> tags;
    }

    public static class K1 {
        public String id;
        public Integer in;
        public Integer value;
        public Integer distinct;
        public List<String> tags;
    }

    public static class Item {
        public String id;
        public String name;
        public String firstName;
        public String lastName;
        public boolean flag;
        public Integer x;
        public Integer y;
        public Integer bits;
        public List<String> tags;
        public List<List<Integer>> matrix;
        public Map<String, Object> meta;
    }

    public static class Col {
        public String id;
        @Column("fn")
        public String firstName;
        public String lastName;
        public List<String> tags;
        @Column("first-name")
        public String dash;
    }

    public static class Num {
        public String id;
        public String firstName;
        @Column("2.5")
        public Integer score;
    }

    public static class NotItem {
        public String id;
        public int bits;
        public int not;
        public List<String> tags;
    }

    public static class UK {
        public String id;
        public Integer x;
        public List<String> tags;
        public Integer NOT;
        public Integer IN;
        public Integer AND;
        public Integer IS;
        public Integer LIKE;
    }

    public static class UKC {
        public String id;
        public Integer x;
        public List<String> tags;
        public Integer AND;
        @Column("o'clock")
        public String clock;
    }

    public static class Q {
        public String id;
        public Integer fooBar;
        public List<String> tags;
        public Map<String, Object> meta;
    }

    public static class KeyItem {
        public String id;
        public String name;
        public String firstName;
        public String a;
        public String b;
        public boolean flag;
        public Map<String, Object> meta;
    }

    public static class KeywordItem {
        public String id;
        public Integer x;
        public boolean flag;
        public Integer not;
        public Integer in;
        public Integer as;
        public List<String> tags;
    }

    public static class KwCol {
        public String id;
        public Integer x;
        public boolean flag;
        public String name;
        public List<String> tags;
        @Column("VALUE")
        public Integer val;
        @Column("ORDER")
        public Integer ord;
        @Column("TOP")
        public Integer topN;
        @Column("ESCAPE")
        public String esc;
    }

    public static class BrkCol {
        public String id;
        public Integer x;
        public List<String> tags;
        @Column("c[\"geo.city\"]")
        public Map<String, Object> geo;
    }

    public static class QKw {
        public String id;
        public Integer x;
        public boolean flag;
        public List<String> tags;
        @Column("o'clock")
        public String clock;
        @Column("ORDER")
        public Integer ord;
        @Column("VALUE")
        public Integer val;
    }

    public static class Clock {
        public String id;
        @Column("o'clock")
        public String oclock;
        public List<String> tags;
    }

    @Table("o'neil")
    public static class DashItem {
        public String id;
        @Column("first-name")
        public String fn;
        @Column("first-name x")
        public String fnx;
        @Column("o'clock")
        public String oclock;
    }

    public static class HomeAddr {
        public String city;
    }

    public static class PersonWithHomes {
        public String id;
        public boolean flag;
        public List<HomeAddr> homes;
        public List<String> tags;
    }
}
