package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.FeedResponse;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.QueryUtil.ColumnInfo;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Line-coverage for the Cosmos SQL projection and condition helpers that the existing executor tests do not reach.
 * Private helpers are invoked only to assert their own return value or thrown exception.
 */
public class CosmosContainerExecutorLineCoverageTest extends MockitoTestBase {

    @Mock
    private CosmosContainer container;

    private CosmosPagedIterable<Item> rows;

    private ArgumentCaptor<SqlQuerySpec> query;

    private CosmosContainerExecutor executor;

    @BeforeEach
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void setUp() {
        rows = mock(CosmosPagedIterable.class);
        query = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(rows.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        when(container.queryItems(query.capture(), any(), any())).thenReturn((CosmosPagedIterable) rows);
        executor = new CosmosContainerExecutor(container);
    }

    /** A FROM clause that no longer ends on the alias (or has no source before the alias) is left unchanged. */
    @Test
    public void testToCosmosFromSourceLeavesQueryUnchangedWhenAliasIsNotAtEnd() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("toCosmosFromSource", SP.class);
        method.setAccessible(true);
        final SP withLimit = new SP("SELECT * FROM item c LIMIT 1", ImmutableList.empty());
        final SP aliasOnly = new SP("SELECT * FROM c", ImmutableList.empty());

        assertSame(withLimit, method.invoke(null, withLimit));
        assertSame(aliasOnly, method.invoke(null, aliasOnly));
    }

    /** A query that never contains {@code FROM} is not a Cosmos container source and is returned as-is. */
    @Test
    public void testFromSourceWithoutFromClauseIsUnchanged() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("toCosmosFromSource", SP.class);
        method.setAccessible(true);
        final SP original = new SP("SELECT 1", ImmutableList.empty());

        assertSame(original, method.invoke(null, original));
    }

    /**
     * A table name with whitespace is not a valid Cosmos DB FROM source ({@code FROM sales orders c} is a syntax error), so it is
     * dropped and the query reads {@code FROM c}.
     */
    @Test
    public void testSpacedTableNameIsDroppedFromTheFromClause() {
        final String sql = capture(Filters.eq("id", "1"), SpacedTableItem.class);

        assertEquals("SELECT * FROM c WHERE c.id = @p0", sql);
        assertEquals("1", query.getValue().getParameters().get(0).getValue(String.class));
    }

    /** The identifier grammar rejects an empty name before it inspects any character. */
    @Test
    public void testEmptyNameIsNotAPlainCosmosIdentifier() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("isPlainCosmosIdentifier", String.class);
        method.setAccessible(true);

        assertEquals(Boolean.FALSE, method.invoke(null, ""));
    }

    /** {@code IS ?} and {@code IS NOT ?} are not Cosmos predicates; they become comparisons and the placeholder stays literal. */
    @Test
    public void testIsQuestionMarkPredicatesBecomeComparisons() {
        assertAll(() -> assertEquals("SELECT * FROM item c WHERE c.active = ?", capture(Filters.is("active", Filters.expr("?")))),
                () -> assertEquals("SELECT * FROM item c WHERE c.active != ?", capture(Filters.isNot("active", Filters.expr("?")))),
                () -> assertEquals("SELECT * FROM item c WHERE c.active != ?", capture(Filters.expr("active IS NOT ?"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.active = ?", capture(Filters.expr("active IS ?"))));
    }

    /**
     * An {@code IS NULL} / {@code IS NOT NULL} written inside an index bracket is bounded by the enclosing {@code [}, like by an
     * enclosing {@code (}, and is wrapped in {@code IS_NULL}. (Before, the scan gave up at the bracket and copied the phrase through as
     * {@code c.tags[c.name IS null]}, which Cosmos DB rejects.)
     */
    @Test
    public void testIsNullInsideIndexBracketIsRewritten() {
        assertAll(() -> assertEquals("SELECT * FROM item c WHERE c.tags[IS_NULL(c.name)]", capture(Filters.expr("tags[name IS NULL]"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.tags[NOT IS_NULL(c.name)]", capture(Filters.expr("tags[name IS NOT NULL]"))));
    }

    /**
     * {@code a IS NULL} (no property of the entity) is emitted as the whole projection, with no quoted alias. Its text is the result
     * key, and the expression is qualified and rewritten like a WHERE condition. (Before, the projection rewrite rejected it with
     * "Unexpected generated projection: a IS NULL".)
     */
    @Test
    public void testIsNullInSelectListIsRewritten() {
        executor.streamItems(List.of("a IS NULL"), null, Item.class).toList();

        assertEquals("SELECT VALUE { \"a IS NULL\": IS_NULL(c.a) } FROM item c", query.getValue().getQueryText());
    }

    /** Opposite-case {@code SELECT} with nothing after it is not a FROM-less subquery, and the name stays a property. */
    @Test
    public void testSelectAtEndOfConditionIsAProperty() {
        assertEquals("SELECT * FROM item c WHERE (c[\"SELECT\"]", capture(Filters.expr("(SELECT")));
    }

    /** Quoted text, an unclosed bracket, and rejected numeric tails decide whether {@code SELECT ...} is a subquery or a property. */
    @Test
    public void testFromLessProjectionSyntaxEdges() {
        assertAll(
                () -> assertEquals("SELECT * FROM item c WHERE IS_DEFINED((SELECT ['a\\'b', 'c''d']))",
                        capture(Filters.expr("IS_DEFINED((SELECT ['a\\'b', 'c''d']))"))),
                () -> assertEquals("SELECT * FROM item c WHERE (c[\"SELECT\"] [c.x) > 0", capture(Filters.expr("(SELECT [x) > 0"))),
                () -> assertEquals("SELECT * FROM item c WHERE (c[\"SELECT\"] - 1) > 0", capture(Filters.expr("(SELECT - 1) > 0"))),
                () -> assertEquals("SELECT * FROM item c WHERE (c[\"SELECT\"] -c.x) > 0", capture(Filters.expr("(SELECT -x) > 0"))),
                () -> assertEquals("SELECT * FROM item c WHERE IS_DEFINED((SELECT -1e+2))", capture(Filters.expr("IS_DEFINED((SELECT -1e+2))"))),
                () -> assertEquals("SELECT * FROM item c WHERE (c[\"SELECT\"] -1e) > 0", capture(Filters.expr("(SELECT -1e) > 0"))),
                () -> assertEquals("SELECT * FROM item c WHERE (c[\"SELECT\"] -1e+) > 0", capture(Filters.expr("(SELECT -1e+) > 0"))),
                () -> assertEquals("SELECT * FROM item c WHERE (c[\"SELECT\"] -1x) > 0", capture(Filters.expr("(SELECT -1x) > 0"))),
                () -> assertEquals("SELECT * FROM item c WHERE (c[\"SELECT\"] -1 c.foo) > 0", capture(Filters.expr("(SELECT -1 foo) > 0"))),
                () -> assertEquals("SELECT * FROM item c WHERE (c[\"SELECT\"] -1 AS 1) > 0", capture(Filters.expr("(SELECT -1 AS 1) > 0"))));
    }

    /** A {@code FROM} whose source is missing, quoted text that only looks like SQL, and a signed subscript are not subquery sources. */
    @Test
    public void testSubqueryFromClauseEdges() throws Exception {
        assertAll(() -> assertEquals("SELECT * FROM item c WHERE (select * 'a\\'b' 'c''d' FROM t)", capture(Filters.expr("(select * 'a\\'b' 'c''d' FROM t)"))),
                () -> assertEquals("SELECT * FROM item c WHERE (c[\"select\"] * c[\"from\"] [-1]) > 0 AND NOT c[\"group\"]",
                        capture(Filters.expr("(select * from [-1]) > 0 AND NOT group"))),
                () -> assertEquals("SELECT * FROM item c WHERE (c[\"select\"] * c[\"from\"] [+2]) > 0 AND NOT c[\"group\"]",
                        capture(Filters.expr("(select * from [+2]) > 0 AND NOT group"))));

        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("hasCosmosSubqueryFromClause", String.class, int.class);
        method.setAccessible(true);
        final String queryText = "(SELECT * FROM   ";
        final int selectEnd = queryText.indexOf("SELECT") + "SELECT".length();

        assertEquals(Boolean.FALSE, method.invoke(null, queryText, selectEnd));
    }

    /** {@code NOT} at the end of the text does not start an operand, and a leading {@code AND} does not follow one. */
    @Test
    public void testNegatedOperandAtEndAndLeadingAnd() throws Exception {
        assertEquals("SELECT * FROM item c WHERE AND c.active", capture(Filters.expr("AND active")));

        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("startsCosmosNegatedOperand", String.class, int.class);
        method.setAccessible(true);
        final String queryText = "score = NOT";

        assertEquals(Boolean.FALSE, method.invoke(null, queryText, queryText.length()));
    }

    /** Whitespace before a UDF name is skipped; whitespace before a non-name means {@code udf.} is a property path. */
    @Test
    public void testUdfDotSpacing() {
        assertAll(() -> assertEquals("SELECT * FROM item c WHERE udf. tax(c.price) > 1", capture(Filters.expr("udf. tax(price) > 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE c.score > c[\"udf\"]. (", capture(Filters.expr("score > udf. ("))));
    }

    /** A caller-supplied {@code AS} alias is emitted unquoted, which is not a Cosmos VALUE projection. */
    @Test
    public void testUnquotedSelectAliasIsRejected() {
        final IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> executor.streamItems(List.of("id AS label"), null, Item.class).toList());

        assertEquals("Unexpected generated projection: c.id AS label", error.getMessage());
    }

    /** A projection that is not {@code SELECT ... FROM ...} is rejected before any alias is read. */
    @Test
    public void testProjectionWithoutFromIsRejected() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("toCosmosProjection", SP.class, Collection.class, List.class, NamingPolicy.class);
        method.setAccessible(true);
        final InvocationTargetException thrown = assertThrows(InvocationTargetException.class,
                () -> method.invoke(null, new SP("SELECT 1", ImmutableList.empty()), List.of("1"), null, NamingPolicy.CAMEL_CASE));
        final IllegalStateException error = assertInstanceOf(IllegalStateException.class, thrown.getCause());

        assertEquals("Unexpected generated SELECT query: SELECT 1", error.getMessage());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void failedPageIteratorClosesTheStreamAndPreservesBothErrors() {
        final java.util.stream.Stream<FeedResponse<Item>> pages = mock(java.util.stream.Stream.class);
        final var readFailure = new IllegalStateException("iterator");
        final var closeFailure = new IllegalStateException("close");
        when(rows.streamByPage()).thenReturn(pages);
        when(pages.iterator()).thenThrow(readFailure);
        doThrow(closeFailure).when(pages).close();

        final var stream = executor.streamItems(Filters.eq("id", "1"), Item.class);
        assertSame(readFailure, assertThrows(IllegalStateException.class, stream::toList));
        assertArrayEquals(new Throwable[] { closeFailure }, readFailure.getSuppressed());
        verify(pages).close();
    }

    /**
     * In a sub-query of a raw expression every keyword and every other unqualified name is sent as written, wherever it stands and
     * although the entity has a property of that name. Only the qualified name is the property.
     */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', value = { "(select id from t)", "(select select from t)", "(select id from t order by id)",
            "(select id from t group by id)", "(select by from t)", "(select t.x by from t)", "(select @group by from t)", "(select * from t)",
            "(select ? from t)", "(select top ? id from t)", "(select t.id from t)", "(select @name from t)", "(select t[0] from t)", "(select {id: 1} from t)",
            "(select 'name' from t)", "(select ~~name~~ from t)", "(select COUNT(1) from t)", "(select distinct id from t)", "(select top 3 id from t)",
            "(select top 1 value from t)", "(select value value from t)", "(select value from from t)" })
    void unqualifiedNamesOfRawSubQueryAreSentAsWritten(final String quoted) {
        final String subQuery = quoted.replace("~~", "\"");
        final CosmosContainerExecutor camelCase = new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE);
        camelCase.streamItems(Filters.expr("from = 1 AND EXISTS" + subQuery + " AND EXISTS(select value c.from from t)"), KeywordItem.class).toList();

        assertEquals("SELECT * FROM keywordItem c WHERE c[\"from\"] = 1 AND EXISTS" + subQuery + " AND EXISTS(select value c[\"from\"] from t)",
                query.getValue().getQueryText());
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
    void subscriptEndsOnlyAfterUnquotedAndUncommentedClosingBracket() throws Exception {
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
    void escapedQuotesCannotTerminateTheSourceOrHideAnUnbalancedParenthesis() throws Exception {
        final Method source = CosmosContainerExecutor.class.getDeclaredMethod("isParenthesizedCosmosSource", String.class);
        final Method balanced = CosmosContainerExecutor.class.getDeclaredMethod("closesCosmosQuotes", String.class);
        source.setAccessible(true);
        balanced.setAccessible(true);
        final String queryText = "(SELECT * FROM t WHERE t.name = 'a\\')b')";
        assertEquals(true, balanced.invoke(null, queryText));
        assertEquals(true, source.invoke(null, queryText));
        assertEquals(false, balanced.invoke(null, "'a\\'"));
        assertEquals(false, source.invoke(null, "(SELECT 'a\\')"));
        assertEquals(false, source.invoke(null, queryText + " (SELECT 1)"));
    }

    @Test
    void projectionIgnoresPaddingAndKeepsTheWildcardAndBoundParameters() throws Exception {
        final Method project = CosmosContainerExecutor.class.getDeclaredMethod("toCosmosProjection", SP.class, Collection.class, List.class,
                NamingPolicy.class);
        project.setAccessible(true);
        final SP wildcard = new SP("SELECT   *   FROM users c", ImmutableList.empty());
        assertSame(wildcard, project.invoke(null, wildcard, List.of("*"), null, NamingPolicy.CAMEL_CASE));

        final SP named = new SP("SELECT   id  ,  name   FROM users c WHERE c.id = ?", ImmutableList.of(7));
        final SP actual = (SP) project.invoke(null, named, List.of("id", "name"), null, NamingPolicy.CAMEL_CASE);
        assertEquals("SELECT VALUE { \"id\": c.id, \"name\": c.name } FROM users c WHERE c.id = ?", actual.query());
        assertEquals(List.of(7), actual.parameters());

        final var extra = assertThrows(InvocationTargetException.class, () -> project.invoke(null, named, List.of("id"), null, NamingPolicy.CAMEL_CASE));
        assertEquals("Unexpected generated projection:  name  ", assertInstanceOf(IllegalStateException.class, extra.getCause()).getMessage());
        final var missing = assertThrows(InvocationTargetException.class,
                () -> project.invoke(null, named, List.of("id", "name", "email"), null, NamingPolicy.CAMEL_CASE));
        assertEquals("Missing generated projection: email", assertInstanceOf(IllegalStateException.class, missing.getCause()).getMessage());
    }

    @Test
    public void pathLookupUsesDefaultsOnlyForUnmappedNames() throws Exception {
        final Class<?> builder = Class.forName(CosmosContainerExecutor.class.getName() + "$CosmosSqlBuilder");
        final Method mapping = builder.getDeclaredMethod("mapping", Class.class, NamingPolicy.class);
        mapping.setAccessible(true);
        final Object metadata = mapping.invoke(null, Shipment.class, NamingPolicy.CAMEL_CASE);
        final Method arrayPathMap = metadata.getClass().getDeclaredMethod("arrayPathMap");
        arrayPathMap.setAccessible(true);
        @SuppressWarnings("unchecked")
        final Map<String, ColumnInfo> paths = (Map<String, ColumnInfo>) arrayPathMap.invoke(metadata);
        final ColumnInfo fallback = new ColumnInfo("fallback", true);

        assertSame(fallback, paths.getOrDefault("unknown", fallback));
        assertSame(fallback, paths.getOrDefault("items..id", fallback));
        assertEquals("id", paths.getOrDefault("id", fallback).columnName());
        assertEquals("c.m.city", paths.getOrDefault("meta.city", fallback).columnName());
        assertTrue(assertThrows(IllegalArgumentException.class, () -> paths.getOrDefault("items.id", fallback)).getMessage().contains("items.id"));
        final Method nonPath = CosmosContainerExecutor.class.getDeclaredMethod("nonPathCosmosColumnNames", Class.class, NamingPolicy.class);
        nonPath.setAccessible(true);
        for (final Class<?> type : new Class<?>[] { Map.class, String.class }) {
            assertNull(nonPath.invoke(null, type, NamingPolicy.CAMEL_CASE));
        }
        for (final Class<?> type : new Class<?>[] { null, Map.class, String.class }) {
            assertNull(arrayPathMap.invoke(mapping.invoke(null, type, NamingPolicy.CAMEL_CASE)));
        }
    }

    @Test
    public void optionalSecondRenderingRejectsABlankSelectionAndRendersQueryAsWritten() throws Exception {
        final Method render = CosmosContainerExecutor.class.getDeclaredMethod("asWrittenCosmosQuery", Collection.class, Condition.class);
        render.setAccessible(true);
        assertNull(render.invoke(null, List.of("id", " "), null));
        assertNull(render.invoke(null, List.of("id = 'unfinished"), Filters.eq("id", 1)));
        assertNull(render.invoke(null, List.of("id"), Filters.expr("id = 'unfinished")));
        final Object result = render.invoke(null, List.of("id"), Filters.eq("name", "Ada"));
        final Method text = result.getClass().getDeclaredMethod("query");
        text.setAccessible(true);
        assertEquals("SELECT id FROM t c WHERE name = ?", text.invoke(result));
        final Method tails = result.getClass().getDeclaredMethod("copiedTails");
        final Method rawEnd = result.getClass().getDeclaredMethod("rawExpressionEnd", int.class);
        tails.setAccessible(true);
        rawEnd.setAccessible(true);
        assertEquals(List.of(), tails.invoke(result));
        final var withoutRanges = result.getClass().getDeclaredConstructor(String.class, int[].class);
        withoutRanges.setAccessible(true);
        final Object unindexed = withoutRanges.newInstance(text.invoke(result), null);
        assertNull(tails.invoke(unindexed));
        assertEquals(-1, rawEnd.invoke(unindexed, 0));

        final var raw = render.invoke(null, null, Filters.expr("id = '[[x]]' /* [[y]] */ AND EXISTS(SELECT VALUE [id] FROM c) AND [[id]] = 1"));
        assertEquals(List.of("[[id]] = 1"), tails.invoke(raw));

        // A builder that keeps SQL comments must still ignore their brackets when locating the array.
        final String withComment = "SELECT * FROM t c WHERE /* [[x]] */ [[id]] = 2";
        final int[] range = { withComment.indexOf("/*"), withComment.length() };
        assertEquals(List.of("[[id]] = 2"), tails.invoke(withoutRanges.newInstance(withComment, range)));
    }

    @Test
    public void subqueryComparisonSkipsAccessorsAndCommentsButRejectsChangedStringValues() throws Exception {
        final Method check = CosmosContainerExecutor.class.getDeclaredMethod("checkNoCosmosLiteralChangedInSubQuery", String.class, int.class, int.class,
                String.class, int.class, int.class, ImmutableMap.class, NamingPolicy.class);
        check.setAccessible(true);
        final ImmutableMap<String, ColumnInfo> names = ImmutableMap.wrap(Map.of("geo", new ColumnInfo("c[\"geo.city\"]", false)));
        final String written = "(SELECT geo[\"k\"] /* 'x' */ FROM t WHERE t.x = 'New York')";
        final String mapped = written.replace("geo", "c[\"geo.city\"]");
        final String changed = mapped.replace("New York", "new_york");
        assertNull(check.invoke(null, written, 0, written.length(), mapped, 0, mapped.length(), names, NamingPolicy.SNAKE_CASE));

        final InvocationTargetException thrown = assertThrows(InvocationTargetException.class,
                () -> check.invoke(null, written, 0, written.length(), changed, 0, changed.length(), names, NamingPolicy.SNAKE_CASE));
        final IllegalArgumentException error = assertInstanceOf(IllegalArgumentException.class, thrown.getCause());
        assertTrue(error.getMessage().contains("the string literal 'New York': the SQL builder changed it to 'new_york'"), error::getMessage);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', value = { "'x' | 7", "o'clock | o'store", "/* note */ | /* changed */", "word | ?", "id + 1 | id - 1" })
    void incompatibleSubqueryTokensStopComparisonBeforeUnrelatedLiterals(final String before, final String after) throws Exception {
        final Method check = CosmosContainerExecutor.class.getDeclaredMethod("checkNoCosmosLiteralChangedInSubQuery", String.class, int.class, int.class,
                String.class, int.class, int.class, ImmutableMap.class, NamingPolicy.class);
        check.setAccessible(true);
        final String written = "(SELECT " + before + ", 'first' FROM c)";
        final String generated = "(SELECT " + after + ", 'second' FROM c)";
        assertNull(check.invoke(null, written, 0, written.length(), generated, 0, generated.length(), null, NamingPolicy.SNAKE_CASE));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', value = { "? 'x:y' | false", "? ['x:y', 1] : 2 | true", "? [1, 2], other : 3 | false",
            "? x] : other | false", "? {'k':1} : other | true", "? x} : other | false", "? field | false", "? f(x, y) : other | true" })
    void ternaryColonMustBeOutsideTheTrueBranchAndInTheSameExpression(final String expression, final boolean expected) throws Exception {
        final Method match = CosmosContainerExecutor.class.getDeclaredMethod("hasMatchingTernaryColon", String.class, int.class);
        match.setAccessible(true);
        assertEquals(expected, match.invoke(null, expression, 0));
    }

    @Test
    void malformedAliasesAndIdentifierBoundariesAreRecognized() throws Exception {
        final Method single = CosmosContainerExecutor.class.getDeclaredMethod("isSingleSqlQuotedIdentifier", String.class, int.class, int.class);
        final Method quoteEnd = CosmosContainerExecutor.class.getDeclaredMethod("sqlQuotedIdentifierEnd", String.class, int.class, int.class);
        final Method nameEnd = CosmosContainerExecutor.class.getDeclaredMethod("sqlNameEnd", String.class, int.class, int.class);
        single.setAccessible(true);
        quoteEnd.setAccessible(true);
        nameEnd.setAccessible(true);
        final String malformed = "\"one\"two\"";
        assertEquals(false, single.invoke(null, malformed, 0, malformed.length()));
        final String unfinished = "\"one\"\"two";
        assertEquals(unfinished.length(), quoteEnd.invoke(null, unfinished, 0, unfinished.length()));
        for (final String text : List.of("col.[id]", "col.\"id\"", "col.`id`", "col${name}")) {
            assertEquals(3, nameEnd.invoke(null, text, 0, text.length()));
        }
    }

    @Test
    void selectModifiersRequireASelectAndAnIncompletePredicateStaysUnchanged() throws Exception {
        final Method select = CosmosContainerExecutor.class.getDeclaredMethod("endsWithCosmosSelectClauseStart", CharSequence.class, int.class);
        final Method qualified = CosmosContainerExecutor.class.getDeclaredMethod("isQualifiedCosmosName", CharSequence.class, int.class);
        final Method endsWith = CosmosContainerExecutor.class.getDeclaredMethod("endsWith", StringBuilder.class, int.class, String.class);
        final Method rewrite = CosmosContainerExecutor.class.getDeclaredMethod("toCosmosConditionSyntax", SP.class, NamingPolicy.class);
        select.setAccessible(true);
        qualified.setAccessible(true);
        endsWith.setAccessible(true);
        rewrite.setAccessible(true);
        for (final String text : List.of("", "TOP 1 ", "DISTINCT ", "(DISTINCT ")) {
            assertEquals(false, select.invoke(null, text, text.length()), text);
        }
        assertEquals(false, qualified.invoke(null, "city", 0));
        assertEquals(false, endsWith.invoke(null, new StringBuilder("OR"), 2, "XOR"));
        final SP fragment = new SP("x IS NULL", ImmutableList.empty());
        assertEquals(fragment.query(), ((SP) rewrite.invoke(null, fragment, NamingPolicy.CAMEL_CASE)).query());
        assertEquals("SELECT * FROM item c WHERE {IS_NULL(c.id)}", capture(Filters.expr("{id IS NULL}")));
    }

    @Test
    void aSubEntityCannotBeUsedInAnExplicitWhereClauseEither() throws Exception {
        final var error = assertThrows(IllegalArgumentException.class, () -> capture(Filters.where(Filters.isNull("items")), Shipment.class));
        assertTrue(error.getMessage().contains("items"), error::getMessage);
        final Method check = CosmosContainerExecutor.class.getDeclaredMethod("checkNoSubEntityCondition", Class.class, Condition.class);
        check.setAccessible(true);
        assertNull(check.invoke(null, Shipment.class, Filters.where(Filters.isNull("id"))));
    }

    @Test
    void aQuotedArrayPathIsDataAndDoesNotRequireAJoin() {
        for (final String literal : List.of("'it''s items.id'", "'it\\'s items.id'")) {
            executor.streamItems(List.of("CONCAT(" + literal + ", id)"), null, Shipment.class).toList();
            assertTrue(query.getValue().getQueryText().contains("CONCAT(" + literal + ", c.id)"), query.getValue()::getQueryText);
        }
    }

    public static class QuotedItem {
        public String id;
        @Column("c[\"a\\\"b]c\"]")
        public String city;
    }

    @Test
    void malformedStringAfterAMappedPathIsRejectedEvenOnRetry() {
        final String expr = "city = id AND id = 'unfinished __cosmos_mapped_name_";
        final var error = assertThrows(IllegalArgumentException.class, () -> capture(Filters.expr(expr), QuotedItem.class));
        assertTrue(error.getMessage().contains("unterminated quoted literal or identifier"), error::getMessage);
        assertTrue(capture(Filters.expr("city = 'Oslo'"), QuotedItem.class).endsWith("WHERE c[\"a\\\"b]c\"] = 'Oslo'"));
    }

    @Test
    void mixedQuotedPathsAndSqlEscapesAreRestoredAfterRendering() {
        final String sql = capture(Filters.expr("city = '\\'"), QuotedItem.class);
        assertTrue(sql.endsWith("WHERE c[\"a\\\"b]c\"] = '\\'"), sql);
        final String pair = capture(Filters.and(Filters.expr("city = '\\'"), Filters.expr("city != '\\'")), QuotedItem.class);
        assertTrue(pair.contains("c[\"a\\\"b]c\"] = '\\'"), pair);
        assertTrue(pair.contains("c[\"a\\\"b]c\"] != '\\'"), pair);
    }

    private String capture(final Condition condition) {
        return capture(condition, Item.class);
    }

    private String capture(final Condition condition, final Class<?> type) {
        executor.streamItems(condition, type).toList();
        return query.getValue().getQueryText();
    }

    public static class Shipment {
        public String id;
        @Column("m")
        public Map<String, Object> meta;
        public List<Item> items;
    }

    public static class Item {
        public String id;
    }

    @Table("sales orders")
    public static class SpacedTableItem {
        public String id;
    }

    public static class KeywordItem {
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
}
