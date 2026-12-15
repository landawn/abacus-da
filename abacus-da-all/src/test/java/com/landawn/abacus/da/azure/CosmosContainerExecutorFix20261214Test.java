package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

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
 * Regression tests for the Cosmos DB query rendering: a path through a property with a {@code @Column} name is written with that
 * name; the clause keywords of a sub-query written in a raw expression stay keywords; the structured conditions after a nested array
 * literal keep their keywords; the second rendering is made for every subscript whose names the SQL builder copies; a selection that
 * starts with a dot is checked for paths; and {@code NOT x IS TRUE} keeps its meaning.
 */
public class CosmosContainerExecutorFix20261214Test extends MockitoTestBase {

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
        when(container.queryItems(query.capture(), any(), any())).thenReturn((CosmosPagedIterable) rows);
    }

    // ---- a path through a property with a @Column name ---------------------------------------------------------------------------

    /**
     * Regression: a dotted path through a property that is no sub-entity was written by the naming policy alone, so with
     * {@code @Column("m") Map meta} the path {@code meta.k} read {@code c.meta.k}, a member no document has, while {@code meta} on its
     * own is queried as {@code c.m}. The path is written with the column name, in a value condition, a raw expression and a
     * selection, and so is every segment through a bean, by its own {@code @Column} name.
     */
    @Test
    public void testPathThroughPropertyWithColumnNameUsesTheColumnName() {
        for (final NamingPolicy policy : List.of(CAMEL, SNAKE, SCREAMING)) {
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
                    // a bean with a @Column name, and the @Column name of a property of that bean
                    () -> assertEquals("SELECT * FROM " + table + " c WHERE (c.addr." + city + " = @p0) AND (c.addr.zc = @p1)",
                            where(policy, MetaCol.class, Filters.and(Filters.eq("named.city", 1), Filters.eq("named.zipCode", 2)))),
                    () -> assertEquals("SELECT * FROM " + table + " c WHERE c." + (screaming ? "PLAIN" : "plain") + ".zc = @p0",
                            where(policy, MetaCol.class, Filters.eq("plain.zipCode", 1))),
                    // a column name that is no path is the bracket accessor, as on its own
                    () -> assertEquals("SELECT * FROM " + table + " c WHERE c[\"first-name\"]." + k + " = @p0",
                            where(policy, MetaCol.class, Filters.eq("dash.k", 1))),
                    // unchanged: a map without a column name, the column name written by the user, the property on its own
                    () -> assertEquals(
                            "SELECT * FROM " + table + " c WHERE (c." + (screaming ? "OTHER.K" : "other.k") + " = @p0) AND (c." + (screaming ? "M.K" : "m.k")
                                    + " = @p1) AND (c.m = @p2)",
                            where(policy, MetaCol.class, Filters.and(Filters.eq("other.k", 1), Filters.eq("m.k", 2), Filters.eq("meta", 3)))));
        }
    }

    /**
     * Regression: the SQL builder also looks up a whole selected expression as one key before it reads its names, and the path
     * resolution took it for a path, so everything after the first {@code .} went through the naming policy ({@code meta.k = 1}
     * became {@code c.m.k_=c._1} under SNAKE_CASE, {@code named.city = 'new york'} became {@code c.addr.city='NewYork'}). Only a
     * plain dotted name is resolved as a path; the expression is read name by name.
     */
    @Test
    public void testSelectedExpressionThroughColumnNamedRootIsReadNameByName() {
        for (final NamingPolicy policy : List.of(CAMEL, SNAKE, SCREAMING)) {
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

    /**
     * Regression: with a property named {@code c} (the item alias) that has a {@code @Column} name, an alias-qualified name was
     * resolved as a path through that property: {@code c.tags} became {@code c.cc.tags}, also inside a sub-query, and so did a
     * value condition on {@code c.t.k}. A name that starts with the alias is alias-qualified, as before.
     */
    @Test
    public void testAliasQualifiedNamesAreNotPathsThroughPropertyNamedC() {
        assertAll(
                () -> assertEquals("SELECT * FROM cItem c WHERE c.firstName = 'a' AND c.tags = [] AND EXISTS(SELECT value t FROM t IN c.tags)",
                        where(CAMEL, CItem.class, Filters.expr("c.firstName = 'a' AND c.tags = [] AND EXISTS(SELECT VALUE t FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM c_item c WHERE (c.t.k = @p0) AND (c.first_name = @p1)",
                        where(SNAKE, CItem.class, Filters.and(Filters.eq("c.t.k", 1), Filters.eq("c.firstName", 2)))),
                // the property itself is still its column
                () -> assertEquals("SELECT * FROM cItem c WHERE c.cc = @p0", where(CAMEL, CItem.class, Filters.eq("c", 1))));
    }

    /**
     * A property whose name starts with {@code $} or a non-ASCII letter is a path root like any other: its path is written with its
     * {@code @Column} name in a value condition and a selection, as the property on its own is.
     */
    @Test
    public void testPathThroughPropertyNamedWithDollarOrNonAsciiLetterUsesColumnName() {
        assertAll(
                () -> assertEquals("SELECT * FROM dollarItem c WHERE (c.dd = @p0) AND (c.dd.k = @p1) AND (c.ee.k = @p2)",
                        where(CAMEL, DollarItem.class, Filters.and(Filters.eq("$d", 1), Filters.eq("$d.k", 2), Filters.eq("ñm.k", 3)))),
                () -> assertEquals("SELECT VALUE { \"$d.k\": c.dd.k, \"ñm.k\": c.ee.k } FROM dollarItem c", select(CAMEL, DollarItem.class, "$d.k", "ñm.k")));
    }

    // ---- the clause keywords of a sub-query written in a raw expression ----------------------------------------------------------

    /**
     * Regression: inside a sub-query written in a raw expression the SQL builder mapped a clause keyword spelled like a key of its
     * mapping as that property: {@code SELECT value t} became {@code SELECT c["value"] t} for an entity with a property
     * {@code value}, which Cosmos DB runs as a projection with an alias, so {@code ARRAY_CONTAINS(ARRAY(SELECT value t ...), 'a')}
     * silently matched nothing. The keyword is written back in clause position, in conditions and selections, under every naming
     * policy, while the same word as an operand stays the property.
     */
    @Test
    public void testClauseKeywordsOfRawSubQueryStayKeywords() {
        assertAll(
                () -> assertEquals("SELECT * FROM valP c WHERE ARRAY_CONTAINS(ARRAY(SELECT value t FROM t IN c.tags), 'a')",
                        where(CAMEL, ValP.class, Filters.expr("ARRAY_CONTAINS(ARRAY(SELECT value t FROM t IN c.tags), 'a')"))),
                () -> assertEquals("SELECT * FROM val_p c WHERE ARRAY_CONTAINS(ARRAY(SELECT value t FROM t IN c.tags), 'a')",
                        where(SNAKE, ValP.class, Filters.expr("ARRAY_CONTAINS(ARRAY(SELECT value t FROM t IN c.tags), 'a')"))),
                () -> assertEquals("SELECT * FROM VAL_P c WHERE ARRAY_CONTAINS(ARRAY(SELECT VALUE T FROM T IN c.TAGS), 'a')",
                        where(SCREAMING, ValP.class, Filters.expr("ARRAY_CONTAINS(ARRAY(SELECT VALUE t FROM t IN c.tags), 'a')"))),
                // an operand named so stays the property
                () -> assertEquals("SELECT * FROM valP c WHERE EXISTS(SELECT value t FROM t IN c.tags WHERE t = c[\"value\"])",
                        where(CAMEL, ValP.class, Filters.expr("EXISTS(SELECT value t FROM t IN c.tags WHERE t = value)"))),
                () -> assertEquals(
                        "SELECT VALUE { \"id\": c.id, \"ARRAY(SELECT value t FROM t IN c.tags)\": ARRAY(SELECT value t FROM t IN c.tags) } FROM valP c",
                        select(CAMEL, ValP.class, "id", "ARRAY(SELECT value t FROM t IN c.tags)")),
                // a @Column named like a keyword, under every naming policy, with TOP and a scalar sub-query
                () -> assertEquals("SELECT * FROM kwColV c WHERE EXISTS(SELECT VALUE t FROM t IN c.tags) AND (SELECT VALUE COUNT(1) FROM t IN c.tags) > 1",
                        where(CAMEL, KwColV.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags) AND (SELECT VALUE COUNT(1) FROM t IN c.tags) > 1"))),
                () -> assertEquals("SELECT * FROM kw_col_v c WHERE ARRAY_LENGTH(ARRAY(SELECT TOP 1 VALUE t FROM t IN c.tags)) = 1",
                        where(SNAKE, KwColV.class, Filters.expr("ARRAY_LENGTH(ARRAY(SELECT TOP 1 VALUE t FROM t IN c.tags)) = 1"))),
                () -> assertEquals("SELECT * FROM KW_COL_V c WHERE EXISTS(SELECT VALUE T FROM T IN c.TAGS)",
                        where(SCREAMING, KwColV.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags)"))),
                // IN of the FROM clause with a property named in
                () -> assertEquals("SELECT * FROM IN_ITEM c WHERE EXISTS(SELECT VALUE T FROM T IN c.TAGS)",
                        where(SCREAMING, InItem.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags)"))));
    }

    /**
     * Where the generated query cannot be read side by side with the query as written (here: a column name holding a quote), a
     * sub-query whose clause keyword the SQL builder may have mapped is rejected rather than sent silently wrong.
     */
    @Test
    public void testSubQueryWithMappedKeywordThatCannotBeRestoredIsRejected() {
        final String message = assertThrows(IllegalArgumentException.class,
                () -> where(CAMEL, ValClock.class, Filters.expr("[o'clock] = tags AND ARRAY_CONTAINS(ARRAY(SELECT value t FROM t IN c.tags), 'a')")))
                        .getMessage();

        assertTrue(message
                .startsWith("Cannot send the sub-query '(SELECT value t FROM t IN c.tags)' as written: ValClock has a property or column spelled" + " 'value'")
                && message.endsWith("Supply the sub-query through Filters.subQuery(...), whose text the SQL builder sends as written"), message);
    }

    /**
     * Regression: where the sub-query cannot be read side by side, every word spelled like a key of the mapping was rejected, also
     * an operand: {@code WHERE t = value} on an entity with a property {@code value}, which the SQL builder maps right and which had
     * been sent as {@code t = c["value"]}. Only a keyword in clause position is rejected.
     */
    @Test
    public void testOperandNamedLikeClauseKeywordPassesWhereSubQueryCannotBeRead() {
        assertAll(
                () -> assertEquals(
                        "SELECT * FROM vk c WHERE [c[\"o'clock\"]] = c.tags AND EXISTS(SELECT value t FROM t IN c.tags WHERE t = c[\"value\"]"
                                + " AND t > c[\"order\"])",
                        where(CAMEL, VK.class, Filters.expr("[o'clock] = tags AND EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t = value AND t > order)"))),
                // a keyword in clause position spelled like a key is still rejected there
                () -> assertTrue(assertThrows(IllegalArgumentException.class,
                        () -> where(CAMEL, VK.class, Filters.expr("[o'clock] = tags AND EXISTS(SELECT value t FROM t IN c.tags WHERE t = value)"))).getMessage()
                                .startsWith("Cannot send the sub-query '(SELECT value t FROM t IN c.tags WHERE t = value)' as written: VK has a property or"
                                        + " column spelled 'value'")));
    }

    /**
     * Regression: the count of {@code TOP n} was taken for a complete operand, so a word after it was read as a clause keyword in
     * clause position and written back bare: {@code SELECT TOP 1 in} for an entity with a property {@code in}, a syntax error.
     */
    @Test
    public void testWordAfterTopCountIsTheProjection() {
        assertEquals("SELECT * FROM k1 c WHERE EXISTS(SELECT TOP 1 c[\"in\"] FROM t IN c.tags)",
                where(CAMEL, K1.class, Filters.expr("EXISTS(SELECT TOP 1 in FROM t IN c.tags)")));
    }

    /**
     * Guard: for each word of a sub-query written back as a keyword, the keywords before it were walked back over, so a long run of
     * words named like the keyword {@code VALUE} (a property {@code value}) took time quadratic in its length (24 seconds for
     * 20,000). Each keyword that opens a projection is read once now.
     */
    @Test
    public void testRunOfWordsNamedLikeProjectionKeywordIsReadInLinearTime() {
        final Condition condition = Filters.expr("EXISTS(SELECT " + "value ".repeat(30_000) + "t FROM t IN c.tags)");
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, CAMEL);

        final String text = org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(java.time.Duration.ofSeconds(15), () -> {
            executor.streamItems(condition, K1.class).toList();
            return query.getValue().getQueryText();
        });

        assertTrue(text.startsWith("SELECT * FROM k1 c WHERE EXISTS(SELECT value c[\"value\"] c[\"value\"]") && text.endsWith(" t FROM t IN c.tags)"),
                () -> text.substring(0, 80));
    }

    // ---- structured conditions after a nested array literal ----------------------------------------------------------------------

    /**
     * Regression: after a nested array literal ({@code [[x]]}) the text the SQL builder copies as written was taken to run to the end
     * of the condition, so the keywords it writes for the structured conditions after the raw expression were mapped as the
     * properties named like them ({@code BETWEEN ? c["AND"] ?}, {@code c.x c.IS null}), or, where the query could not be read side by
     * side, rejected ("Cannot map 'AND'"). The copied text ends where the raw expression ends.
     */
    @Test
    public void testStructuredConditionsAfterNestedArrayLiteralKeepTheirKeywords() {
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

        // the same where the two renderings cannot be read side by side (a column name holding a quote)
        assertEquals("SELECT * FROM ukc c WHERE ([[c.x]] = c.tags) AND ([c[\"o'clock\"]] = c.tags) AND (c.x BETWEEN @p0 AND @p1)",
                where(CAMEL, UKC.class, Filters.and(Filters.expr("[[x]] = tags"), Filters.expr("[o'clock] = tags"), Filters.between("x", 1, 2))));
    }

    // ---- the second rendering for every subscript whose names the builder copies --------------------------------------------------

    /**
     * Regression: the second rendering was skipped for a subscript glued to a name the SQL builder converts, but the builder copies
     * such a subscript's interior as written when the character before the {@code [} is no letter, digit, {@code _} or {@code $} (a
     * combining accent, a soft hyphen), when it holds a comment, when it is nested 8 or more deep, or when it is never closed, so
     * the names in it were sent unmapped.
     */
    @Test
    public void testNamesInSubscriptsTheBuilderCopiesAreMapped() {
        assertAll(() -> assertEquals("SELECT * FROM q c WHERE c.tags[c.foo_bar  ] = 1", where(SNAKE, Q.class, Filters.expr("tags[fooBar /* c */] = 1"))),
                () -> assertEquals("SELECT * FROM Q c WHERE c.TAGS[c.FOO_BAR  \n] = 1", where(SCREAMING, Q.class, Filters.expr("tags[fooBar -- c\n] = 1"))),
                () -> assertEquals("SELECT * FROM q c WHERE c[\"café\"][c.foo_bar] = 1", where(SNAKE, Q.class, Filters.expr("café[fooBar] = 1"))),
                () -> assertEquals("SELECT * FROM q c WHERE c[\"a­\"][c.foo_bar] = 1", where(SNAKE, Q.class, Filters.expr("a­[fooBar] = 1"))),
                () -> assertEquals("SELECT * FROM q c WHERE " + "c.meta[".repeat(9) + "c.foo_bar" + "]".repeat(9) + " = 1",
                        where(SNAKE, Q.class, Filters.expr("meta[".repeat(9) + "fooBar" + "]".repeat(9) + " = 1"))),
                () -> assertEquals("SELECT * FROM q c WHERE c.tags[c.foo_bar = 1", where(SNAKE, Q.class, Filters.expr("tags[fooBar = 1"))),
                () -> assertEquals("SELECT VALUE { \"id\": c.id, \"café[fooBar]\": c[\"café\"][c.foo_bar] } FROM q c",
                        select(SNAKE, Q.class, "id", "café[fooBar]")),
                // unchanged: a subscript the builder renders itself
                () -> assertEquals("SELECT * FROM q c WHERE c.tags[c.foo_bar] = 1", where(SNAKE, Q.class, Filters.expr("tags[fooBar] = 1"))));
    }

    // ---- a selection that starts with a dot ---------------------------------------------------------------------------------------

    /**
     * Regression: a selection that starts with a dot (a number such as {@code .5}) skipped the path checks, so
     * {@code ".5 + homeAddress.city"} was sent although {@code "homeAddress.city + .5"} is rejected, and {@code ".5 + homes.city"} got
     * the rejection worded for a condition.
     */
    @Test
    public void testSelectionStartingWithDotIsCheckedForPaths() {
        assertAll(
                () -> assertTrue(selectionRejection(CAMEL, SS.class, ".5 + homeAddress.city")
                        .startsWith("Cannot select '.5 + homeAddress.city': property 'homeAddress' of SS is a bean-typed (sub-entity) property")),
                () -> assertEquals("Cannot select '.5 + homes.city': property 'homes' of SS is a collection or array of beans, and a path through an array"
                        + " has no value in Cosmos DB, so the projection would silently yield no value. Select the array itself with the bracket accessor,"
                        + " c[\"homes\"], and read the members from its elements", selectionRejection(CAMEL, SS.class, ".5 + homes.city")),
                () -> assertTrue(selectionRejection(SNAKE, SS.class, ".5 + arr.city").startsWith("Cannot select '.5 + arr.city': property 'arr' of SS")));
    }

    // ---- NOT x IS TRUE -------------------------------------------------------------------------------------------------------------

    /**
     * Regression: {@code NOT x IS TRUE}, which SQL reads as {@code NOT (x IS TRUE)}, became {@code NOT c.x = true}, which Cosmos DB
     * reads as {@code (NOT c.x) = true}, silently dropping the items whose {@code x} is null, missing or not a Boolean. The comparison
     * is parenthesised after a unary {@code NOT}; elsewhere it binds as before.
     */
    @Test
    public void testIsTrueTestAfterNotIsParenthesised() {
        assertAll(() -> assertEquals("SELECT * FROM b c WHERE NOT (c.x = true)", where(CAMEL, B.class, Filters.expr("NOT x IS TRUE"))),
                () -> assertEquals("SELECT * FROM B c WHERE NOT (c.X = false)", where(SCREAMING, B.class, Filters.expr("NOT x IS FALSE"))),
                () -> assertEquals("SELECT * FROM b c WHERE c.a > 1 AND NOT (c.x != true) OR not (c.x != false)",
                        where(SNAKE, B.class, Filters.expr("a > 1 AND NOT x IS NOT TRUE OR not x is not false"))),
                () -> assertEquals("SELECT * FROM b c WHERE NOT((c.x) = true)", where(CAMEL, B.class, Filters.expr("NOT(x) IS TRUE"))),
                () -> assertEquals("SELECT * FROM b c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE NOT (t = @p0) AND NOT (t.a != @p1))",
                        where(CAMEL, B.class,
                                Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE NOT t IS ? AND NOT t.a IS NOT ?", List.of(true, 1))))),
                // unchanged: IS NULL after NOT is a function call, a comparison operand, a structured negation
                () -> assertEquals("SELECT * FROM b c WHERE NOT IS_NULL(c.x) AND NOT NOT IS_NULL(c.a)",
                        where(CAMEL, B.class, Filters.expr("NOT x IS NULL AND NOT a IS NOT NULL"))),
                () -> assertEquals("SELECT * FROM b c WHERE c.a = c.x = true", where(CAMEL, B.class, Filters.expr("a = x IS TRUE"))),
                () -> assertEquals("SELECT * FROM b c WHERE NOT (c.x = true)", where(CAMEL, B.class, Filters.not(Filters.isTrue("x")))));
    }

    @Test
    public void memberAfterASpacedDotIsNotQualifiedTwice() {
        assertEquals("SELECT * FROM q c WHERE c.meta . firstName = c.id", where(CAMEL, Q.class, Filters.expr("meta . c.firstName = id")));
        assertEquals("SELECT * FROM q c WHERE c.meta. firstName = c.id", where(CAMEL, Q.class, Filters.expr("meta. c.firstName = id")));
    }

    @Test
    public void bracketedMembersAndObjectKeysKeepTheirOwnNamingRules() {
        assertEquals("SELECT * FROM q c WHERE c.meta [\"k\"].first_name = [c.foo_bar]",
                where(SNAKE, Q.class, Filters.expr("meta [\"k\"].firstName = [fooBar]")));
        assertEquals("SELECT * FROM q c WHERE c.meta [\"k\"].name = [c.foo_bar]", where(SNAKE, Q.class, Filters.expr("meta [\"k\"].name = [fooBar]")));
        assertEquals("SELECT * FROM q c WHERE EXISTS(SELECT value {id: t, fooBar: t} FROM t IN c.tags)",
                where(CAMEL, Q.class, Filters.expr("EXISTS(SELECT VALUE {c.id: t, c.fooBar: t} FROM t IN c.tags)")));
    }

    @Test
    public void fallbackRestoresTheOuterClauseContextAfterDeeplyNestedSubqueries() {
        // A quote in a column name prevents a side-by-side read of the two renderings. The fallback
        // still has to distinguish a clause from an operand after returning from the nested queries.
        final String nested = "(SELECT * FROM t WHERE EXISTS".repeat(6) + "(SELECT * FROM t WHERE t.x = 'order')" + ")".repeat(6);
        final String subQuery = "(SELECT * FROM t WHERE EXISTS" + nested + " AND (t.x = order) order BY t.x)";
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> where(CAMEL, VK.class, Filters.expr("[o'clock] = tags AND EXISTS" + subQuery)));

        assertTrue(ex.getMessage().startsWith("Cannot send the sub-query '" + subQuery + "' as written: VK has a property or column spelled 'order'"),
                ex::getMessage);
    }

    private String selectionRejection(final NamingPolicy namingPolicy, final Class<?> type, final String selection) {
        return assertThrows(IllegalArgumentException.class,
                () -> new CosmosContainerExecutor(container, namingPolicy).streamItems(List.of("id", selection), null, type)).getMessage();
    }

    private String where(final NamingPolicy namingPolicy, final Class<?> type, final Condition condition) {
        return queryText(namingPolicy, type, null, condition);
    }

    private String select(final NamingPolicy namingPolicy, final Class<?> type, final String... selectPropNames) {
        return queryText(namingPolicy, type, List.of(selectPropNames), null);
    }

    private String queryText(final NamingPolicy namingPolicy, final Class<?> type, final List<String> selectPropNames, final Condition condition) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(selectPropNames, condition, type).toList();

        return query.getValue().getQueryText();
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

    public static class ValP {
        public String id;
        public Integer value;
        public List<String> tags;
    }

    public static class ValClock {
        public String id;
        public Integer value;
        public List<String> tags;
        @Column("o'clock")
        public String clock;
    }

    public static class KwColV {
        public String id;
        @Column("VALUE")
        public Integer val;
        public List<String> tags;
    }

    public static class InItem {
        public String id;
        public Integer in;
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

    public static class Addr {
        public String city;
    }

    public static class SS {
        public String id;
        public Addr homeAddress;
        public List<Addr> homes;
        public Addr[] arr;
    }

    public static class B {
        public String id;
        public Boolean x;
        public Integer a;
    }
}
