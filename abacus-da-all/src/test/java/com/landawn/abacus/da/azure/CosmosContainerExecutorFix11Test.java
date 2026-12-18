package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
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
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Tests for numeric column names, comments in raw sub-query text, backslashes in the SQL builder's quoted aliases, the NOT-before-a-sign
 * rule in every operand position, IS NULL operands in a sub-query projection, IS tests glued to the operand or spaced by other
 * whitespace, FROM sources that are not plain identifiers, and JSON escaping of projection keys and column names.
 */
public class CosmosContainerExecutorFix11Test extends MockitoTestBase {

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

    /**
     * With {@code @Column("2023")}, a bare number in raw text ({@code year = 2023}, a selected {@code year + 2023}, sub-query text)
     * was rewritten to the field {@code c["2023"]}, silently comparing against another field. A bare number stays the number; the
     * property itself, which the SQL builder writes after the alias ({@code c.2023}), is still the column.
     */
    @Test
    public void testNumericColumnNameDoesNotCaptureNumberLiterals() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, YearlyItem.class, null, Filters.and(Filters.eq("id", "1"), Filters.expr("year = 2023")),
                        "SELECT * FROM yearlyItem c WHERE (c.id = @p0) AND (c.year = 2023)", List.of("1")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, YearlyItem.class, List.of("year + 2023"), null,
                        "SELECT VALUE { \"year + 2023\": c.year + 2023 } FROM yearlyItem c", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, YearlyItem.class, null,
                        Filters.and(Filters.eq("id", "1"),
                                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.year = 2023 AND t.n = ?", List.of(1)))),
                        "SELECT * FROM yearlyItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t.year = 2023 AND t.n = @p1))",
                        List.of("1", 1)),
                // a signed or fractional numeric column name does not capture the literal either
                () -> assertQuery(NamingPolicy.CAMEL_CASE, YearlyItem.class, null, Filters.expr("year = -1 OR year > 1.5 OR year < .5"),
                        "SELECT * FROM yearlyItem c WHERE c.year = -1 OR c.year > 1.5 OR c.year < .5", List.of()),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, YearlyItem.class, null, Filters.expr("year = 2023"),
                        "SELECT * FROM yearly_item c WHERE c.year = 2023", List.of()),
                // the properties are still their columns, in conditions and selections, under every naming policy
                () -> assertQuery(NamingPolicy.CAMEL_CASE, YearlyItem.class, List.of("y2023", "minusOne"),
                        Filters.and(Filters.eq("y2023", 1), Filters.eq("minusOne", 2)),
                        "SELECT VALUE { \"y2023\": c[\"2023\"], \"minusOne\": c[\"-1\"] } FROM yearlyItem c WHERE (c[\"2023\"] = @p0) AND (c[\"-1\"] = @p1)",
                        List.of(1, 2)),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, YearlyItem.class, List.of("y2023"), Filters.eq("y2023", 1),
                        "SELECT VALUE { \"y2023\": c[\"2023\"] } FROM yearly_item c WHERE c[\"2023\"] = @p0", List.of(1)),
                () -> assertQuery(NamingPolicy.SCREAMING_SNAKE_CASE, YearlyItem.class, null, Filters.and(Filters.eq("y2023", 1), Filters.expr("YEAR = 2023")),
                        "SELECT * FROM YEARLY_ITEM c WHERE (c[\"2023\"] = @p0) AND (c.YEAR = 2023)", List.of(1)),
                // a column name that starts with a digit but is no number is still the column, also when spelled bare
                () -> assertQuery(NamingPolicy.CAMEL_CASE, YearlyItem.class, null, Filters.and(Filters.eq("total", 1), Filters.expr("2023 sum > 0")),
                        "SELECT * FROM yearlyItem c WHERE (c[\"2023 sum\"] = @p0) AND (c[\"2023 sum\"] > 0)", List.of(1)),
                // a longer number is never cut at the column name
                () -> assertQuery(NamingPolicy.CAMEL_CASE, YearlyItem.class, null, Filters.expr("year IN (12023, 20235, 2023.5)"),
                        "SELECT * FROM yearlyItem c WHERE c.year IN (12023, 20235, 2023.5)", List.of()),
                // an exponent form is written after the alias too
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalNameItem.class, List.of("big"), Filters.and(Filters.eq("big", 1), Filters.expr("x = 1e5")),
                        "SELECT VALUE { \"big\": c[\"1e5\"] } FROM decimalNameItem c WHERE (c[\"1e5\"] = @p0) AND (c.x = 1e5)", List.of(1)));
    }

    /**
     * A numeric column name holding a {@code .} or {@code +} ({@code 1.5}, {@code .5}, {@code 1.}, {@code +7}), which the SQL builder
     * would write bare, is the column for its own property: the property's conditions, IS NULL test and selection read the field, not
     * the number. The same text written in a raw expression is the number, like every other number (it was the field
     * {@code c["1.5"]} before 2026-11-21), and the property name there is the column.
     */
    @Test
    public void testNumericColumnNameWithDotOrPlusIsTheColumnOnlyForItsProperty() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalNameItem.class, List.of("rate", "half", "one", "plus7"),
                        Filters.and(Filters.eq("rate", 1), Filters.eq("half", 2), Filters.eq("one", 3), Filters.eq("plus7", 4)),
                        "SELECT VALUE { \"rate\": c[\"1.5\"], \"half\": c[\".5\"], \"one\": c[\"1.\"], \"plus7\": c[\"+7\"] } FROM decimalNameItem c"
                                + " WHERE (c[\"1.5\"] = @p0) AND (c[\".5\"] = @p1) AND (c[\"1.\"] = @p2) AND (c[\"+7\"] = @p3)",
                        List.of(1, 2, 3, 4)),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, DecimalNameItem.class, null, Filters.and(Filters.isNull("rate"), Filters.isNotNull("plus7")),
                        "SELECT * FROM decimal_name_item c WHERE (IS_NULL(c[\"1.5\"])) AND (NOT IS_NULL(c[\"+7\"]))", List.of()),
                () -> assertQuery(NamingPolicy.SCREAMING_SNAKE_CASE, DecimalNameItem.class, List.of("half"), Filters.in("half", List.of(1, 2)),
                        "SELECT VALUE { \"half\": c[\".5\"] } FROM DECIMAL_NAME_ITEM c WHERE c[\".5\"] IN (@p0, @p1)", List.of(1, 2)),
                // a number in a raw expression is the number in every form, and the property name is the column
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalNameItem.class, null, Filters.expr("x > 1.5 OR x > 1.50 OR x > .5 OR x > +7"),
                        "SELECT * FROM decimalNameItem c WHERE c.x > 1.5 OR c.x > 1.50 OR c.x > .5 OR c.x > +7", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalNameItem.class, null, Filters.expr("rate > 1.5 AND c.half < .5"),
                        "SELECT * FROM decimalNameItem c WHERE c[\"1.5\"] > 1.5 AND c[\".5\"] < .5", List.of()));
    }

    /** The numeric-literal shapes, and those of them the SQL builder writes after the alias. */
    @Test
    public void testIsCosmosNumericLiteral() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("isCosmosNumericLiteral", String.class);
        method.setAccessible(true);
        final Method qualified = CosmosContainerExecutor.class.getDeclaredMethod("isAliasQualifiedCosmosNumber", String.class);
        qualified.setAccessible(true);

        for (final String number : List.of("2023", "0", "007", "-1", "1e3", "1E-3", "-1e5")) {
            assertEquals(Boolean.TRUE, method.invoke(null, number), number);
            assertEquals(Boolean.TRUE, qualified.invoke(null, number), number);
        }

        for (final String number : List.of("1.5", ".5", "1.", "+2", "1e+5", "-2.5e+10", "-1.5")) {
            assertEquals(Boolean.TRUE, method.invoke(null, number), number);
            assertEquals(Boolean.FALSE, qualified.invoke(null, number), number);
        }

        for (final String name : List.of("", "-", ".", "+.", "1a", "2023 total", "1e", "1e+", "e3", "1.2.3", "1-2", "x1", "--1", "0x10")) {
            assertEquals(Boolean.FALSE, method.invoke(null, name), name);
            assertEquals(Boolean.FALSE, qualified.invoke(null, name), name);
        }
    }

    /**
     * A comment in raw sub-query text was read as query text: a {@code ?} in it was counted as a placeholder, so a sub-query whose
     * bindings abacus-query had accepted failed with "Query parameter count mismatch". Each comment is removed (replaced with one
     * space) before any rewrite, so the placeholders bind exactly as abacus-query counted them.
     */
    @Test
    public void testQuestionMarkInsideSubQueryCommentIsNoPlaceholder() {
        assertAll(() -> assertSubQuery("t.h = ? /* was t.h = ? */", List.of("a"), "t.h = @p0  "),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, null,
                        Filters.and(Filters.eq("id", 1), Filters.exists(Filters.subQuery(SUB_QUERY + "t.h = ? /* was t.h = ? */", List.of("a")))),
                        "SELECT * FROM plainItem c WHERE (c.id = @p0) AND (EXISTS (" + SUB_QUERY + "t.h = @p1  ))", List.of(1, "a")),
                () -> assertSubQuery("t.h = ? -- or t.g = ?\n", List.of("a"), "t.h = @p0  \n"),
                // placeholders after a comment are still counted and numbered in order
                () -> assertSubQuery("t.h = ? /* ? */ AND t.g = ?", List.of("a", "b"), "t.h = @p0   AND t.g = @p1"),
                () -> assertSubQuery("t.h = ? -- ? ?\nAND t.g = ?", List.of("a", "b"), "t.h = @p0  \nAND t.g = @p1"),
                () -> assertSubQuery("t.h = ?/*?*/AND t.g = ?", List.of("a", "b"), "t.h = @p0 AND t.g = @p1"),
                // A lone carriage return ends the comment in older abacus-query; newer abacus-query rejects it when a
                // later parameter would be inside the comment where only a line feed ends it. Both are acceptable here;
                // the CRLF form is unambiguous and still runs.
                () -> {
                    try {
                        assertSubQuery("t.h = ? --?\r AND t.g = ?", List.of("a", "b"), "t.h = @p0  \r AND t.g = @p1\n");
                    } catch (final IllegalArgumentException e) {
                        assertTrue(e.getMessage().contains("Ambiguous '--' line comment ended by a lone carriage return"), e.getMessage());
                    }
                }, () -> assertSubQuery("t.h = ? --?\r\n AND t.g = ?", List.of("a", "b"), "t.h = @p0  \r\n AND t.g = @p1"),
                // a comment-only tail without a line break
                () -> assertSubQuery("t.h = ? -- the end", List.of("a"), "t.h = @p0  \n"),
                // "--" starts a comment outside a string literal also without a space ("a --1"), as abacus-query reads it
                () -> assertSubQuery("t.h --1\n AND t.g = ?", List.of("b"), "t.h  \n AND t.g = @p0"));
    }

    /**
     * A quote, IS NULL test, reserved name or ternary {@code ?} inside a comment was read by the later rewrites: a quote opened a string
     * literal that hid the rest of the query ({@code -- don't} left {@code t.y IS NULL} unconverted and {@code t.value} unescaped), an
     * IS NULL in a comment wrapped part of it ({@code IS_NULL(@p0 /* x)}), and a comment before a ternary {@code ?} made it a
     * placeholder.
     */
    @Test
    public void testCommentsAreRemovedBeforeEveryRewrite() {
        assertAll(() -> assertSubQuery("t.h = ? -- don't\n AND t.y IS NULL AND t.g = ?", List.of("a", "b"), "t.h = @p0  \n AND IS_NULL(t.y) AND t.g = @p1"),
                () -> assertSubQuery("t.h = ? /* it's */ AND t.y IS NULL AND t.g = ?", List.of("a", "b"), "t.h = @p0   AND IS_NULL(t.y) AND t.g = @p1"),
                () -> assertSubQuery("t.h = ? /* it's */ AND t.value = ?", List.of("a", "b"), "t.h = @p0   AND t[\"value\"] = @p1"),
                () -> assertSubQuery("t.h = ? -- \"q\n AND t.order = ?", List.of("a", "b"), "t.h = @p0  \n AND t[\"order\"] = @p1"),
                () -> assertSubQuery("t.h = ? /* x IS NULL */ AND t.g = ?", List.of("a", "b"), "t.h = @p0   AND t.g = @p1"),
                () -> assertSubQuery("t.h = ? -- t.x IS NULL\n AND t.g = ?", List.of("a", "b"), "t.h = @p0  \n AND t.g = @p1"),
                () -> assertSubQuery("t.a = ? AND (t.f /* x */ ? 1 : 0) = 1", List.of("a"), "t.a = @p0 AND (t.f   ? 1 : 0) = 1"),
                () -> assertSubQuery("t.a = ? AND (t.f ? -- c\n 1 : 0) = 1", List.of("a"), "t.a = @p0 AND (t.f ?  \n 1 : 0) = 1"),
                // an unsupported IS test inside a comment is no test
                () -> assertSubQuery("t.h = ? /* IS NaN */ AND t.g = ?", List.of("a", "b"), "t.h = @p0   AND t.g = @p1"));
    }

    /**
     * Comment markers that are no comment are kept: inside a string literal, a bracket accessor's string, the SQL builder's quoted
     * alias, and a column name the SQL builder emits verbatim ({@code @Column("a--b")} as {@code c.a--b}).
     */
    @Test
    public void testCommentMarkersThatAreNoCommentAreKept() {
        assertAll(
                () -> assertSubQuery("t.h = '-- x' AND t[\"a--b\"] = ? AND t.g = \"/* y */\"", List.of("a"),
                        "t.h = '-- x' AND t[\"a--b\"] = @p0 AND t.g = \"/* y */\""),
                // (abacus-query, which has no backslash escapes, appends a line feed to this text)
                () -> assertSubQuery("t.h = 'it''s -- ?' AND t.g = 'x\\'-- ?' AND t.k = ?", List.of("a"),
                        "t.h = 'it''s -- ?' AND t.g = 'x\\'-- ?' AND t.k = @p0\n"),
                // a single '-' or '/' is an operator
                () -> assertSubQuery("t.h - ? / ? = 1 AND t.g = - -1", List.of(1, 2), "t.h - @p0 / @p1 = 1 AND t.g = - -1"),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, CommentColumnItem.class, List.of("ab", "pq", "x"),
                        Filters.and(Filters.eq("ab", "q"), Filters.in("pq", List.of(1, 2))),
                        "SELECT VALUE { \"ab\": c[\"a--b\"], \"pq\": c[\"p/*q\"], \"x\": c.x } FROM commentColumnItem c"
                                + " WHERE (c[\"a--b\"] = @p0) AND (c[\"p/*q\"] IN (@p1, @p2))",
                        List.of("q", 1, 2)),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, List.of("CONCAT(name, \"--\")", "x"), Filters.eq("x", "1"),
                        "SELECT VALUE { \"CONCAT(name, \\\"--\\\")\": CONCAT(c.name, \"--\"), \"x\": c.x } FROM plainItem c WHERE c.x = @p0", List.of("1")));
    }

    /** The comment removal of the column-name pass on its own: comment forms, an unterminated block comment, the FROM source. */
    @Test
    public void testColumnNamePassRemovesComments() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("rewriteCosmosColumnNames", String.class, List.class, String.class, boolean.class,
                boolean.class);
        method.setAccessible(true);

        assertAll(() -> assertEquals("a = ?  ", method.invoke(null, "a = ? /* ? */", null, null, false, true)),
                () -> assertEquals("a = ?  ", method.invoke(null, "a = ? /* ? ", null, null, false, true)),
                () -> assertEquals("a = ?  ", method.invoke(null, "a = ? -- ?", null, null, false, true)),
                () -> assertEquals("a = ?   AND b = ?", method.invoke(null, "a = ? /**/ AND b = ?", null, null, false, true)),
                // not nested: the first "*/" ends the comment
                () -> assertEquals("a = ?   ? */ AND b = ?", method.invoke(null, "a = ? /* /* ? */ ? */ AND b = ?", null, null, false, true)),
                () -> assertEquals("SELECT * FROM a--b c WHERE c[\"x-1\"] = 1  ",
                        method.invoke(null, "SELECT * FROM a--b c WHERE x-1 = 1 -- x-1", List.of("x-1"), " FROM a--b c", false, true)),
                // without comment removal (a selected text) the text is kept
                () -> assertEquals("a = ? /* ? */", method.invoke(null, "a = ? /* ? */", null, null, false, false)));
    }

    /**
     * A backslash inside the SQL builder's quoted alias ({@code AS "CONCAT(name,""\"""")"}, where a quote is escaped by doubling
     * and {@code \} is an ordinary character) was read as a JSON escape that skipped the closing quote, so FROM was never found and
     * the selection failed with "Unexpected generated SELECT query".
     */
    @Test
    public void testBackslashInsideQuotedAliasKeepsTheScannersInSync() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, List.of("CONCAT(name,\"\\\"\")"), null,
                        "SELECT VALUE { \"CONCAT(name,\\\"\\\\\\\"\\\")\": CONCAT(c.name,\"\\\"\") } FROM plainItem c", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, List.of("CONCAT(name,\"\\\"\")", "x"), Filters.eq("x", "1"),
                        "SELECT VALUE { \"CONCAT(name,\\\"\\\\\\\"\\\")\": CONCAT(c.name,\"\\\"\"), \"x\": c.x } FROM plainItem c WHERE c.x = @p0",
                        List.of("1")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, List.of("REPLACE(name, \"\\\"\", \"\")", "x"), null,
                        "SELECT VALUE { \"REPLACE(name, \\\"\\\\\\\"\\\", \\\"\\\")\": REPLACE(c.name, \"\\\"\", \"\"), \"x\": c.x } FROM plainItem c",
                        List.of()),
                // neighbours: an escaped backslash, and a backslash before another character
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, List.of("CONCAT(name,\"\\\\\")"), null,
                        "SELECT VALUE { \"CONCAT(name,\\\"\\\\\\\\\\\")\": CONCAT(c.name,\"\\\\\") } FROM plainItem c", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, List.of("CONCAT(name,\"a\\b\")"), null,
                        "SELECT VALUE { \"CONCAT(name,\\\"a\\\\b\\\")\": CONCAT(c.name,\"a\\b\") } FROM plainItem c", List.of()),
                // the column-name rewrite after such an alias still reaches the later selection and the condition
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DashItem.class, List.of("CONCAT(name,\"\\\"\")", "fn"), Filters.eq("fn", "q"),
                        "SELECT VALUE { \"CONCAT(name,\\\"\\\\\\\"\\\")\": CONCAT(c.name,\"\\\"\"), \"fn\": c[\"first-name\"] } FROM dashItem c"
                                + " WHERE c[\"first-name\"] = @p0",
                        List.of("q")));
    }

    /** The IS-test guard still sees a test after such an alias, so the documented rejection is reported, not a projection failure. */
    @Test
    public void testIsNanAfterBackslashAliasIsStillRejected() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE)
                .streamItems(List.of("CONCAT(name,\"\\\"\")"), Filters.isNaN("bits"), PlainItem.class));

        assertTrue(e.getMessage().startsWith("Cosmos DB for NoSQL has no 'IS NAN' test"), e.getMessage());
    }

    /** The column-name rewrite on its own reads the alias as a SQL identifier, so the column after it is rewritten. */
    @Test
    public void testColumnRewriteAfterBackslashAlias() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("rewriteCosmosColumnNames", String.class, List.class, String.class, boolean.class,
                boolean.class);
        method.setAccessible(true);
        final String sql = "SELECT CONCAT(c.name,\"\\\"\") AS \"CONCAT(name,\"\"\\\"\"\"\")\", c.first-name AS \"fn\" FROM dashItem c";

        assertEquals("SELECT CONCAT(c.name,\"\\\"\") AS \"CONCAT(name,\"\"\\\"\"\"\")\", c[\"first-name\"] AS \"fn\" FROM dashItem c",
                method.invoke(null, sql, List.of("first-name"), " FROM dashItem c", false, true));
        // a comment marker inside such an alias is text
        assertEquals("SELECT c.x AS \"x\\\"\"--\" FROM dashItem c",
                method.invoke(null, "SELECT c.x AS \"x\\\"\"--\" FROM dashItem c", null, null, false, true));
    }

    /**
     * NOT before a sign or decimal literal, for an entity without a property {@code not}: after a ternary or object-literal {@code :}
     * and after a {@code [} it is the logical keyword (those positions start a negated predicate too), right after an arithmetic,
     * comparison or {@code ?} operator a field named not, and before a decimal literal always the keyword ({@code x = not .5} was
     * {@code c["not"] .5}, a syntax error).
     */
    @Test
    public void testNotBeforeSignWithoutANotProperty() {
        assertAll(() -> assertCondition("(flag ? true : NOT -bits > 0) = true", "SELECT * FROM plainItem c WHERE (c.flag ? true : NOT -c.bits > 0) = true"),
                () -> assertCondition("{k: NOT -bits > 0} = {k: true}", "SELECT * FROM plainItem c WHERE {k: NOT -c.bits > 0} = {k: true}"),
                () -> assertCondition("[NOT -bits > 0] = [true]", "SELECT * FROM plainItem c WHERE [NOT -c.bits > 0] = [true]"),
                () -> assertCondition("tags[NOT -1] = 'a'", "SELECT * FROM plainItem c WHERE c.tags[NOT -1] = 'a'"),
                () -> assertCondition("NOT -bits > 0 AND flag AND NOT +bits < 0",
                        "SELECT * FROM plainItem c WHERE NOT -c.bits > 0 AND c.flag AND NOT +c.bits < 0"),
                // before a decimal literal it is the keyword in every position
                () -> assertCondition("bits = not .5", "SELECT * FROM plainItem c WHERE c.bits = not .5"),
                () -> assertCondition("(flag ? 1 : not .5) = 0", "SELECT * FROM plainItem c WHERE (c.flag ? 1 : not .5) = 0"),
                () -> assertCondition("bits > NOT .5", "SELECT * FROM plainItem c WHERE c.bits > NOT .5"),
                // right after an operator, a field named not (documented)
                () -> assertCondition("bits = not - 1", "SELECT * FROM plainItem c WHERE c.bits = c[\"not\"] - 1"),
                () -> assertCondition("(flag ? not - 1 : 0) = 0", "SELECT * FROM plainItem c WHERE (c.flag ? c[\"not\"] - 1 : 0) = 0"));
    }

    /**
     * For an entity with a property {@code not}, the name is mapped before the keyword rule runs, so it is the property in every
     * operand position, also inside an array literal, whose names are mapped like every other name.
     */
    @Test
    public void testNotBeforeSignWithANotProperty() {
        assertAll(() -> assertNotItem("(flag ? not - 1 : not - 1) = 0", "SELECT * FROM notItem c WHERE (c.flag ? c[\"not\"] - 1 : c[\"not\"] - 1) = 0"),
                () -> assertNotItem("tags[not - 1] = 'a'", "SELECT * FROM notItem c WHERE c.tags[c[\"not\"] - 1] = 'a'"),
                () -> assertNotItem("{k: not - 1} = {k: 1}", "SELECT * FROM notItem c WHERE {k: c[\"not\"] - 1} = {k: 1}"),
                // inside an array literal too: the property, not the keyword the text rule reads after '['
                () -> assertNotItem("bits IN ([not + 1][0])", "SELECT * FROM notItem c WHERE c.bits IN ([c[\"not\"] + 1][0])"),
                () -> assertNotItem("bits IN ([1, c[\"not\"] + 1][1])", "SELECT * FROM notItem c WHERE c.bits IN ([1, c[\"not\"] + 1][1])"),
                () -> assertNotItem("bits = not - 1", "SELECT * FROM notItem c WHERE c.bits = c[\"not\"] - 1"),
                () -> assertNotItem("not - 1 > 0", "SELECT * FROM notItem c WHERE c[\"not\"] - 1 > 0"),
                // the upper-case spelling is not the property (the builder matches property names case-sensitively): the keyword
                () -> assertNotItem("(flag ? true : NOT -bits > 0) = true", "SELECT * FROM notItem c WHERE (c.flag ? true : NOT -c.bits > 0) = true"));
    }

    private void assertNotItem(final String expression, final String expectedQuery) {
        assertQuery(NamingPolicy.CAMEL_CASE, NotItem.class, null, Filters.expr(expression), expectedQuery, List.of());
    }

    /**
     * The IS NULL operand scan ran past a sub-query's {@code SELECT [VALUE|DISTINCT|TOP n]} to the enclosing parenthesis, which gave
     * {@code EXISTS(IS_NULL(SELECT VALUE t.x) FROM t IN c.tags)}, a syntax error. The projection keywords end the operand.
     */
    @Test
    public void testIsNullInSubQueryProjectionStopsAtSelect() {
        assertAll(
                () -> assertCondition("EXISTS(SELECT VALUE t.x IS NULL FROM t IN c.tags)",
                        "SELECT * FROM plainItem c WHERE EXISTS(SELECT value IS_NULL(t.x) FROM t IN c.tags)"),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, List.of("ARRAY(SELECT VALUE t.x IS NULL FROM t IN c.tags)"), null,
                        "SELECT VALUE { \"ARRAY(SELECT VALUE t.x IS NULL FROM t IN c.tags)\": ARRAY(SELECT value IS_NULL(t.x) FROM t IN c.tags) } FROM plainItem c",
                        List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, null,
                        Filters.exists(Filters.subQuery("SELECT VALUE t.x IS NOT NULL FROM t IN c.tags")),
                        "SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE NOT IS_NULL(t.x) FROM t IN c.tags)", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, null,
                        Filters.exists(Filters.subQuery("SELECT DISTINCT VALUE t.a + t.b IS NULL FROM t IN c.tags")),
                        "SELECT * FROM plainItem c WHERE EXISTS (SELECT DISTINCT VALUE IS_NULL(t.a + t.b) FROM t IN c.tags)", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, null, Filters.exists(Filters.subQuery("SELECT TOP 2 t.x IS NULL FROM t IN c.tags")),
                        "SELECT * FROM plainItem c WHERE EXISTS (SELECT TOP 2 IS_NULL(t.x) FROM t IN c.tags)", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, null,
                        Filters.exists(Filters.subQuery("SELECT TOP ? VALUE t.x IS NULL FROM t IN c.tags", List.of(3))),
                        "SELECT * FROM plainItem c WHERE EXISTS (SELECT TOP @p0 VALUE IS_NULL(t.x) FROM t IN c.tags)", List.of(3)),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, null,
                        Filters.exists(Filters.subQuery("SELECT VALUE t.value IS NULL FROM t IN c.tags")),
                        "SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE IS_NULL(t[\"value\"]) FROM t IN c.tags)", List.of()),
                // neighbours: a sub-query WHERE operand and a projection operand inside a function call
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, null,
                        Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.x IS NULL")),
                        "SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE IS_NULL(t.x))", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, null,
                        Filters.exists(Filters.subQuery("SELECT VALUE LOWER(t.x IS NULL) FROM t IN c.tags")),
                        "SELECT * FROM plainItem c WHERE EXISTS (SELECT VALUE LOWER(IS_NULL(t.x)) FROM t IN c.tags)", List.of()));
    }

    /**
     * An IS test glued to the operand ({@code (x)IS NULL}, {@code LOWER(x)IS NULL}) was not rewritten, so Cosmos DB, which has no
     * IS NULL / IS TRUE, rejected the query, although the IS-test guard already read the glued form as an IS test.
     */
    @Test
    public void testIsTestGluedToTheOperandIsRewritten() {
        assertAll(() -> assertCondition("(x)IS NULL", "SELECT * FROM plainItem c WHERE IS_NULL((c.x))"),
                () -> assertCondition("LOWER(x)IS NULL", "SELECT * FROM plainItem c WHERE IS_NULL(LOWER(c.x))"),
                () -> assertCondition("(x)IS NOT NULL", "SELECT * FROM plainItem c WHERE NOT IS_NULL((c.x))"),
                () -> assertCondition("tags[0]IS NULL", "SELECT * FROM plainItem c WHERE IS_NULL(c.tags[0])"),
                () -> assertCondition("(x)is null AND bits > 0", "SELECT * FROM plainItem c WHERE IS_NULL((c.x)) AND c.bits > 0"),
                () -> assertCondition("(flag)IS TRUE", "SELECT * FROM plainItem c WHERE (c.flag) = true"),
                () -> assertCondition("(flag)IS FALSE", "SELECT * FROM plainItem c WHERE (c.flag) = false"),
                () -> assertCondition("(flag)IS NOT TRUE", "SELECT * FROM plainItem c WHERE (c.flag) != true"),
                () -> assertCondition("(flag)IS NOT FALSE", "SELECT * FROM plainItem c WHERE (c.flag) != false"),
                () -> assertCondition("(flag)IS ?", "SELECT * FROM plainItem c WHERE (c.flag) = ?"),
                () -> assertCondition("(flag)IS NOT ?", "SELECT * FROM plainItem c WHERE (c.flag) != ?"),
                // neighbours: the spaced form is unchanged, and a name glued to IS is no IS test
                () -> assertCondition("(x) IS NULL", "SELECT * FROM plainItem c WHERE IS_NULL((c.x))"),
                () -> assertCondition("(flag) IS TRUE", "SELECT * FROM plainItem c WHERE (c.flag) = true"));
    }

    /**
     * An IS test whose words are separated by a tab, a line break or several spaces (raw sub-query text) was sent unconverted, although
     * the IS-test guard read it as an IS test. Any whitespace run is accepted; a name or keyword that only contains IS is no IS test.
     */
    @Test
    public void testIsTestWithOtherWhitespaceIsRewritten() {
        assertAll(() -> assertSubQuery("t.h\tIS NULL", List.of(), "IS_NULL(t.h)"), () -> assertSubQuery("t.h\nIS NULL", List.of(), "IS_NULL(t.h)"),
                () -> assertSubQuery("(t.h)\nIS NULL", List.of(), "IS_NULL((t.h))"), () -> assertSubQuery("t.h IS\tNULL", List.of(), "IS_NULL(t.h)"),
                () -> assertSubQuery("t.h IS  NULL", List.of(), "IS_NULL(t.h)"), () -> assertSubQuery("t.h  IS NULL", List.of(), "IS_NULL(t.h)"),
                () -> assertSubQuery("t.h IS NOT\nNULL", List.of(), "NOT IS_NULL(t.h)"),
                () -> assertSubQuery("t.h IS\r\n NOT \t NULL AND t.g = 1", List.of(), "NOT IS_NULL(t.h) AND t.g = 1"),
                () -> assertSubQuery("t.f\tIS\tTRUE AND t.g IS  NOT\tFALSE", List.of(), "t.f = true AND t.g != false"),
                () -> assertSubQuery("t.f IS\t? AND t.g IS NOT\n?", List.of(true, false), "t.f = @p0 AND t.g != @p1"),
                // no IS test: a name ending in IS, a member or parameter named IS, IS glued to the next word, a longer keyword, a
                // coalesce after IS, and quoted text
                () -> assertSubQuery("t.thisIS NULL", List.of(), "t.thisIS null"), () -> assertSubQuery("t.axis IS NULL", List.of(), "IS_NULL(t.axis)"),
                () -> assertSubQuery("ISNULL(t.x) AND t.x IS NULLX", List.of(), "ISNULL(t.x) AND t.x IS NULLX"),
                () -> assertSubQuery("t.x IS ?? 1", List.of(), "t.x IS ?? 1"), () -> assertSubQuery("t.x = 'a\tIS\tNULL'", List.of(), "t.x = 'a\tIS\tNULL'"),
                // the IS-test guard reads every whitespace too
                () -> assertEquals("Cosmos DB for NoSQL has no 'IS\tNAN' test",
                        assertThrows(IllegalArgumentException.class,
                                () -> new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE)
                                        .streamItems(Filters.exists(Filters.subQuery(SUB_QUERY + "t.x IS\tNAN")), PlainItem.class)).getMessage()
                                                .substring(0, 40)));
    }

    /**
     * A {@code @Table} name holding whitespace stayed in FROM ({@code FROM sales orders c}), which Cosmos DB rejects as a syntax
     * error; it is dropped like every other source that is not a plain identifier. A parenthesized subquery source is kept.
     */
    @Test
    public void testFromSourceThatIsNotAPlainIdentifierIsDropped() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, SpacedTableItem.class, null, Filters.eq("id", "1"), "SELECT * FROM c WHERE c.id = @p0",
                        List.of("1")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, SpacedTableItem.class, List.of("id"), null, "SELECT VALUE { \"id\": c.id } FROM c", List.of()),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, SpacedTableItem.class, null, null, "SELECT * FROM c", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, CallTableItem.class, null, Filters.eq("id", "1"), "SELECT * FROM c WHERE c.id = @p0", List.of("1")),
                // parenthesized text that is no subquery is dropped too
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ParenTableItem.class, null, Filters.eq("id", "1"), "SELECT * FROM c WHERE c.id = @p0", List.of("1")),
                // a plain identifier and a parenthesized subquery source are kept
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, null, Filters.eq("id", "1"), "SELECT * FROM plainItem c WHERE c.id = @p0",
                        List.of("1")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, SubqueryTableItem.class, null, Filters.eq("id", "1"),
                        "SELECT * FROM (SELECT VALUE t FROM t IN c.tags) c WHERE c.id = @p0", List.of("1")),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, SpacedSubqueryTableItem.class, null, null, "SELECT * FROM ( select VALUE t FROM t IN c.tags) c",
                        List.of()));
    }

    /** Whether a source is a subquery wrapped as a whole in one pair of parentheses. */
    @Test
    public void testIsParenthesizedCosmosSource() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("isParenthesizedCosmosSource", String.class);
        method.setAccessible(true);

        for (final String source : List.of("(SELECT VALUE t FROM t IN c.tags)", "(select 1)", "(\n\tSelect (a) (b))")) {
            assertEquals(Boolean.TRUE, method.invoke(null, source), source);
        }

        for (final String source : List.of("", "(", "()", "()x", "(a)", "( orders )", "((a))", "((SELECT 1))", "(a FROM b)", "(SELECTx)", "a(1)",
                "(SELECT 1) (SELECT 2)", "(SELECT 1))", "((SELECT 1)", "sales orders")) {
            assertEquals(Boolean.FALSE, method.invoke(null, source), source);
        }
    }

    /** A control character in a projection key or a bracket-accessor column name is written as a JSON {@code \}{@code uXXXX} escape. */
    @Test
    public void testControlCharactersAreEscapedInKeysAndColumnNames() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, List.of("CONCAT(name, \"\\t\")"), null,
                        "SELECT VALUE { \"CONCAT(name, \\\"\\\\t\\\")\": CONCAT(c.name, \"\\t\") } FROM plainItem c", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ControlColumnItem.class, List.of("tabbed", "lined"), Filters.eq("tabbed", "q"),
                        "SELECT VALUE { \"tabbed\": c[\"a\\u0009b\"], \"lined\": c[\"x\\u000ay\\u0001z\"] } FROM controlColumnItem c WHERE c[\"a\\u0009b\"] = @p0",
                        List.of("q")));
    }

    /** The JSON string content writer on its own: control characters, quotes and backslashes, and doubled SQL quotes. */
    @Test
    public void testAppendCosmosJsonStringContent() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("appendCosmosJsonStringContent", StringBuilder.class, String.class, int.class,
                int.class, boolean.class);
        method.setAccessible(true);

        final StringBuilder sb = new StringBuilder();
        method.invoke(null, sb, "a\tb\n\u0000\u001f \u007f\"\\", 0, 10, false);
        assertEquals("a\\u0009b\\u000a\\u0000\\u001f \u007f\\\"\\\\", sb.toString());

        final StringBuilder unescaped = new StringBuilder();
        method.invoke(null, unescaped, "\"a\"\"\tb\"", 1, 6, true);
        assertEquals("a\\\"\\u0009b", unescaped.toString());
    }

    /**
     * A column name that spells a reserved word in mixed case ({@code @Column("Value")}, {@code @Column("oRdEr")}) is written with the
     * bracket accessor, because Cosmos DB keywords are case-insensitive.
     */
    @Test
    public void testMixedCaseReservedColumnNamesUseTheBracketAccessor() {
        assertAll(() -> assertQuery(NamingPolicy.CAMEL_CASE, MixedCaseReservedItem.class, List.of("amount", "rank"),
                Filters.and(Filters.eq("amount", 1), Filters.eq("rank", 2)),
                "SELECT VALUE { \"amount\": c[\"Value\"], \"rank\": c[\"oRdEr\"] } FROM mixedCaseReservedItem c WHERE (c[\"Value\"] = @p0) AND (c[\"oRdEr\"] = @p1)",
                List.of(1, 2)),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, MixedCaseReservedItem.class, null, Filters.eq("rank", 2),
                        "SELECT * FROM mixed_case_reserved_item c WHERE c[\"oRdEr\"] = @p0", List.of(2)));
    }

    /** The reserved-word lookup in every case, and names that only resemble a reserved word. */
    @Test
    public void testIsCosmosReservedWordIgnoresCase() throws Exception {
        final Method method = CosmosContainerExecutor.class.getDeclaredMethod("isCosmosReservedWord", String.class);
        method.setAccessible(true);

        for (final String word : List.of("value", "VALUE", "Value", "vAlUe", "oRdEr", "Select")) {
            assertEquals(Boolean.TRUE, method.invoke(null, word), word);
        }

        for (final String name : List.of("Valu3", "Values", "Vale", "or_der", "Ordér")) {
            assertEquals(Boolean.FALSE, method.invoke(null, name), name);
        }
    }

    private static final String SUB_QUERY = "SELECT VALUE 1 FROM t IN c.tags WHERE ";

    /** {@code EXISTS} of the raw sub-query {@code SUB_QUERY + where} binding {@code parameters}, sent as {@code SUB_QUERY + expectedWhere}. */
    private void assertSubQuery(final String where, final List<?> parameters, final String expectedWhere) {
        assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, null, Filters.exists(Filters.subQuery(SUB_QUERY + where, parameters)),
                "SELECT * FROM plainItem c WHERE EXISTS (" + SUB_QUERY + expectedWhere + ")", parameters);
    }

    private void assertCondition(final String expression, final String expectedQuery) {
        assertQuery(NamingPolicy.CAMEL_CASE, PlainItem.class, null, Filters.expr(expression), expectedQuery, List.of());
    }

    private void assertQuery(final NamingPolicy namingPolicy, final Class<?> type, final List<String> selectPropNames, final Condition condition,
            final String expectedQuery, final List<?> expectedParameters) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(selectPropNames, condition, type).toList();

        final SqlQuerySpec spec = query.getValue();
        assertEquals(expectedQuery, spec.getQueryText());
        assertEquals(expectedParameters, spec.getParameters().stream().map(p -> p.getValue(Object.class)).toList());
    }

    public static class PlainItem {
        public String id;
        public String name;
        public boolean flag;
        public int bits;
        public String x;
        public Map<String, Object> meta;
        public List<String> tags;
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

    public static class DecimalNameItem {
        public String id;
        public int x;
        @Column("1.5")
        public int rate;
        @Column(".5")
        public int half;
        @Column("1.")
        public int one;
        @Column("+7")
        public int plus7;
        @Column("1e5")
        public int big;
    }

    public static class NotItem {
        public String id;
        public boolean flag;
        public int bits;
        public List<String> tags;
        public int not;
    }

    public static class CommentColumnItem {
        public String id;
        public String x;
        @Column("a--b")
        public String ab;
        @Column("p/*q")
        public String pq;
    }

    @Table("(SELECT VALUE t FROM t IN c.tags)")
    public static class SubqueryTableItem {
        public String id;
    }

    @Table("( select VALUE t FROM t IN c.tags)")
    public static class SpacedSubqueryTableItem {
        public String id;
    }

    public static class DashItem {
        public String id;
        public String name;
        @Column("first-name")
        public String fn;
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

    public static class ControlColumnItem {
        public String id;
        @Column("a\tb")
        public String tabbed;
        @Column("x\ny\u0001z")
        public String lined;
    }

    public static class MixedCaseReservedItem {
        public String id;
        @Column("Value")
        public int amount;
        @Column("oRdEr")
        public int rank;
    }
}
