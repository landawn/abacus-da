package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Arrays;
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
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Regression tests for a set of 2026-11-20 fixes: sub-entity paths inside selected expressions, mapped column names that are not
 * a single Cosmos DB name, spaced member access, unsupported {@code IS NAN}-style tests, and subqueries inside selected expressions.
 */
public class CosmosContainerExecutorReview20261120R9Test extends MockitoTestBase {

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
     * Regression: only the text before the first {@code .} of a selection was checked, so a path through a sub-entity property inside
     * an expression ({@code UPPER(home.city)}, {@code c.home.city}) was rendered through the sub-entity's table name
     * ({@code c.address.city}) and silently yielded nothing. Every unqualified dotted name is now checked, also under
     * {@link NamingPolicy#SCREAMING_SNAKE_CASE}.
     */
    @Test
    public void testProjectionRejectsSubEntityPathInsideExpression() {
        assertAll(() -> assertRejected(NamingPolicy.CAMEL_CASE, "UPPER(home.city)", "home"),
                () -> assertRejected(NamingPolicy.CAMEL_CASE, "IS_DEFINED(home.city)", "home"),
                () -> assertRejected(NamingPolicy.CAMEL_CASE, "flag ? home.city : id", "home"),
                () -> assertRejected(NamingPolicy.CAMEL_CASE, "{k: home.city}", "home"), () -> assertRejected(NamingPolicy.CAMEL_CASE, "id + home.zip", "home"),
                // the item alias is the root of the path, also when it is separated by whitespace from it
                () -> assertRejected(NamingPolicy.CAMEL_CASE, "c.home.city", "home"), () -> assertRejected(NamingPolicy.CAMEL_CASE, "c. home.city", "home"),
                () -> assertRejected(NamingPolicy.CAMEL_CASE, "IIF(flag, other.zip, id)", "other"),
                () -> assertRejected(NamingPolicy.SCREAMING_SNAKE_CASE, "UPPER(home.city)", "home"),
                () -> assertRejected(NamingPolicy.SNAKE_CASE, "c.home.city", "home"),
                // a whole sub-entity property is still matched like the builder's property lookup: case-insensitively and by alias
                () -> assertRejected(NamingPolicy.CAMEL_CASE, "Home", "home"), () -> assertRejected(NamingPolicy.CAMEL_CASE, "h2", "other"));
    }

    /**
     * Regression: the old check matched the first segment case-insensitively and through aliases, and kept whitespace before a
     * {@code .}, so it rejected paths the SQL builder sends as written ({@code Home.city} becomes {@code c.home.city}), with a
     * message naming {@code 'home '}. Those are accepted now, and so are quoted texts and function names. A selection that starts
     * with {@code [} is checked like every other selected text (it used to be exempt, when the SQL builder's unmapped copy of it was
     * sent as written): {@code [home.city]} holds a sub-entity column path and is rejected by the same check as
     * {@code UPPER(home.city)}, before anything is mapped. A whole sub-entity property inside the brackets ({@code [home]}) is,
     * like {@code ARRAY_LENGTH(homes)}, not the selection of that property (which the builder would expand) but an expression on
     * the document member, and a spelling the builder does not map through the sub-entity ({@code Home.city}) is sent under the
     * naming policy, inside the brackets as outside them.
     */
    @Test
    public void testProjectionAcceptsPathsTheBuilderSendsAsWritten() {
        assertAll(() -> assertEquals("SELECT VALUE { \"Home.city\": c.home.city } FROM subEntityItem c", select(NamingPolicy.CAMEL_CASE, "Home.city")),
                // Since abacus-query 4.10.1 the builder sends the path without the space.
                () -> assertEquals("SELECT VALUE { \"home .city\": c.home.city } FROM subEntityItem c", select(NamingPolicy.CAMEL_CASE, "home .city")),
                () -> assertEquals("SELECT VALUE { \"home.city.x\": c.home.city.x } FROM subEntityItem c", select(NamingPolicy.CAMEL_CASE, "home.city.x")),
                () -> assertEquals("SELECT VALUE { \"h2.city\": c.h2.city } FROM subEntityItem c", select(NamingPolicy.CAMEL_CASE, "h2.city")),
                () -> assertEquals("SELECT VALUE { \"homes[0].city\": c.homes[0].city } FROM subEntityItem c",
                        select(NamingPolicy.CAMEL_CASE, "homes[0].city")),
                () -> assertRejected(NamingPolicy.CAMEL_CASE, "[home.city]", "home"), () -> assertRejected(NamingPolicy.SNAKE_CASE, "[id, home.city]", "home"),
                () -> assertEquals("SELECT VALUE { \"[Home.city, id]\": [c.home.city, c.id] } FROM subEntityItem c",
                        select(NamingPolicy.CAMEL_CASE, "[Home.city, id]")),
                () -> assertEquals("SELECT VALUE { \"[home, homes]\": [c.home, c.homes] } FROM sub_entity_item c",
                        select(NamingPolicy.SNAKE_CASE, "[home, homes]")),
                () -> assertEquals("SELECT VALUE { \"'home.city'\": 'home.city' } FROM subEntityItem c", select(NamingPolicy.CAMEL_CASE, "'home.city'")),
                () -> assertEquals("SELECT VALUE { \"ARRAY_LENGTH(homes)\": ARRAY_LENGTH(c.homes) } FROM subEntityItem c",
                        select(NamingPolicy.CAMEL_CASE, "ARRAY_LENGTH(homes)")),
                () -> assertEquals("SELECT VALUE { \"meta.home.city\": c.meta.home.city } FROM subEntityItem c",
                        select(NamingPolicy.CAMEL_CASE, "meta.home.city")));
    }

    @Test
    public void testEmbeddedQuotesInPhysicalNamesAndAliasQualifiedExpressions() {
        // Direct predicates also look up the physical name. An alias-qualified expression
        // goes through a different mapping, and its quoted text must stay literal.
        assertQuery(NamingPolicy.CAMEL_CASE, ColumnItem.class, List.of("oClock", "quote"),
                Filters.and(Filters.eq("o'clock", "noon"), Filters.eq("q\"d", "a"), Filters.expr("c.oClock = 'it''s' AND c.quote = \"o'clock\"")),
                "SELECT VALUE { \"oClock\": c[\"o'clock\"], \"quote\": c[\"q\\\"d\"] } FROM columnItem c"
                        + " WHERE (c[\"o'clock\"] = @p0) AND (c[\"q\\\"d\"] = @p1) AND (c[\"o'clock\"] = 'it''s' AND c[\"q\\\"d\"] = \"o'clock\")",
                List.of("noon", "a"));
    }

    /**
     * Regression: a {@code @Column} name that is not a Cosmos DB property path was emitted verbatim and then qualified as one:
     * {@code first-name} became the arithmetic {@code c.first-c.name}, {@code a b} a syntax error, and the quote of {@code o'clock}
     * opened a string literal (a placeholder-count mismatch, or "Unexpected generated SELECT query"). Each is now written with the
     * bracket accessor, in conditions and selections alike. A {@code @Column} name that is a path ({@code x.y}, or a bracket accessor
     * such as {@code c["a b"]}) is an expression written for Cosmos DB and stays as written.
     */
    @Test
    public void testNonIdentifierColumnNamesUseBracketAccessor() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ColumnItem.class, List.of("id", "xy", "dash", "accessor"),
                        Filters.and(Filters.eq("xy", "1"), Filters.eq("dash", "2"), Filters.eq("accessor", "3")),
                        "SELECT VALUE { \"id\": c.id, \"xy\": c.x.y, \"dash\": c[\"first-name\"], \"accessor\": c[\"a, b\"] } FROM columnItem c"
                                + " WHERE (c.x.y = @p0) AND (c[\"first-name\"] = @p1) AND (c[\"a, b\"] = @p2)",
                        List.of("1", "2", "3")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ColumnItem.class, List.of("oClock", "UPPER(ab)"),
                        Filters.and(Filters.eq("oClock", "1"), Filters.isNull("ab"), Filters.in("quote", List.of("a", "b"))),
                        "SELECT VALUE { \"oClock\": c[\"o'clock\"], \"UPPER(ab)\": UPPER(c[\"a b\"]) } FROM columnItem c"
                                + " WHERE (c[\"o'clock\"] = @p0) AND (IS_NULL(c[\"a b\"])) AND (c[\"q\\\"d\"] IN (@p1, @p2))",
                        List.of("1", "a", "b")),
                // in a raw expression: the mapped property and the column name itself; a string literal is left alone
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ColumnItem.class, null,
                        Filters.and(Filters.eq("id", "1"), Filters.expr("oClock = 'a b' AND first-name = 2 AND meta.x = \"o'clock\"")),
                        "SELECT * FROM columnItem c WHERE (c.id = @p0) AND (c[\"o'clock\"] = 'a b' AND c[\"first-name\"] = 2 AND c.meta.x = \"o'clock\")",
                        List.of("1")),
                () -> assertQuery(NamingPolicy.SCREAMING_SNAKE_CASE, ColumnItem.class, List.of("id", "oClock"), Filters.eq("dash", "1"),
                        "SELECT VALUE { \"id\": c.ID, \"oClock\": c[\"o'clock\"] } FROM COLUMN_ITEM c WHERE c[\"first-name\"] = @p0", List.of("1")),
                // a @Table name with a quote is dropped like any other non-identifier source, so the condition is qualified again
                () -> assertQuery(NamingPolicy.CAMEL_CASE, QuotedTableItem.class, List.of("id", "ab"), Filters.eq("ab", "1"),
                        "SELECT VALUE { \"id\": c.id, \"ab\": c[\"a b\"] } FROM c WHERE c[\"a b\"] = @p0", List.of("1")),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, QuotedTableItem.class, null, Filters.eq("id", "1"), "SELECT * FROM c WHERE c.id = @p0",
                        List.of("1")));
    }

    /**
     * Regression: the SQL builder qualifies a property name after a spaced {@code .} like any other name, so a member access
     * ({@code meta . firstName}) became the path {@code c.meta . c.firstName} and {@code c. value} the syntax error
     * {@code c. c["value"]}. The alias after a spaced member-access {@code .} is dropped.
     */
    @Test
    public void testSpacedMemberAccessKeepsTheMemberName() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, SpacedItem.class, null, Filters.expr("c. value = 1"),
                        "SELECT * FROM spacedItem c WHERE c[\"value\"] = 1", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, SpacedItem.class, null, Filters.expr("meta . firstName = 'x'"),
                        "SELECT * FROM spacedItem c WHERE c.meta . firstName = 'x'", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, SpacedItem.class, null, Filters.expr("tags[0] . value = 'x'"),
                        "SELECT * FROM spacedItem c WHERE c.tags[0][\"value\"] = 'x'", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, SpacedItem.class, List.of("meta . firstName", "tags[0] . value"), Filters.eq("id", "1"),
                        "SELECT VALUE { \"meta . firstName\": c.meta . firstName, \"tags[0] . value\": c.tags[0][\"value\"] } FROM spacedItem c"
                                + " WHERE c.id = @p0",
                        List.of("1")),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, SpacedItem.class, List.of("c. value", "meta . firstName"),
                        Filters.and(Filters.expr("c. value = 1"), Filters.expr("meta . firstName = 'x'")),
                        "SELECT VALUE { \"c. value\": c[\"value\"], \"meta . firstName\": c.meta . first_name } FROM spaced_item c"
                                + " WHERE (c[\"value\"] = 1) AND (c.meta . first_name = 'x')",
                        List.of()),
                // SCREAMING_SNAKE_CASE also upper-cases the alias before the spaced '.' ("C. c.VALUE"); it is restored
                () -> assertQuery(NamingPolicy.SCREAMING_SNAKE_CASE, SpacedItem.class, List.of("c. value"),
                        Filters.and(Filters.expr("c. value = 1"), Filters.expr("c . value = 2"), Filters.expr("tags[0] . value = 3")),
                        "SELECT VALUE { \"c. value\": c[\"VALUE\"] } FROM SPACED_ITEM c WHERE (c[\"VALUE\"] = 1) AND (c[\"VALUE\"] = 2)"
                                + " AND (c.TAGS[0][\"VALUE\"] = 3)",
                        List.of()),
                // neighbours: an unspaced path, a trailing-dot number and a property after an operator are unchanged
                () -> assertQuery(NamingPolicy.CAMEL_CASE, SpacedItem.class, null, Filters.expr("meta.firstName = 'x' AND score > 1. AND firstName = value"),
                        "SELECT * FROM spacedItem c WHERE c.meta.firstName = 'x' AND c.score > 1. AND c.firstName = c[\"value\"]", List.of()));
    }

    /**
     * Regression: {@code Filters.isNaN} and its relatives rendered {@code c.score IS c.NAN}, which Cosmos DB rejects only once the
     * query is sent; Cosmos DB has no such test, so they are rejected when the query is built. A literal holding the text is not a
     * test, and the other {@code IS} forms are still rewritten.
     */
    @Test
    public void testIsNaNStyleTestsAreRejected() {
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE);

        assertAll(() -> assertNaNRejected(executor, Filters.and(Filters.isNaN("score"), Filters.eq("id", "1")), "IS NAN"),
                () -> assertNaNRejected(executor, Filters.isNotNaN("score"), "IS NOT NAN"),
                () -> assertNaNRejected(executor, Filters.isInfinite("score"), "IS INFINITE"),
                () -> assertNaNRejected(executor, Filters.or(Filters.eq("id", "1"), Filters.isNotInfinite("score")), "IS NOT INFINITE"),
                () -> assertNaNRejected(executor, Filters.expr("score is nan"), "is nan"),
                () -> assertEquals("Cosmos DB for NoSQL has no 'IS UNKNOWN' test; use Filters.isNull or Filters.isNotNull instead",
                        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Filters.is("flag", Filters.expr("UNKNOWN")), SpacedItem.class))
                                .getMessage()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, SpacedItem.class, null, Filters.and(Filters.expr("firstName = 'x IS NAN'"), Filters.isTrue("flag")),
                        "SELECT * FROM spacedItem c WHERE (c.firstName = 'x IS NAN') AND (c.flag = true)", List.of()));
    }

    /**
     * A subquery inside a selected expression keeps its own FROM and WHERE: the item's FROM source, the projection and the condition
     * are found at the top level only. Pure guard on an intermediate version of this change; the earlier code rejected such a selection with
     * "Unexpected generated projection".
     */
    @Test
    public void testSubqueryInsideSelectedExpression() {
        final String selected = "ARRAY(SELECT VALUE t FROM t IN tags WHERE t = 'a')";

        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, SpacedItem.class, List.of(selected, "id"), Filters.eq("id", "x"),
                        "SELECT VALUE { \"" + selected
                                + "\": ARRAY(SELECT value t FROM t IN c.tags WHERE t = 'a'), \"id\": c.id } FROM spacedItem c WHERE c.id = @p0",
                        List.of("x")),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, SpacedItem.class, List.of(selected), Filters.eq("firstName", "x"), "SELECT VALUE { \"" + selected
                        + "\": ARRAY(SELECT value t FROM t IN c.tags WHERE t = 'a') } FROM spaced_item c WHERE c.first_name = @p0", List.of("x")));
    }

    private void assertNaNRejected(final CosmosContainerExecutor executor, final Condition condition, final String clause) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> executor.streamItems(condition, SpacedItem.class));

        assertEquals("Cosmos DB for NoSQL has no '" + clause + "' test (from Filters.isNaN, isNotNaN, isInfinite or isNotInfinite): a JSON number is"
                + " never NaN or infinite. To test whether a value is a number, use Filters.expr(\"IS_NUMBER(x)\") instead", e.getMessage());
    }

    private void assertRejected(final NamingPolicy namingPolicy, final String selected, final String root) {
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, namingPolicy);
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> executor.streamItems(Arrays.asList("id", selected), null, SubEntityItem.class));

        assertEquals("Cannot select '" + selected + "': property '" + root + "' of SubEntityItem is a bean-typed (sub-entity) property, which the SQL"
                + " builder renders through the sub-entity class's table name, so the projection would silently yield no value. Annotate '" + root
                + "' with @Column (without a name) to map it as an ordinary property, or select the path with the bracket accessor, for example c[\"" + root
                + "\"]", e.getMessage());
    }

    private String select(final NamingPolicy namingPolicy, final String... selectPropNames) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(Arrays.asList(selectPropNames), null, SubEntityItem.class).toList();
        return query.getValue().getQueryText();
    }

    private void assertQuery(final NamingPolicy namingPolicy, final Class<?> type, final List<String> selectPropNames, final Condition condition,
            final String expectedQuery, final List<?> expectedParameters) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(selectPropNames, condition, type).toList();

        final SqlQuerySpec spec = query.getValue();
        assertEquals(expectedQuery, spec.getQueryText());
        assertEquals(expectedParameters, spec.getParameters().stream().map(p -> p.getValue(Object.class)).toList());
    }

    public static class Address {
        public String city;
        public String zip;
    }

    public static class SubEntityItem {
        public String id;
        public boolean flag;
        public Map<String, Object> meta;
        public Address home;
        public List<Address> homes;
        @JsonXmlField(aliases = { "h2" })
        public Address other;
    }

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

    public static class SpacedItem {
        public String id;
        public String firstName;
        public int value;
        public double score;
        public boolean flag;
        public Map<String, Object> meta;
        public List<Map<String, Object>> tags;
    }
}
