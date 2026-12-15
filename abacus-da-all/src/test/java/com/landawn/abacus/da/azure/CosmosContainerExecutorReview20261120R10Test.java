package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.SqlParameter;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.NonColumn;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Regression tests for a set of 2026-11-20 fixes: literal keywords before an operator, selected expressions holding a mapped
 * column name, column names that start with a property name, object-literal keys, conditions on a whole sub-entity property, and the
 * bound {@code IS ?} and parameter-name guards.
 */
public class CosmosContainerExecutorReview20261120R10Test extends MockitoTestBase {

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
     * Regression: a literal keyword before an operator was read as a property named like it, so {@code (null | 1) = bits} became
     * {@code (c["null"] | 1) = c.bits}, {@code true = flag} became {@code c["true"] = c.flag} (under SCREAMING_SNAKE_CASE
     * {@code c.TRUE = c.FLAG}), a field that is never there. Only a member access or subscript after one makes it a property path.
     */
    @Test
    public void testLiteralKeywordsBeforeAnOperatorStayLiterals() {
        assertAll(() -> assertCondition(NamingPolicy.CAMEL_CASE, "(null | 1) = bits", "SELECT * FROM literalItem c WHERE (null | 1) = c.bits"),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, "(true || 'a') = name", "SELECT * FROM literalItem c WHERE (true || 'a') = c.name"),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, "(false & bits) = 0", "SELECT * FROM literalItem c WHERE (false & c.bits) = 0"),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, "true = flag", "SELECT * FROM literalItem c WHERE true = c.flag"),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, "null = x AND undefined != x",
                        "SELECT * FROM literalItem c WHERE null = c.x AND undefined != c.x"),
                () -> assertCondition(NamingPolicy.SCREAMING_SNAKE_CASE, "true = flag", "SELECT * FROM LITERAL_ITEM c WHERE true = c.FLAG"),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, LiteralItem.class, List.of("true || x"), null,
                        "SELECT VALUE { \"true || x\": true || c.x } FROM literalItem c", List.of()),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, "bits ^ true = 0 AND x = null",
                        "SELECT * FROM literalItem c WHERE c.bits ^ true = 0 AND c.x = null"),
                // neighbours: a member access or subscript after the keyword is a property path; other positions are unchanged
                () -> assertCondition(NamingPolicy.CAMEL_CASE, "null.x = 1 AND undefined[0] = 2",
                        "SELECT * FROM literalItem c WHERE c[\"null\"].x = 1 AND c[\"undefined\"][0] = 2"),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, "x IN (null, true) AND flag AND TRUE AND (flag ? true : null) = x",
                        "SELECT * FROM literalItem c WHERE c.x IN (null, true) AND c.flag AND true AND (c.flag ? true : null) = c.x"),
                // an upper-case spelling outside SCREAMING_SNAKE_CASE is not the Cosmos DB literal and stays a property before an operator
                () -> assertCondition(NamingPolicy.CAMEL_CASE, "TRUE = flag", "SELECT * FROM literalItem c WHERE c.TRUE = c.flag"),
                // a value condition on a field named like a literal renders the same text as the literal, so it is the literal
                () -> assertCondition(NamingPolicy.CAMEL_CASE, LiteralItem.class, Filters.eq("null", 1), "SELECT * FROM literalItem c WHERE null = @p0"),
                // ... unless the entity has such a property, which the SQL builder qualifies itself
                () -> assertCondition(NamingPolicy.CAMEL_CASE, UndefinedItem.class, Filters.and(Filters.eq("undefined", 1), Filters.expr("undefined = 2")),
                        "SELECT * FROM undefinedItem c WHERE (c[\"undefined\"] = @p0) AND (c[\"undefined\"] = 2)"));
    }

    /**
     * Regression: a selected expression the SQL builder emits without an alias was matched against the selected texts after the
     * column-name rewrite, so {@code UPPER(first-name)} ({@code @Column("first-name")}) failed with "Unexpected generated projection:
     * UPPER(c["first-name"])". It is keyed by the text selected; two selections that render alike keep their own keys.
     */
    @Test
    public void testSelectedExpressionWithColumnNameIsKeyedBySelection() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ColumnItem.class, List.of("UPPER(first-name)", "dash", "IIF(meta, first-name, id)"), null,
                        "SELECT VALUE { \"UPPER(first-name)\": UPPER(c[\"first-name\"]), \"dash\": c[\"first-name\"],"
                                + " \"IIF(meta, first-name, id)\": IIF(c.meta, c[\"first-name\"], c.id) } FROM columnItem c",
                        List.of()),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, ColumnItem.class, List.of("UPPER(first-name)"), Filters.eq("id", "1"),
                        "SELECT VALUE { \"UPPER(first-name)\": UPPER(c[\"first-name\"]) } FROM column_item c WHERE c.id = @p0", List.of("1")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ColumnItem.class, List.of("UPPER(first-name)", "UPPER(c[\"first-name\"])"), null,
                        "SELECT VALUE { \"UPPER(first-name)\": UPPER(c[\"first-name\"]), \"UPPER(c[\\\"first-name\\\"])\": UPPER(c[\"first-name\"]) }"
                                + " FROM columnItem c",
                        List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ColumnItem.class, List.of("UPPER(c[\"first-name\"])", "UPPER(first-name)"), null,
                        "SELECT VALUE { \"UPPER(c[\\\"first-name\\\"])\": UPPER(c[\"first-name\"]), \"UPPER(first-name)\": UPPER(c[\"first-name\"]) }"
                                + " FROM columnItem c",
                        List.of()),
                // a selection that is not one is still rejected
                () -> assertEquals("Unexpected generated projection: c.id",
                        assertThrows(IllegalStateException.class,
                                () -> new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE).streamItems(List.of("id, dash"), null, ColumnItem.class))
                                        .getMessage()));
    }

    /**
     * Pure guard of the documented rule (earlier behaviour, kept): a {@code @Column} name whose first segment is a property
     * ({@code x-1} next to a property {@code x}) is still the column, so a condition on and a selection of its own property work, and
     * the unspaced raw text {@code x-1} reads as the column too; arithmetic on {@code x} is spelled {@code x - 1}. A raw
     * {@code e-mail} is the column unless the SQL builder qualifies a later segment as a property ({@code mail}).
     */
    @Test
    public void testColumnNameStartingWithAPropertyIsStillTheColumn() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ColumnItem.class, List.of("y"), Filters.eq("y", "1"),
                        "SELECT VALUE { \"y\": c[\"x-1\"] } FROM columnItem c WHERE c[\"x-1\"] = @p0", List.of("1")),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, ColumnItem.class, List.of("y"), Filters.eq("y", "1"),
                        "SELECT VALUE { \"y\": c[\"x-1\"] } FROM column_item c WHERE c[\"x-1\"] = @p0", List.of("1")),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, ColumnItem.class, Filters.expr("x-1 > 0 AND x - 1 > 0"),
                        "SELECT * FROM columnItem c WHERE c[\"x-1\"] > 0 AND c.x - 1 > 0"),
                // e-mail: the column with only a property e; arithmetic when the builder qualifies mail (with or without e)
                () -> assertCondition(NamingPolicy.CAMEL_CASE, EmailItem.class, Filters.expr("e-mail = 1"),
                        "SELECT * FROM emailItem c WHERE c[\"e-mail\"] = 1"),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, MailItem.class, Filters.expr("e-mail = 1"), "SELECT * FROM mailItem c WHERE c.e-c.mail = 1"),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, EmailMailItem.class, Filters.expr("e-mail = 1"),
                        "SELECT * FROM emailMailItem c WHERE c.e-c.mail = 1"),
                // a condition on the column's own property is the column in every case
                () -> assertCondition(NamingPolicy.CAMEL_CASE, MailItem.class, Filters.eq("em", "1"), "SELECT * FROM mailItem c WHERE c[\"e-mail\"] = @p0"),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, EmailMailItem.class, Filters.eq("em", "1"),
                        "SELECT * FROM emailMailItem c WHERE c[\"e-mail\"] = @p0"),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, ColumnItem.class, Filters.and(Filters.eq("dash", "1"), Filters.expr("first-name = 2")),
                        "SELECT * FROM columnItem c WHERE (c[\"first-name\"] = @p0) AND (c[\"first-name\"] = 2)"));
    }

    /**
     * The sub-entity rejection names {@code @Column} as a workaround only when it applies: a {@code @NonColumn} sub-entity is expanded
     * by the SQL builder all the same, so only the bracket accessor is suggested for it.
     */
    @Test
    public void testSubEntityRejectionForNonColumnPropertySuggestsOnlyTheBracketAccessor() {
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE);

        assertAll(() -> assertEquals("Cannot use 'hidden' in a condition: property 'hidden' of NonColumnItem is a bean-typed (sub-entity) property,"
                + " which the SQL builder expands into the sub-entity class's column list, a condition Cosmos DB rejects. 'hidden' is @NonColumn,"
                + " which does not stop that, so write the condition with the bracket accessor, for example Filters.expr(\"IS_NULL(c[\\\"hidden\\\"])\")",
                assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Filters.eq("hidden", 1), NonColumnItem.class)).getMessage()),
                () -> assertEquals(
                        "Cannot select 'hidden': property 'hidden' of NonColumnItem is a bean-typed (sub-entity) property, which the"
                                + " SQL builder renders through the sub-entity class's table name, so the projection would silently yield no value. 'hidden' is"
                                + " @NonColumn, which does not stop that, so select the path with the bracket accessor, for example c[\"hidden\"]",
                        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(List.of("id", "hidden"), null, NonColumnItem.class))
                                .getMessage()),
                // a path through a @NonColumn sub-entity is not mapped through its table, so it is sent as written
                () -> assertQuery(NamingPolicy.CAMEL_CASE, NonColumnItem.class, List.of("hidden.city"), null,
                        "SELECT VALUE { \"hidden.city\": c.hidden.city } FROM nonColumnItem c", List.of()));
    }

    /**
     * Regression: the SQL builder qualifies an object-literal key named like a property, so {@code {a: name, b: id}} became
     * {@code {a: c.name, c.b: c.id}}, a syntax error, in a condition and in a selection. A key right after {@code {} or {@code ,} and
     * before {@code :} is kept exactly as written, under every naming policy and whether or not it is named like a property (it is
     * a member name of the object, not a property reference); a ternary {@code :} is not a key delimiter.
     */
    @Test
    public void testObjectLiteralKeysAreNotQualified() {
        assertAll(
                () -> assertCondition(NamingPolicy.CAMEL_CASE, KeyItem.class, Filters.expr("{a: name, b: id, flag: 1} = meta"),
                        "SELECT * FROM keyItem c WHERE {a: c.name, b: c.id, flag: 1} = c.meta"),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, KeyItem.class, List.of("{a: name, b: id}", "{ a: 1, b : 2 }", "{k: flag ? a : b, b: 1}"), null,
                        "SELECT VALUE { \"{a: name, b: id}\": {a: c.name, b: c.id}, \"{ a: 1, b : 2 }\": { a: 1, b : 2 },"
                                + " \"{k: flag ? a : b, b: 1}\": {k: c.flag ? c.a : c.b, b: 1} } FROM keyItem c",
                        List.of()),
                () -> assertQuery(NamingPolicy.SCREAMING_SNAKE_CASE, KeyItem.class, List.of("{a: name, b: id}"), null,
                        "SELECT VALUE { \"{a: name, b: id}\": {a: c.NAME, b: c.ID} } FROM KEY_ITEM c", List.of()),
                () -> assertCondition(NamingPolicy.SNAKE_CASE, KeyItem.class, Filters.expr("{a: 1, firstName: name} = meta"),
                        "SELECT * FROM key_item c WHERE {a: 1, firstName: c.name} = c.meta"),
                // neighbours: function arguments, arrays and ternaries keep their qualification
                () -> assertCondition(NamingPolicy.CAMEL_CASE, KeyItem.class, Filters.expr("IIF(flag, a, b) = [a, b] AND (flag ? a : b) = 1"),
                        "SELECT * FROM keyItem c WHERE IIF(c.flag, c.a, c.b) = [c.a, c.b] AND (c.flag ? c.a : c.b) = 1"));
    }

    /**
     * Regression: a condition on a whole sub-entity property was expanded by the SQL builder into the sub-entity's column list
     * ({@code Filters.isNull("homeAddress")} -> {@code c.address.city, IS_NULL(c.address.zip)}), which Cosmos DB rejects only once the
     * query is sent. It is rejected up front, anywhere in the condition tree, with the property matched like the builder's lookup.
     */
    @Test
    public void testConditionOnWholeSubEntityPropertyIsRejected() {
        assertAll(() -> assertSubEntityRejected(NamingPolicy.CAMEL_CASE, Filters.isNull("homeAddress"), "homeAddress", "homeAddress"),
                () -> assertSubEntityRejected(NamingPolicy.CAMEL_CASE, Filters.eq("homes", "x"), "homes", "homes"),
                () -> assertSubEntityRejected(NamingPolicy.SNAKE_CASE, Filters.isNotNull("HOMEADDRESS"), "HOMEADDRESS", "homeAddress"),
                () -> assertSubEntityRejected(NamingPolicy.SCREAMING_SNAKE_CASE, Filters.eq("hq", "x"), "hq", "office"),
                () -> assertSubEntityRejected(NamingPolicy.CAMEL_CASE, Filters.or(Filters.eq("id", "1"), Filters.not(Filters.isNull("homes"))), "homes",
                        "homes"),
                () -> assertSubEntityRejected(NamingPolicy.CAMEL_CASE, Filters.between("homeAddress", 1, 2), "homeAddress", "homeAddress"),
                () -> assertSubEntityRejected(NamingPolicy.CAMEL_CASE, Filters.in("homeAddress", List.of(1, 2)), "homeAddress", "homeAddress"),
                () -> assertSubEntityRejected(NamingPolicy.CAMEL_CASE, Filters.in("homeAddress", Filters.subQuery("SELECT VALUE 1")), "homeAddress",
                        "homeAddress"),
                // neighbours: an @Column sub-entity, a path through a sub-entity (the document path since 2026-11-21, it was
                // c.address.city), a raw expression and a subquery are not rejected
                () -> assertCondition(NamingPolicy.CAMEL_CASE, SubEntityItem.class, Filters.and(Filters.eq("work", "x"), Filters.eq("tags", "y")),
                        "SELECT * FROM subEntityItem c WHERE (c.work = @p0) AND (c.tags = @p1)"),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, SubEntityItem.class, Filters.eq("homeAddress.city", "x"),
                        "SELECT * FROM subEntityItem c WHERE c.homeAddress.city = @p0"),
                () -> assertCondition(NamingPolicy.CAMEL_CASE, SubEntityItem.class,
                        Filters.and(Filters.expr("homeAddress IS NULL"),
                                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.homes WHERE t.city = ?", List.of("x")))),
                        "SELECT * FROM subEntityItem c WHERE (IS_NULL(c.homeAddress)) AND (EXISTS (SELECT VALUE t FROM t IN c.homes WHERE t.city = @p0))"));
    }

    /**
     * Pure guard (the behaviour is unchanged by this fix): a bound {@code IS ?} / {@code IS NOT ?} test, which Cosmos DB lacks, becomes an
     * equality test, while {@code IS ??} (the coalesce operator after {@code IS}) is left as written and binds nothing.
     */
    @Test
    public void testBoundIsPlaceholderBecomesEqualityButCoalesceStays() {
        assertQuery(NamingPolicy.CAMEL_CASE, LiteralItem.class, null,
                Filters.and(Filters.eq("id", "1"),
                        Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.a IS ? AND t.b IS NOT ? AND (t.c IS ?? 1)", List.of(7, 8))),
                        Filters.expr("flag IS ?? true")),
                "SELECT * FROM literalItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t.a = @p1 AND t.b != @p2"
                        + " AND (t.c IS ?? 1))) AND (c.flag IS ?? true)",
                List.of("1", 7, 8));
    }

    /**
     * Pure guard: parameter names come from a cache of 32 ({@code @p0} to {@code @p31}); the 33rd and later parameters are named on the
     * fly, matching the placeholders of the query text.
     */
    @Test
    public void testMoreThan32ParametersAreNamedInOrder() {
        final List<String> values = new ArrayList<>();
        final StringBuilder placeholders = new StringBuilder();

        for (int i = 0; i < 40; i++) {
            values.add("v" + i);
            placeholders.append(i == 0 ? "" : ", ").append("@p").append(i);
        }

        new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE).streamItems(Filters.in("id", values), LiteralItem.class).toList();

        final SqlQuerySpec spec = query.getValue();
        assertEquals("SELECT * FROM literalItem c WHERE c.id IN (" + placeholders + ")", spec.getQueryText());
        assertEquals(40, spec.getParameters().size());

        for (int i = 0; i < 40; i++) {
            final SqlParameter parameter = spec.getParameters().get(i);
            assertEquals("@p" + i, parameter.getName());
            assertEquals("v" + i, parameter.getValue(Object.class));
        }
    }

    /** Pure guard for the documented wildcard rule: {@code *} alone selects whole items, {@code c.*} is rejected even alone. */
    @Test
    public void testWildcardSelections() {
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE);

        assertAll(() -> assertQuery(NamingPolicy.CAMEL_CASE, LiteralItem.class, List.of("*"), null, "SELECT * FROM literalItem c", List.of()),
                () -> assertEquals("Unexpected generated projection: c.*",
                        assertThrows(IllegalStateException.class, () -> executor.streamItems(List.of("c.*"), null, LiteralItem.class)).getMessage()));
    }

    private void assertSubEntityRejected(final NamingPolicy namingPolicy, final Condition condition, final String propName, final String root) {
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, namingPolicy);
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> executor.streamItems(condition, SubEntityItem.class));

        assertEquals("Cannot use '" + propName + "' in a condition: property '" + root + "' of SubEntityItem is a bean-typed (sub-entity) property,"
                + " which the SQL builder expands into the sub-entity class's column list, a condition Cosmos DB rejects. Annotate '" + root
                + "' with @Column (without a name) to map it as an ordinary property, or write the condition with the bracket accessor, for example"
                + " Filters.expr(\"IS_NULL(c[\\\"" + root + "\\\"])\")", e.getMessage());
    }

    private void assertCondition(final NamingPolicy namingPolicy, final String expression, final String expectedQuery) {
        assertCondition(namingPolicy, LiteralItem.class, Filters.expr(expression), expectedQuery);
    }

    private void assertCondition(final NamingPolicy namingPolicy, final Class<?> type, final Condition condition, final String expectedQuery) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(condition, type).toList();

        assertEquals(expectedQuery, query.getValue().getQueryText());
    }

    private void assertQuery(final NamingPolicy namingPolicy, final Class<?> type, final List<String> selectPropNames, final Condition condition,
            final String expectedQuery, final List<?> expectedParameters) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(selectPropNames, condition, type).toList();

        final SqlQuerySpec spec = query.getValue();
        assertEquals(expectedQuery, spec.getQueryText());
        assertEquals(expectedParameters, spec.getParameters().stream().map(p -> p.getValue(Object.class)).toList());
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

    public static class ColumnItem {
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

    public static class UndefinedItem {
        public String id;
        public String undefined;
    }

    public static class EmailMailItem {
        public String id;
        public String e;
        public String mail;
        @Column("e-mail")
        public String em;
    }

    public static class NonColumnItem {
        public String id;
        @NonColumn
        public Address hidden;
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

    public static class Address {
        public String city;
        public String zip;
    }

    public static class SubEntityItem {
        public String id;
        public Address homeAddress;
        public List<Address> homes;
        @Column
        public Address work;
        @JsonXmlField(aliases = { "hq" })
        public Address office;
        public List<String> tags;
    }
}
