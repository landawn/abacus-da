package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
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
 * Regression tests for two 2026-11-21 fixes: a condition on a path through a bean-typed (sub-entity) property addresses the document
 * path ({@code c.homeAddress.city}) instead of the sub-entity class's table name ({@code c.address.city}), and a number written in a
 * raw expression is a number whatever {@code @Column} names the entity declares ({@code @Column("1.5")}).
 */
public class CosmosContainerExecutorFix20261121Test extends MockitoTestBase {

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

    // ---- a path through a sub-entity property --------------------------------------------------------------------------------

    /**
     * Regression: {@code Filters.eq("homeAddress.city", "x")} rendered {@code c.address.city = @p0} (the sub-entity class's table
     * name), a field no document has, so the condition silently matched nothing. Every value condition addresses the property.
     */
    @Test
    public void testConditionOnSubEntityPathAddressesTheDocumentPath() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.eq("homeAddress.city", "x"),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city = @p0", List.of("x")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.ne("homeAddress.city", "x"),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city != @p0", List.of("x")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null,
                        Filters.and(Filters.gt("homeAddress.zipCode", 1), Filters.le("homeAddress.zipCode", 9)),
                        "SELECT * FROM personItem c WHERE (c.homeAddress.zipCode > @p0) AND (c.homeAddress.zipCode <= @p1)", List.of(1, 9)),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.between("homeAddress.zipCode", 1, 9),
                        "SELECT * FROM personItem c WHERE c.homeAddress.zipCode BETWEEN @p0 AND @p1", List.of(1, 9)),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.in("homeAddress.city", List.of("a", "b")),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city IN (@p0, @p1)", List.of("a", "b")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.notIn("homeAddress.city", List.of("a")),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city NOT IN (@p0)", List.of("a")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.like("homeAddress.city", "a%"),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city LIKE @p0", List.of("a%")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null,
                        Filters.or(Filters.isNull("homeAddress.city"), Filters.not(Filters.isNotNull("workAddress.city"))),
                        "SELECT * FROM personItem c WHERE (IS_NULL(c.homeAddress.city)) OR (NOT (NOT IS_NULL(c.workAddress.city)))", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null,
                        Filters.in("homeAddress.city", Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t != ?", List.of("z"))),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city IN (SELECT VALUE t FROM t IN c.tags WHERE t != @p0)", List.of("z")),
                // two properties of one bean type are two paths (both were c.address.city)
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null,
                        Filters.and(Filters.eq("homeAddress.city", "x"), Filters.eq("workAddress.city", "y")),
                        "SELECT * FROM personItem c WHERE (c.homeAddress.city = @p0) AND (c.workAddress.city = @p1)", List.of("x", "y")),
                // next to a selection and to conditions on plain properties
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, List.of("id", "tags"),
                        Filters.and(Filters.eq("id", "1"), Filters.eq("homeAddress.city", "x")),
                        "SELECT VALUE { \"id\": c.id, \"tags\": c.tags } FROM personItem c WHERE (c.id = @p0) AND (c.homeAddress.city = @p1)",
                        List.of("1", "x")));
    }

    /** Each segment is named as a top-level property is: by its {@code @Column} name, else by its name under the naming policy. */
    @Test
    public void testSubEntityPathFollowsNamingPolicyAndColumnNames() {
        assertAll(
                () -> assertQuery(NamingPolicy.SNAKE_CASE, PersonItem.class, null, Filters.and(Filters.eq("homeAddress.zipCode", 1), Filters.eq("id", "1")),
                        "SELECT * FROM person_item c WHERE (c.home_address.zip_code = @p0) AND (c.id = @p1)", List.of(1, "1")),
                () -> assertQuery(NamingPolicy.SCREAMING_SNAKE_CASE, PersonItem.class, null, Filters.eq("homeAddress.zipCode", 1),
                        "SELECT * FROM PERSON_ITEM c WHERE c.HOME_ADDRESS.ZIP_CODE = @p0", List.of(1)),
                // a nested @Column name: a plain name, one that needs the bracket accessor, a reserved word, a number, a path
                () -> assertQuery(NamingPolicy.SNAKE_CASE, PersonItem.class, null,
                        Filters.and(Filters.eq("homeAddress.street", "s"), Filters.eq("homeAddress.houseNo", 2), Filters.eq("homeAddress.value", 3),
                                Filters.eq("homeAddress.rate", 4), Filters.eq("homeAddress.lat", 5)),
                        "SELECT * FROM person_item c WHERE (c.home_address.streetName = @p0) AND (c.home_address[\"house-no\"] = @p1)"
                                + " AND (c.home_address[\"value\"] = @p2) AND (c.home_address[\"1.5\"] = @p3) AND (c.home_address.geo.lat = @p4)",
                        List.of("s", 2, 3, 4, 5)),
                // a property name that is a reserved word is written with the bracket accessor at every level
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ReservedPathItem.class, null, Filters.eq("order.city", "x"),
                        "SELECT * FROM reservedPathItem c WHERE c[\"order\"].city = @p0", List.of("x")),
                // more than one level
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.eq("homeAddress.country.isoCode", "x"),
                        "SELECT * FROM personItem c WHERE c.homeAddress.country.isoCode = @p0", List.of("x")),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, PersonItem.class, null, Filters.eq("homeAddress.country.isoCode", "x"),
                        "SELECT * FROM person_item c WHERE c.home_address.country.iso_code = @p0", List.of("x")));
    }

    /** The same path spelled in a raw expression is mapped like the value condition; other spellings are sent as written, as before. */
    @Test
    public void testSubEntityPathInRawExpression() {
        assertAll(() -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null,
                Filters.expr("homeAddress.city = 'x' AND UPPER(workAddress.city) = 'Y' AND homeAddress.city IS NULL"),
                "SELECT * FROM personItem c WHERE c.homeAddress.city = 'x' AND UPPER(c.workAddress.city) = 'Y' AND IS_NULL(c.homeAddress.city)", List.of()),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, PersonItem.class, null, Filters.expr("homeAddress.zipCode > 1 AND homeAddress.houseNo = 2"),
                        "SELECT * FROM person_item c WHERE c.home_address.zip_code > 1 AND c.home_address[\"house-no\"] = 2", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.expr("(flag ? homeAddress.city : id) = 'a'"),
                        "SELECT * FROM personItem c WHERE (c.flag ? c.homeAddress.city : c.id) = 'a'", List.of()),
                // already qualified, bracket accessors, an unknown member: as written
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null,
                        Filters.expr("c.homeAddress.city = 'x' AND c[\"homeAddress\"][\"city\"] = 'x' AND homeAddress.other = 1 AND homeAddress[\"city\"] = 2"),
                        "SELECT * FROM personItem c WHERE c.homeAddress.city = 'x' AND c[\"homeAddress\"][\"city\"] = 'x' AND c.homeAddress.other = 1"
                                + " AND c.homeAddress[\"city\"] = 2",
                        List.of()),
                // sub-query text is not mapped by the SQL builder
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null,
                        Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t = c.homeAddress.city AND t != ?", List.of("z"))),
                        "SELECT * FROM personItem c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t = c.homeAddress.city AND t != @p0)", List.of("z")));
    }

    /** Neighbours that are no sub-entity path to the SQL builder keep their rendering. */
    @Test
    public void testNeighboursOfSubEntityPath() {
        assertAll(
                // an @Column bean property is an ordinary property, a path through it an ordinary path
                () -> assertQuery(NamingPolicy.SNAKE_CASE, PersonItem.class, null,
                        Filters.and(Filters.eq("billingInfo", "x"), Filters.eq("billingInfo.city", "y")),
                        "SELECT * FROM person_item c WHERE (c.billing_info = @p0) AND (c.billing_info.city = @p1)", List.of("x", "y")),
                // the property under its own name; a path through a @JsonXmlField alias is sent as written
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.and(Filters.eq("office.city", "x"), Filters.eq("hq.city", "y")),
                        "SELECT * FROM personItem c WHERE (c.office.city = @p0) AND (c.hq.city = @p1)", List.of("x", "y")),
                // a path through a @NonColumn bean property is not mapped
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.eq("hidden.city", "x"),
                        "SELECT * FROM personItem c WHERE c.hidden.city = @p0", List.of("x")),
                // the whole property is still rejected, and so is selecting the path
                () -> assertTrue(assertThrows(IllegalArgumentException.class,
                        () -> new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE).streamItems(Filters.isNull("homeAddress"), PersonItem.class))
                                .getMessage()
                                .startsWith("Cannot use 'homeAddress' in a condition: property 'homeAddress' of PersonItem is a bean-typed")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class,
                        () -> new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE).streamItems(List.of("homeAddress.city"),
                                Filters.eq("homeAddress.city", "x"), PersonItem.class)).getMessage().startsWith("Cannot select 'homeAddress.city'")),
                // an entity without sub-entity properties is built as before
                () -> assertQuery(NamingPolicy.SNAKE_CASE, Address.class, List.of("zipCode"), Filters.eq("street", "s"),
                        "SELECT VALUE { \"zipCode\": c.zip_code } FROM address c WHERE c.streetName = @p0", List.of("s")));
    }

    /**
     * A path through a collection of beans ({@code homes.city}) was rendered through the element class's table name too. The document
     * path is undefined for an array, so the condition is rejected before the query is sent, as a value condition and in a raw
     * expression; an index, a sub-query over the array and the bracket accessor are sent as written.
     */
    @Test
    public void testConditionOnPathThroughBeanCollectionIsRejected() {
        final String message = "Cannot use 'homes.city' in a condition: property 'homes' of PersonItem is a collection or array of beans, and a path through an"
                + " array has no value in Cosmos DB, so the condition would silently match nothing. Test its elements with a subquery, for example"
                + " Filters.exists(Filters.subQuery(\"SELECT VALUE 1 FROM t IN c.homes WHERE t.city = ?\", List.of(value)))";

        assertAll(() -> assertEquals(message, rejection(NamingPolicy.CAMEL_CASE, Filters.eq("homes.city", "x"))),
                () -> assertEquals(message, rejection(NamingPolicy.CAMEL_CASE, Filters.or(Filters.eq("id", "1"), Filters.not(Filters.isNull("homes.city"))))),
                () -> assertEquals(message, rejection(NamingPolicy.CAMEL_CASE, Filters.in("homes.city", List.of("a", "b")))),
                () -> assertEquals(message, rejection(NamingPolicy.CAMEL_CASE, Filters.between("homes.city", "a", "b"))),
                () -> assertEquals(message, rejection(NamingPolicy.CAMEL_CASE, Filters.expr("UPPER(homes.city) = 'X'"))),
                () -> assertEquals(message, rejection(NamingPolicy.CAMEL_CASE, Filters.expr("c.homes.city = 'x'"))),
                // the example names the array and the member as the document has them
                () -> assertEquals(message.replace("c.homes", "c.HOMES").replace("t.city", "t.CITY"),
                        rejection(NamingPolicy.SCREAMING_SNAKE_CASE, Filters.eq("homes.city", "x"))),
                // a collection below a bean property
                () -> assertEquals(
                        "Cannot use 'homeAddress.phones.number' in a condition: property 'homeAddress.phones' of PersonItem is a collection or array of"
                                + " beans, and a path through an array has no value in Cosmos DB, so the condition would silently match nothing. Test its"
                                + " elements with a subquery, for example Filters.exists(Filters.subQuery(\"SELECT VALUE 1 FROM t IN"
                                + " c.home_address.phones WHERE t.number = ?\", List.of(value)))",
                        rejection(NamingPolicy.SNAKE_CASE, Filters.eq("homeAddress.phones.number", "1"))),
                // neighbours
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null,
                        Filters.and(Filters.expr("homes[0].city = 'x'"),
                                Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.homes WHERE t.city = ?", List.of("x")))),
                        "SELECT * FROM personItem c WHERE (c.homes[0].city = 'x') AND (EXISTS (SELECT VALUE 1 FROM t IN c.homes WHERE t.city = @p0))",
                        List.of("x")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.expr("ARRAY_LENGTH(homeAddress.phones) > 1"),
                        "SELECT * FROM personItem c WHERE ARRAY_LENGTH(c.homeAddress.phones) > 1", List.of()));
    }

    private String rejection(final NamingPolicy namingPolicy, final Condition condition) {
        return assertThrows(IllegalArgumentException.class, () -> new CosmosContainerExecutor(container, namingPolicy).streamItems(condition, PersonItem.class))
                .getMessage();
    }

    /**
     * Regression (in the rejection above): such a path was mapped to a marker text that was looked for in the generated query, at
     * first by its control character alone, so that character in user text failed with {@code StringIndexOutOfBoundsException} or was
     * reported as a path. The path is rejected when the SQL builder resolves it now; user text is sent as written.
     */
    @Test
    public void testControlCharacterInUserTextIsNoRejectedPath() {
        final String message = "Cannot use 'homes.city' in a condition: property 'homes' of PersonItem is a collection or array of beans, and a path through an"
                + " array has no value in Cosmos DB, so the condition would silently match nothing. Test its elements with a subquery, for example"
                + " Filters.exists(Filters.subQuery(\"SELECT VALUE 1 FROM t IN c.homes WHERE t.city = ?\", List.of(value)))";

        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.expr("id = 'a\u0001b'"),
                        "SELECT * FROM personItem c WHERE c.id = 'a\u0001b'", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.expr("id = '\u0001'"),
                        "SELECT * FROM personItem c WHERE c.id = '\u0001'", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.expr("id = '\u0001a\u0001b\u0001'"),
                        "SELECT * FROM personItem c WHERE c.id = '\u0001a\u0001b\u0001'", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalItem.class, null, Filters.expr("id = '\u0001' AND x > 1.5"),
                        "SELECT * FROM decimalItem c WHERE c.id = '\u0001' AND c.x > 1.5", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, Filters.eq("id", "a\u0001b"), "SELECT * FROM personItem c WHERE c.id = @p0",
                        List.of("a\u0001b")),
                // the path is still rejected, with its own name, beside such text
                () -> assertEquals(message, rejection(NamingPolicy.CAMEL_CASE, Filters.expr("id = '\u0001' AND homes.city = 1"))), () -> assertEquals(message,
                        rejection(NamingPolicy.CAMEL_CASE, Filters.and(Filters.expr("id = 'a\u0001b\u0001c'"), Filters.eq("homes.city", "x")))));
    }

    // ---- a @Column name that spells a number -----------------------------------------------------------------------------------

    /**
     * Regression: with {@code @Column("1.5")}, the number {@code 1.5} written in a raw expression, a selected expression or sub-query
     * text became the field {@code c["1.5"]}, silently comparing against another field. A number the user writes is a number.
     */
    @Test
    public void testNumberLiteralIsNeverANumericColumn() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalItem.class, null, Filters.expr("x > 1.5 OR x > 1.50"),
                        "SELECT * FROM decimalItem c WHERE c.x > 1.5 OR c.x > 1.50", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalItem.class, null, Filters.expr("x > .5 AND x < 1. AND x != +7 AND x != 1e+5"),
                        "SELECT * FROM decimalItem c WHERE c.x > .5 AND c.x < 1. AND c.x != +7 AND c.x != 1e+5", List.of()),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, DecimalItem.class, null, Filters.expr("x IN (1.5, .5, +7) AND 1.5 < x"),
                        "SELECT * FROM decimal_item c WHERE c.x IN (1.5, .5, +7) AND 1.5 < c.x", List.of()),
                () -> assertQuery(NamingPolicy.SCREAMING_SNAKE_CASE, DecimalItem.class, null, Filters.expr("X > 1.5"),
                        "SELECT * FROM DECIMAL_ITEM c WHERE c.X > 1.5", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalItem.class, List.of("x + 1.5", "id"), Filters.eq("id", "1"),
                        "SELECT VALUE { \"x + 1.5\": c.x + 1.5, \"id\": c.id } FROM decimalItem c WHERE c.id = @p0", List.of("1")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalItem.class, null,
                        Filters.and(Filters.eq("id", "1"),
                                Filters.exists(Filters.subQuery("SELECT VALUE t FROM t IN c.tags WHERE t.n > 1.5 AND t.m = ?", List.of(2)))),
                        "SELECT * FROM decimalItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t.n > 1.5 AND t.m = @p1))",
                        List.of("1", 2)));
    }

    /** The column is reached through its property name: in value conditions, in a raw expression, in a selection and in a selected expression. */
    @Test
    public void testNumericColumnIsReachedThroughItsPropertyName() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalItem.class, null, Filters.expr("rate > 1.5 AND half < .5 AND plus7 = +7 AND one >= 1."),
                        "SELECT * FROM decimalItem c WHERE c[\"1.5\"] > 1.5 AND c[\".5\"] < .5 AND c[\"+7\"] = +7 AND c[\"1.\"] >= 1.", List.of()),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, DecimalItem.class, null, Filters.expr("rate > 1.5 AND rate IS NOT NULL AND ABS(rate - 1.5) < x"),
                        "SELECT * FROM decimal_item c WHERE c[\"1.5\"] > 1.5 AND NOT IS_NULL(c[\"1.5\"]) AND ABS(c[\"1.5\"] - 1.5) < c.x", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalItem.class, List.of("rate", "half", "one", "plus7", "exp"),
                        Filters.and(Filters.eq("rate", 1), Filters.gt("half", 2), Filters.between("one", 3, 4), Filters.in("plus7", List.of(5)),
                                Filters.isNull("exp"), Filters.like("rate", "1%")),
                        "SELECT VALUE { \"rate\": c[\"1.5\"], \"half\": c[\".5\"], \"one\": c[\"1.\"], \"plus7\": c[\"+7\"], \"exp\": c[\"1e+5\"] }"
                                + " FROM decimalItem c WHERE (c[\"1.5\"] = @p0) AND (c[\".5\"] > @p1) AND (c[\"1.\"] BETWEEN @p2 AND @p3)"
                                + " AND (c[\"+7\"] IN (@p4)) AND (IS_NULL(c[\"1e+5\"])) AND (c[\"1.5\"] LIKE @p5)",
                        List.of(1, 2, 3, 4, 5, "1%")),
                () -> assertQuery(NamingPolicy.SCREAMING_SNAKE_CASE, DecimalItem.class, List.of("rate"), Filters.isNotNull("rate"),
                        "SELECT VALUE { \"rate\": c[\"1.5\"] } FROM DECIMAL_ITEM c WHERE NOT IS_NULL(c[\"1.5\"])", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalItem.class, List.of("rate + 1.5", "rate"), null,
                        "SELECT VALUE { \"rate + 1.5\": c[\"1.5\"] + 1.5, \"rate\": c[\"1.5\"] } FROM decimalItem c", List.of()),
                // the bracket accessor and the alias-qualified property name written by the user are the column too
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalItem.class, null, Filters.expr("c[\"1.5\"] > 1.5 AND c.rate < 1.5"),
                        "SELECT * FROM decimalItem c WHERE c[\"1.5\"] > 1.5 AND c[\"1.5\"] < 1.5", List.of()),
                // neighbours: a numeric name the builder writes after the alias, and one that is no number, are unchanged
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalItem.class, List.of("year"),
                        Filters.and(Filters.eq("year", 1), Filters.expr("x = 2023 AND total > 0 AND 2023 sum > 0")),
                        "SELECT VALUE { \"year\": c[\"2023\"] } FROM decimalItem c WHERE (c[\"2023\"] = @p0) AND (c.x = 2023 AND c[\"2023 sum\"] > 0"
                                + " AND c[\"2023 sum\"] > 0)",
                        List.of(1)));
    }

    /** A blank or null selection is rejected with the SQL builder's own message, also for an entity with its own mapping. */
    @Test
    public void testBlankSelectionIsRejectedLikeTheSqlBuilderDoes() {
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE);

        assertAll(
                () -> assertEquals(
                        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Arrays.asList("id", " "), null, Address.class)).getMessage(),
                        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Arrays.asList("id", " "), null, DecimalItem.class))
                                .getMessage()),
                () -> assertEquals(
                        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Arrays.asList(null, "id"), null, Address.class)).getMessage(),
                        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Arrays.asList(null, "id"), null, PersonItem.class))
                                .getMessage()),
                () -> assertEquals("propOrColumnNames[1] must not be null, empty, or blank",
                        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Arrays.asList("id", ""), null, DecimalItem.class))
                                .getMessage()),
                // an empty selection selects whole items
                () -> assertQuery(NamingPolicy.CAMEL_CASE, DecimalItem.class, List.of(), null, "SELECT * FROM decimalItem c", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, PersonItem.class, null, null, "SELECT * FROM personItem c", List.of()));
    }

    private void assertQuery(final NamingPolicy namingPolicy, final Class<?> type, final List<String> selectPropNames, final Condition condition,
            final String expectedQuery, final List<?> expectedParameters) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(selectPropNames, condition, type).toList();

        final SqlQuerySpec spec = query.getValue();
        assertEquals(expectedQuery, spec.getQueryText());
        assertEquals(expectedParameters, spec.getParameters().stream().map(p -> p.getValue(Object.class)).toList());
    }

    public static class Country {
        public String isoCode;
    }

    public static class Phone {
        public String number;
    }

    public static class Address {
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
        public Address homeAddress;
        public Address workAddress;
        public List<Address> homes;
        @Column
        public Address billingInfo;
        @JsonXmlField(aliases = { "hq" })
        public Address office;
        @NonColumn
        public Address hidden;
        public List<String> tags;
    }

    public static class ReservedPathItem {
        public String id;
        public Address order;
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
        @Column("2023")
        public int year;
        @Column("2023 sum")
        public int total;
    }
}
