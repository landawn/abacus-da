package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.NonColumn;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.da.QueryBuilderLeakAssertions;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Regression tests for the second 2026-11-21 pass over conditions on a path through a bean-typed property: a path through an array
 * of beans is rejected like one through a collection of beans, a nested {@code @Column} name that starts with the item alias
 * continues the nested path, user text can never be mistaken for the rejection (which is decided when the SQL builder resolves the
 * path, not by searching the generated query), and the rejection's example names the member as the document has it.
 */
public class CosmosContainerExecutorFix20261121R2Test extends MockitoTestBase {

    private static final List<NamingPolicy> POLICIES = List.of(NamingPolicy.CAMEL_CASE, NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE);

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

    // ---- 1. a path through an array of beans -----------------------------------------------------------------------------------

    /**
     * Regression: on {@code Address[] homes}, {@code Filters.eq("homes.city", "x")} was sent as {@code c.homes.city = @p0}, which is
     * undefined for an array and silently matched nothing; only a {@code List<Address>} was rejected. An array is rejected with the
     * same message, as a value condition, in a raw expression and alias-qualified.
     */
    @Test
    public void testConditionOnPathThroughBeanArrayIsRejected() {
        final String camel = arrayMessage("homes.city", "homes", "ArrayItem", "c.homes", "t.city");

        assertAll(() -> assertEquals(camel, rejection(NamingPolicy.CAMEL_CASE, ArrayItem.class, Filters.eq("homes.city", "x"))),
                () -> assertEquals(camel,
                        rejection(NamingPolicy.CAMEL_CASE, ArrayItem.class, Filters.or(Filters.eq("id", "1"), Filters.not(Filters.isNull("homes.city"))))),
                () -> assertEquals(camel, rejection(NamingPolicy.CAMEL_CASE, ArrayItem.class, Filters.in("homes.city", List.of("a", "b")))),
                () -> assertEquals(camel, rejection(NamingPolicy.CAMEL_CASE, ArrayItem.class, Filters.between("homes.city", "a", "b"))),
                () -> assertEquals(camel, rejection(NamingPolicy.CAMEL_CASE, ArrayItem.class, Filters.expr("UPPER(homes.city) = 'X'"))),
                () -> assertEquals(camel, rejection(NamingPolicy.CAMEL_CASE, ArrayItem.class, Filters.expr("id = '1' AND c.homes.city = 'x'"))),
                () -> assertEquals(arrayMessage("homes.zipCode", "homes", "ArrayItem", "c.homes", "t.zip_code"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayItem.class, Filters.eq("homes.zipCode", 1))),
                () -> assertEquals(arrayMessage("homes.zipCode", "homes", "ArrayItem", "c.HOMES", "t.ZIP_CODE"),
                        rejection(NamingPolicy.SCREAMING_SNAKE_CASE, ArrayItem.class, Filters.eq("homes.zipCode", 1))),
                // the same wording for a List and a Set of beans
                () -> assertEquals(arrayMessage("homeList.city", "homeList", "ArrayItem", "c.homeList", "t.city"),
                        rejection(NamingPolicy.CAMEL_CASE, ArrayItem.class, Filters.eq("homeList.city", "x"))),
                () -> assertEquals(arrayMessage("homeSet.city", "homeSet", "ArrayItem", "c.homeSet", "t.city"),
                        rejection(NamingPolicy.CAMEL_CASE, ArrayItem.class, Filters.eq("homeSet.city", "x"))),
                // an entity whose only special property is the array
                () -> assertEquals(arrayMessage("homes.city", "homes", "ArrayOnlyItem", "c.homes", "t.city"),
                        rejection(NamingPolicy.CAMEL_CASE, ArrayOnlyItem.class, Filters.eq("homes.city", "x"))),
                () -> assertEquals(arrayMessage("homes.city", "homes", "ArrayOnlyItem", "c.homes", "t.city"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayOnlyItem.class, Filters.expr("homes.city IS NULL"))));
    }

    /** An array below a bean property, below a collection and below another array, and a collection below an array. */
    @Test
    public void testNestedPathThroughBeanArrayIsRejected() {
        assertAll(
                () -> assertEquals(arrayMessage("main.phoneArr.areaCode", "main.phoneArr", "ArrayItem", "c.main.phone_arr", "t.area_code"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayItem.class, Filters.eq("main.phoneArr.areaCode", 1))),
                () -> assertEquals(arrayMessage("main.phoneArr.areaCode", "main.phoneArr", "ArrayItem", "c.main.phoneArr", "t.areaCode"),
                        rejection(NamingPolicy.CAMEL_CASE, ArrayItem.class, Filters.expr("c.main.phoneArr.areaCode > 1"))),
                // The first array on the path is the one named. Regression: the example then tested the rest as one path
                // (t.phone_arr.area_code), which runs through the second array and matches nothing; each array has its own sub-query.
                () -> assertEquals(
                        subQueryMessage("homes.phoneArr.areaCode", "homes", "ArrayItem",
                                "SELECT VALUE 1 FROM t IN c.homes WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.phone_arr WHERE t2.area_code = ?)"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayItem.class, Filters.eq("homes.phoneArr.areaCode", 1))),
                () -> assertEquals(
                        subQueryMessage("homes.phones.areaCode", "homes", "ArrayItem",
                                "SELECT VALUE 1 FROM t IN c.homes WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.phones WHERE t2.area_code = ?)"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayItem.class, Filters.eq("homes.phones.areaCode", 1))),
                () -> assertEquals(
                        subQueryMessage("homeList.phoneArr.ext", "homeList", "ArrayItem",
                                "SELECT VALUE 1 FROM t IN c.HOME_LIST WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.PHONE_ARR WHERE t2.no = ?)"),
                        rejection(NamingPolicy.SCREAMING_SNAKE_CASE, ArrayItem.class, Filters.eq("homeList.phoneArr.ext", 1))),
                // three levels, with a bean between the arrays and a bracket accessor (quoted as Java source)
                () -> assertEquals(
                        subQueryMessage("levels.next.levels.levels.houseNo", "levels", "Level",
                                "SELECT VALUE 1 FROM t IN c.levels WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.next.levels WHERE EXISTS (SELECT VALUE 1"
                                        + " FROM t3 IN t2.levels WHERE t3[\\\"house-no\\\"] = ?))"),
                        rejection(NamingPolicy.CAMEL_CASE, Level.class, Filters.eq("levels.next.levels.levels.houseNo", 1))),
                () -> assertEquals(arrayMessage("homes.country.isoCode", "homes", "ArrayItem", "c.homes", "t.country.iso_code"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayItem.class, Filters.eq("homes.country.isoCode", "x"))));
    }

    /**
     * Regression: a path through an array or a collection of beans that ENDS at a bean or at another collection or array was
     * taken for no such path and sent as written: {@code Filters.isNull("homes.country")} on {@code Home[] homes} rendered
     * {@code IS_NULL(c.homes.country)}, which never evaluates {@code country} on an element and silently matched nothing. It is
     * rejected like {@code homes.city}, whatever the last property is.
     */
    @Test
    public void testPathThroughArrayEndingAtABeanOrAnArrayIsRejected() {
        for (final NamingPolicy namingPolicy : List.of(NamingPolicy.CAMEL_CASE, NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE)) {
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

            // the array below a bean, ending at an element bean's array
            assertTrue(rejection(namingPolicy, ArrayItem.class, Filters.isNull("main.phones.number")).startsWith("Cannot use 'main.phones.number'"),
                    namingPolicy.name());
        }

        // a path through beans only may end at a bean or an array: that is a document path
        assertQuery(NamingPolicy.CAMEL_CASE, ArrayItem.class, null,
                Filters.and(Filters.expr("IS_DEFINED(main.country)"), Filters.expr("ARRAY_LENGTH(main.phones) > 1")),
                "SELECT * FROM arrayItem c WHERE (IS_DEFINED(c.main.country)) AND (ARRAY_LENGTH(c.main.phones) > 1)", List.of());
    }

    /**
     * What is no path through an array of beans to the SQL builder keeps its rendering: the whole array, an index, a sub-query, an
     * unknown member, an array marked {@code @Column} or {@code @NonColumn}, an array of values, and the containers whose document
     * value is no array ({@code Optional}, {@code Map}).
     */
    @Test
    public void testNeighboursOfBeanArrayPath() {
        assertAll(
                () -> assertQuery(NamingPolicy.SNAKE_CASE, ArrayItem.class, List.of("id", "homes"),
                        Filters.and(Filters.isNotNull("homes"), Filters.expr("ARRAY_LENGTH(homes) > 1 AND homes[0].zipCode = 2")),
                        "SELECT VALUE { \"id\": c.id, \"homes\": c.homes } FROM array_item c WHERE (NOT IS_NULL(c.homes)) AND (ARRAY_LENGTH(c.homes) > 1"
                                + " AND c.homes[0].zip_code = 2)",
                        List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ArrayItem.class, null,
                        Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.homes WHERE t.city = ?", List.of("x"))),
                        "SELECT * FROM arrayItem c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.homes WHERE t.city = @p0)", List.of("x")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ArrayItem.class, null,
                        Filters.and(Filters.eq("homes.other", 1), Filters.eq("main.phoneArr.other", 2)),
                        "SELECT * FROM arrayItem c WHERE (c.homes.other = @p0) AND (c.main.phoneArr.other = @p1)", List.of(1, 2)),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, ArrayItem.class, null,
                        Filters.and(Filters.eq("colHomes.zipCode", 1), Filters.eq("hiddenHomes.zipCode", 2), Filters.eq("tags.zipCode", 3)),
                        "SELECT * FROM array_item c WHERE (c.col_homes.zip_code = @p0) AND (c.hidden_homes.zip_code = @p1) AND (c.tags.zip_code = @p2)",
                        List.of(1, 2, 3)),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, ArrayItem.class, null,
                        Filters.and(Filters.eq("optHome.zipCode", 1), Filters.eq("homeMap.k.zipCode", 2)),
                        "SELECT * FROM array_item c WHERE (c.opt_home.zip_code = @p0) AND (c.home_map.k.zip_code = @p1)", List.of(1, 2)),
                // a bean property next to the arrays is still the document path
                () -> assertQuery(NamingPolicy.SNAKE_CASE, ArrayItem.class, null, Filters.eq("main.zipCode", 1),
                        "SELECT * FROM array_item c WHERE c.main.zip_code = @p0", List.of(1)),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ArrayOnlyItem.class, List.of("id"), Filters.eq("id", "1"),
                        "SELECT VALUE { \"id\": c.id } FROM arrayOnlyItem c WHERE c.id = @p0", List.of("1")));
    }

    /** A selected path through an array of beans yielded no value either; it is rejected with a message worded for a selection. */
    @Test
    public void testSelectionOfPathThroughBeanArrayIsRejected() {
        final String message = "Cannot select '%s': property 'homes' of ArrayItem is a collection or array of beans, and a path through an array has no"
                + " value in Cosmos DB, so the projection would silently yield no value. Select the array itself with the bracket accessor, c[\"homes\"], and read the members from"
                + " its elements";

        assertAll(
                () -> assertEquals(String.format(message, "homes.city"),
                        assertThrows(IllegalArgumentException.class,
                                () -> new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE).streamItems(List.of("id", "homes.city"), null,
                                        ArrayItem.class)).getMessage()),
                () -> assertEquals(String.format(message, "UPPER(c.homes.city)"),
                        assertThrows(IllegalArgumentException.class,
                                () -> new CosmosContainerExecutor(container, NamingPolicy.SNAKE_CASE).streamItems(List.of("UPPER(c.homes.city)"), null,
                                        ArrayItem.class)).getMessage()),
                // quoted text and an index are no such path
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ArrayItem.class, List.of("homes[0].city"), null,
                        "SELECT VALUE { \"homes[0].city\": c.homes[0].city } FROM arrayItem c", List.of()));
    }

    // ---- 2. a nested @Column name that starts with the item alias --------------------------------------------------------------

    /**
     * Regression: a nested property with {@code @Column("c[\"first.name\"]")} or {@code @Column("c.geo.city")} was rendered with a
     * member named {@code c} ({@code c.home.c["first.name"]}, {@code c.home.c.geo.city}). At the top level the leading {@code c} of
     * such a name is the item alias; nested, it is dropped and the rest continues the path. A plain path ({@code geo.lat}) and a
     * column named just {@code c} are unchanged.
     */
    @Test
    public void testNestedColumnNameStartingWithTheAliasContinuesTheNestedPath() {
        for (final NamingPolicy policy : POLICIES) {
            final String from = policy == NamingPolicy.CAMEL_CASE ? "aliasItem" : policy == NamingPolicy.SNAKE_CASE ? "alias_item" : "ALIAS_ITEM";
            final String home = policy == NamingPolicy.SCREAMING_SNAKE_CASE ? "c.HOME" : "c.home";

            assertAll(policy.name(),
                    // c["x"]-style, c.x-style, plain path, and the column named c
                    () -> assertQuery(policy, AliasItem.class, null,
                            Filters.and(Filters.eq("home.first", "a"), Filters.eq("home.geoCity", "b"), Filters.eq("home.lat", 1), Filters.eq("home.cee", 2),
                                    Filters.eq("home.second", 3), Filters.eq("home.deep", 4)),
                            "SELECT * FROM " + from + " c WHERE (" + home + "[\"first.name\"] = @p0) AND (" + home + ".geo.city = @p1) AND (" + home
                                    + ".geo.lat = @p2) AND (" + home + ".c = @p3) AND (" + home + "['second name'] = @p4) AND (" + home
                                    + ".a[\"b.c\"].d = @p5)",
                            List.of("a", "b", 1, 2, 3, 4)),
                    // spelled in a raw expression, bare and alias-qualified
                    () -> assertQuery(policy, AliasItem.class, null,
                            Filters.expr("home.first = 'a' AND c.home.geoCity = 'b' AND UPPER(home.first) = 'A' AND home.lat > 1"),
                            "SELECT * FROM " + from + " c WHERE " + home + "[\"first.name\"] = 'a' AND " + home + ".geo.city = 'b' AND UPPER(" + home
                                    + "[\"first.name\"]) = 'A' AND " + home + ".geo.lat > 1",
                            List.of()),
                    // the same names at the top level, where the alias is the alias (unchanged)
                    () -> assertQuery(policy, AliasItem.class, null, Filters.and(Filters.eq("first", "a"), Filters.eq("geoCity", "b"), Filters.eq("lat", 1)),
                            "SELECT * FROM " + from + " c WHERE (c[\"first.name\"] = @p0) AND (c.geo.city = @p1) AND (c.geo.lat = @p2)", List.of("a", "b", 1)),
                    // and of the nested class queried on its own
                    () -> assertQuery(policy, AliasHome.class, null, Filters.and(Filters.eq("first", "a"), Filters.eq("geoCity", "b"), Filters.eq("lat", 1)),
                            "SELECT * FROM "
                                    + (policy == NamingPolicy.CAMEL_CASE ? "aliasHome" : policy == NamingPolicy.SNAKE_CASE ? "alias_home" : "ALIAS_HOME")
                                    + " c WHERE (c[\"first.name\"] = @p0) AND (c.geo.city = @p1) AND (c.geo.lat = @p2)",
                            List.of("a", "b", 1)));
        }
    }

    // ---- 3. user text is never the rejection -----------------------------------------------------------------------------------

    /**
     * Regression: on an entity with a collection of beans, a property mapped with a {@code @Column} name starting with U+0001 was
     * taken for the internal marker of a rejected path and failed with {@code StringIndexOutOfBoundsException}, and a string literal
     * equal to a marker ({@code '\u0001homes\u0001city\u0001'}) rejected a valid query. No text is searched for anything now.
     */
    @Test
    public void testMarkerLikeUserTextIsNoRejectedPath() {
        final String marker = "\u0001homes\u0001city\u0001";

        assertAll(
                // a @Column name starting with the control character, and one that spells a whole former marker
                () -> assertQuery(NamingPolicy.CAMEL_CASE, MarkerItem.class, List.of("ctl", "id"),
                        Filters.and(Filters.eq("ctl", "x"), Filters.expr("ctl IS NULL OR spelled = 1")),
                        "SELECT VALUE { \"ctl\": c[\"\\u0001foo\"], \"id\": c.id } FROM markerItem c WHERE (c[\"\\u0001foo\"] = @p0)"
                                + " AND (IS_NULL(c[\"\\u0001foo\"]) OR c[\"\\u0001homes\\u0001city\\u0001\"] = 1)",
                        List.of("x")),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, MarkerItem.class, null, Filters.eq("spelled", 1),
                        "SELECT * FROM marker_item c WHERE c[\"\\u0001homes\\u0001city\\u0001\"] = @p0", List.of(1)),
                // a string literal that equals a former marker exactly, alone and inside other text
                () -> assertQuery(NamingPolicy.CAMEL_CASE, MarkerItem.class, null, Filters.expr("id = '" + marker + "'"),
                        "SELECT * FROM markerItem c WHERE c.id = '" + marker + "'", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, MarkerItem.class, null, Filters.expr("id = 'x" + marker + "y' AND home.city = \"" + marker + "\""),
                        "SELECT * FROM markerItem c WHERE c.id = 'x" + marker + "y' AND c.home.city = \"" + marker + "\"", List.of()),
                // a parameter value, sub-query text and a comment in it
                () -> assertQuery(NamingPolicy.CAMEL_CASE, MarkerItem.class, null,
                        Filters.and(Filters.eq("id", marker),
                                Filters.exists(Filters.subQuery(
                                        "SELECT VALUE 1 FROM t IN c.homes WHERE t.city = '" + marker + "' /* " + marker + " */ AND t.x = ?", List.of(marker)))),
                        "SELECT * FROM markerItem c WHERE (c.id = @p0) AND (EXISTS (SELECT VALUE 1 FROM t IN c.homes WHERE t.city = '" + marker
                                + "'   AND t.x = @p1))",
                        List.of(marker, marker)),
                // the text of the internal sentinel is ordinary text too
                () -> assertQuery(NamingPolicy.CAMEL_CASE, MarkerItem.class, null, Filters.expr("id = '<path through an array of beans>'"),
                        "SELECT * FROM markerItem c WHERE c.id = '<path through an array of beans>'", List.of()),
                // the path itself is still rejected beside any such text, with its own name
                () -> assertEquals(arrayMessage("homes.city", "homes", "MarkerItem", "c.homes", "t.city"),
                        rejection(NamingPolicy.CAMEL_CASE, MarkerItem.class, Filters.expr("id = '" + marker + "' AND homes.city = 1"))),
                () -> assertEquals(arrayMessage("homes.city", "homes", "MarkerItem", "c.homes", "t.city"),
                        rejection(NamingPolicy.CAMEL_CASE, MarkerItem.class, Filters.and(Filters.eq("ctl", marker), Filters.eq("homes.city", "x")))));
    }

    /** The rejection is thrown while the SQL builder builds the condition; its pooled buffer is released all the same. */
    @Test
    public void testRejectedArrayPathReleasesTheSqlBuilder() {
        for (final NamingPolicy policy : POLICIES) {
            final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, policy);

            for (final Condition condition : List.of(Filters.eq("homes.city", "x"), Filters.expr("UPPER(c.homes.city) = 'X'"),
                    Filters.and(Filters.eq("id", "1"), Filters.or(Filters.eq("main.zipCode", 1), Filters.in("main.phoneArr.areaCode", List.of(1, 2)))))) {
                QueryBuilderLeakAssertions.assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                        () -> executor.streamItems(List.of("id"), condition, ArrayItem.class), "A rejected array path must release the builder");
            }
        }

        // the cached mapping keeps nothing of a rejected query: the next queries of the entity are built as usual
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ArrayItem.class, null, Filters.eq("main.city", "x"),
                        "SELECT * FROM arrayItem c WHERE c.main.city = @p0", List.of("x")),
                () -> assertEquals(arrayMessage("homes.city", "homes", "ArrayItem", "c.homes", "t.city"),
                        rejection(NamingPolicy.CAMEL_CASE, ArrayItem.class, Filters.eq("homes.city", "x"))),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, ArrayItem.class, null, Filters.eq("id", "1"), "SELECT * FROM arrayItem c WHERE c.id = @p0",
                        List.of("1")));
    }

    // ---- 4. the example of the rejection names the stored member ---------------------------------------------------------------

    /**
     * Regression: under {@code SNAKE_CASE}, rejecting {@code homes.zipCode} suggested {@code ... WHERE t.zipCode = ?}, although the
     * element stores {@code zip_code}; a member renamed with {@code @Column} was named by its property too. The example names the
     * member as the document has it, and the first part still names the path as written.
     */
    @Test
    public void testRejectionExampleNamesTheMemberAsTheDocumentHasIt() {
        assertAll(
                () -> assertEquals(arrayMessage("homeList.zipCode", "homeList", "ArrayItem", "c.home_list", "t.zip_code"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayItem.class, Filters.eq("homeList.zipCode", 1))),
                () -> assertEquals(arrayMessage("homeList.zipCode", "homeList", "ArrayItem", "c.HOME_LIST", "t.ZIP_CODE"),
                        rejection(NamingPolicy.SCREAMING_SNAKE_CASE, ArrayItem.class, Filters.eq("homeList.zipCode", 1))),
                () -> assertEquals(arrayMessage("homeList.zipCode", "homeList", "ArrayItem", "c.homeList", "t.zipCode"),
                        rejection(NamingPolicy.CAMEL_CASE, ArrayItem.class, Filters.eq("homeList.zipCode", 1))),
                // a @Column name: plain, needing the bracket accessor (quoted as the Java source of the example needs it), a path, a
                // path with the alias; and a reserved word
                () -> assertEquals(arrayMessage("homeList.street", "homeList", "ArrayItem", "c.home_list", "t.streetName"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayItem.class, Filters.eq("homeList.street", "s"))),
                () -> assertEquals(arrayMessage("homeList.houseNo", "homeList", "ArrayItem", "c.home_list", "t[\\\"house-no\\\"]"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayItem.class, Filters.eq("homeList.houseNo", 1))),
                () -> assertEquals(arrayMessage("homeList.lat", "homeList", "ArrayItem", "c.home_list", "t.geo.lat"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayItem.class, Filters.eq("homeList.lat", 1))),
                () -> assertEquals(arrayMessage("homeList.first", "homeList", "ArrayItem", "c.home_list", "t[\\\"first.name\\\"]"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayItem.class, Filters.eq("homeList.first", "a"))),
                () -> assertEquals(arrayMessage("homeList.value", "homeList", "ArrayItem", "c.homeList", "t[\\\"value\\\"]"),
                        rejection(NamingPolicy.CAMEL_CASE, ArrayItem.class, Filters.eq("homeList.value", 1))),
                () -> assertEquals(arrayMessage("order.phones.number", "order.phones", "ReservedPathItem", "c[\\\"order\\\"].phones", "t.number"),
                        rejection(NamingPolicy.CAMEL_CASE, CosmosContainerExecutorFix20261121Test.ReservedPathItem.class,
                                Filters.eq("order.phones.number", "1"))),
                // nested members
                () -> assertEquals(arrayMessage("homeList.country.isoCode", "homeList", "ArrayItem", "c.home_list", "t.country.iso_code"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayItem.class, Filters.eq("homeList.country.isoCode", "x"))),
                // an array below a bean property: both parts are named as stored
                () -> assertEquals(arrayMessage("main.phones.areaCode", "main.phones", "ArrayItem", "c.main.phones", "t.area_code"),
                        rejection(NamingPolicy.SNAKE_CASE, ArrayItem.class, Filters.eq("main.phones.areaCode", 1))),
                () -> assertEquals(arrayMessage("main.phones.ext", "main.phones", "ArrayItem", "c.MAIN.PHONES", "t.no"),
                        rejection(NamingPolicy.SCREAMING_SNAKE_CASE, ArrayItem.class, Filters.eq("main.phones.ext", 1))));
    }

    // ---- 5. classes that refer to themselves or each other ---------------------------------------------------------------------

    /**
     * Regression: the paths through arrays were enumerated with each class entered once per path, so a self-referential array
     * ({@code Node[] children} in {@code Node}, the usual tree document) was never entered: {@code Node} got no mapping at all and
     * {@code Filters.eq("children.id", v)} was sent as {@code c.children.id = @p0}. The path is walked when it is looked up now, to
     * any depth, also through the collection the SQL builder leaves out as cyclic.
     */
    @Test
    public void testPathThroughSelfReferentialArrayOrCollectionIsRejected() {
        assertAll(
                () -> assertEquals(arrayMessage("children.id", "children", "Node", "c.children", "t.id"),
                        rejection(NamingPolicy.CAMEL_CASE, Node.class, Filters.eq("children.id", "x"))),
                () -> assertEquals(arrayMessage("children.id", "children", "Node", "c.children", "t.id"),
                        rejection(NamingPolicy.CAMEL_CASE, Node.class, Filters.expr("id = '1' AND UPPER(c.children.id) = 'X'"))),
                () -> assertEquals(arrayMessage("children.zipCode", "children", "Node", "c.CHILDREN", "t.ZIP_CODE"),
                        rejection(NamingPolicy.SCREAMING_SNAKE_CASE, Node.class, Filters.in("children.zipCode", List.of(1, 2)))),
                () -> assertEquals(
                        subQueryMessage("children.children.zipCode", "children", "Node",
                                "SELECT VALUE 1 FROM t IN c.children WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.children WHERE t2.zip_code = ?)"),
                        rejection(NamingPolicy.SNAKE_CASE, Node.class, Filters.eq("children.children.zipCode", 1))),
                () -> assertEquals(arrayMessage("parent.children.id", "parent.children", "Node", "c.parent.children", "t.id"),
                        rejection(NamingPolicy.CAMEL_CASE, Node.class, Filters.eq("parent.children.id", "x"))),
                () -> assertEquals(
                        arrayMessage("parent.parent.children.parent.id", "parent.parent.children", "Node", "c.parent.parent.children", "t.parent.id"),
                        rejection(NamingPolicy.CAMEL_CASE, Node.class, Filters.eq("parent.parent.children.parent.id", "x"))),
                // a collection of the class itself, which the SQL builder's mapping leaves out as cyclic
                () -> assertEquals(arrayMessage("more.id", "more", "Node", "c.more", "t.id"),
                        rejection(NamingPolicy.CAMEL_CASE, Node.class, Filters.eq("more.id", "x"))),
                () -> assertEquals(
                        subQueryMessage("more.children.id", "more", "Node",
                                "SELECT VALUE 1 FROM t IN c.more WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.children WHERE t2.id = ?)"),
                        rejection(NamingPolicy.CAMEL_CASE, Node.class, Filters.isNull("more.children.id"))),
                // a selection of such a path
                () -> assertEquals(
                        "Cannot select 'children.id': property 'children' of Node is a collection or array of beans, and a path through an array has no"
                                + " value in Cosmos DB, so the projection would silently yield no value. Select the array itself with the bracket"
                                + " accessor, c[\"children\"], and read the members from its elements",
                        selectionRejection(NamingPolicy.CAMEL_CASE, Node.class, "children.id")),
                () -> assertEquals(
                        "Cannot select 'LOWER(c.parent.more.id)': property 'parent.more' of Node is a collection or array of beans, and a path through an"
                                + " array has no value in Cosmos DB, so the projection would silently yield no value. Select the array itself with the"
                                + " bracket accessor, c[\"parent\"][\"more\"], and read the members from its elements",
                        selectionRejection(NamingPolicy.SNAKE_CASE, Node.class, "LOWER(c.parent.more.id)")),
                // an entity whose only special property is an array of itself
                () -> assertEquals(arrayMessage("kids.id", "kids", "SelfArrayOnly", "c.kids", "t.id"),
                        rejection(NamingPolicy.CAMEL_CASE, SelfArrayOnly.class, Filters.eq("kids.id", "x"))),
                () -> assertEquals(
                        subQueryMessage("kids.kids.kids.id", "kids", "SelfArrayOnly",
                                "SELECT VALUE 1 FROM t IN c.kids WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.kids WHERE EXISTS (SELECT VALUE 1 FROM t3 IN"
                                        + " t2.kids WHERE t3.id = ?))"),
                        rejection(NamingPolicy.SNAKE_CASE, SelfArrayOnly.class, Filters.expr("kids.kids.kids.id = 1"))));
    }

    /** What runs through beans only, ends at a bean or an array, or names no property is sent as written, as before. */
    @Test
    public void testNeighboursOfSelfReferentialPath() {
        assertAll(
                () -> assertQuery(NamingPolicy.CAMEL_CASE, Node.class, null, Filters.and(Filters.eq("parent.id", "a"), Filters.eq("parent.parent.id", "b")),
                        "SELECT * FROM node c WHERE (c.parent.id = @p0) AND (c.parent.parent.id = @p1)", List.of("a", "b")),
                () -> assertQuery(NamingPolicy.SNAKE_CASE, Node.class, null, Filters.expr("parent.zipCode = 1 AND c.parent.parent.zipCode = 2"),
                        "SELECT * FROM node c WHERE c.parent.zip_code = 1 AND c.parent.parent.zip_code = 2", List.of()),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, Node.class, List.of("id", "children"),
                        Filters.and(Filters.eq("children.other", 1), Filters.expr("children[0].id = '3' AND ARRAY_LENGTH(children) > 4")),
                        "SELECT VALUE { \"id\": c.id, \"children\": c.children } FROM node c WHERE (c.children.other = @p0)"
                                + " AND (c.children[0].id = '3' AND ARRAY_LENGTH(c.children) > 4)",
                        List.of(1)),
                // a path through beans only in another letter case is still sent under the naming policy
                () -> assertQuery(NamingPolicy.CAMEL_CASE, Node.class, null, Filters.eq("Parent.Id", "a"), "SELECT * FROM node c WHERE c.parent.id = @p0",
                        List.of("a")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, Node.class, null,
                        Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.children WHERE t.children.id = ?", List.of("x"))),
                        "SELECT * FROM node c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.children WHERE t.children.id = @p0)", List.of("x")),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, SelfArrayOnly.class, List.of("id"), Filters.eq("id", "1"),
                        "SELECT VALUE { \"id\": c.id } FROM selfArrayOnly c WHERE c.id = @p0", List.of("1")));
    }

    /**
     * Regression: only the exact property names were taken for a path through an array or a collection of beans, so the same path
     * in another letter case, with underscores or through a {@code @JsonXmlField} alias ({@code children.Id}, {@code CHILDREN.id})
     * was sent under the naming policy ({@code c.children.id}) and silently matched nothing, while {@code children.id} was
     * rejected. Every spelling the bean's property lookup resolves is rejected, in a condition, a raw expression and a selection.
     */
    @Test
    public void testPathThroughArrayIsRejectedInAnySpelling() {
        for (final String path : List.of("children.Id", "CHILDREN.id", "Children.ID", "more.Id", "MORE.ID", "parent.Children.id", "children.zip_code",
                "children.ZIPCODE", "children.Children.Id")) {
            for (final NamingPolicy namingPolicy : List.of(NamingPolicy.CAMEL_CASE, NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE)) {
                final String name = path + " under " + namingPolicy;

                assertTrue(rejection(namingPolicy, Node.class, Filters.eq(path, "x")).startsWith("Cannot use '" + path + "' in a condition: property '"), name);
                assertTrue(
                        rejection(namingPolicy, Node.class, Filters.expr("UPPER(" + path + ") = 'X'")).startsWith("Cannot use '" + path + "' in a condition"),
                        name);
            }
        }

        // the suggested sub-query names the stored members, whatever the spelling
        assertEquals(arrayMessage("CHILDREN.ZipCode", "CHILDREN", "Node", "c.children", "t.zip_code"),
                rejection(NamingPolicy.SNAKE_CASE, Node.class, Filters.eq("CHILDREN.ZipCode", 1)));

        // a selected path too
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE).streamItems(List.of("children.Id"), null, Node.class)).getMessage()
                        .startsWith("Cannot select 'children.Id'"));
    }

    /** Two classes that hold arrays, collections and beans of each other. */
    @Test
    public void testPathThroughMutuallyRecursiveArraysIsRejected() {
        assertAll(
                () -> assertEquals(arrayMessage("bs.id", "bs", "MutualA", "c.bs", "t.id"),
                        rejection(NamingPolicy.CAMEL_CASE, MutualA.class, Filters.eq("bs.id", "x"))),
                // an array below a bean, named with the bracket accessor its reserved name needs
                () -> assertEquals(arrayMessage("b.as.id", "b.as", "MutualA", "c.b[\\\"as\\\"]", "t.id"),
                        rejection(NamingPolicy.CAMEL_CASE, MutualA.class, Filters.eq("b.as.id", "x"))),
                () -> assertEquals(
                        subQueryMessage("bs.as.id", "bs", "MutualA",
                                "SELECT VALUE 1 FROM t IN c.bs WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t[\\\"as\\\"] WHERE t2.id = ?)"),
                        rejection(NamingPolicy.CAMEL_CASE, MutualA.class, Filters.eq("bs.as.id", "x"))),
                () -> assertEquals(
                        subQueryMessage("bs.a.bs.id", "bs", "MutualA",
                                "SELECT VALUE 1 FROM t IN c.bs WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.a.bs WHERE t2.id = ?)"),
                        rejection(NamingPolicy.CAMEL_CASE, MutualA.class, Filters.expr("bs.a.bs.id = 1"))),
                () -> assertEquals(arrayMessage("b.a.b.al.id", "b.a.b.al", "MutualA", "c.b.a.b.al", "t.id"),
                        rejection(NamingPolicy.CAMEL_CASE, MutualA.class, Filters.eq("b.a.b.al.id", "x"))),
                // through beans only
                () -> assertQuery(NamingPolicy.CAMEL_CASE, MutualA.class, null, Filters.and(Filters.eq("b.id", "x"), Filters.eq("b.a.b.id", "y")),
                        "SELECT * FROM mutualA c WHERE (c.b.id = @p0) AND (c.b.a.b.id = @p1)", List.of("x", "y")));
    }

    /**
     * Regression: enumerating the paths through arrays grew the cached mapping combinatorially for classes that refer to each other
     * (hundreds of thousands of entries for eight fully connected classes, kept per naming policy). The mapping has no entry beyond
     * the SQL builder's own; the paths are still rejected.
     */
    @Test
    public void testMappingOfDenselyConnectedClassesStaysSmall() throws Exception {
        final java.lang.reflect.Method mapping = Class.forName(CosmosContainerExecutor.class.getName() + "$CosmosSqlBuilder")
                .getDeclaredMethod("mapping", Class.class, NamingPolicy.class);
        mapping.setAccessible(true);

        for (final NamingPolicy policy : POLICIES) {
            for (final Class<?> type : List.of(Dense1.class, Dense2.class, Dense3.class, Dense4.class, Node.class, MutualA.class, ArrayItem.class)) {
                final Object cached = mapping.invoke(null, type, policy);
                final java.lang.reflect.Method map = cached.getClass().getDeclaredMethod("map");
                map.setAccessible(true);
                final Map<?, ?> cosmosMap = (Map<?, ?>) map.invoke(cached);
                final int builderSize = com.landawn.abacus.query.QueryUtil.propToColumnInfoMap(type, policy).size();

                assertTrue(cosmosMap != null && cosmosMap.size() <= builderSize, () -> type.getSimpleName() + " " + policy + ": "
                        + (cosmosMap == null ? null : cosmosMap.size()) + " entries, the builder's " + builderSize);
                // the same instance for every query
                assertSame(cached, mapping.invoke(null, type, policy));
            }
        }

        assertAll(
                () -> assertEquals(
                        subQueryMessage("d2s.d3.d4s.d1.d2List.id", "d2s", "Dense1",
                                "SELECT VALUE 1 FROM t IN c.d2s WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.d3.d4s WHERE EXISTS (SELECT VALUE 1 FROM t3 IN"
                                        + " t2.d1.d2_list WHERE t3.id = ?))"),
                        rejection(NamingPolicy.SNAKE_CASE, Dense1.class, Filters.eq("d2s.d3.d4s.d1.d2List.id", "x"))),
                () -> assertQuery(NamingPolicy.CAMEL_CASE, Dense1.class, null, Filters.eq("d2.d3.d4.d1.id", "x"),
                        "SELECT * FROM dense1 c WHERE c.d2.d3.d4.d1.id = @p0", List.of("x")));
    }

    private static String arrayMessage(final String path, final String arrayProp, final String className, final String arrayPath, final String member) {
        return subQueryMessage(path, arrayProp, className, "SELECT VALUE 1 FROM t IN " + arrayPath + " WHERE " + member + " = ?");
    }

    private static String subQueryMessage(final String path, final String arrayProp, final String className, final String subQuery) {
        return "Cannot use '" + path + "' in a condition: property '" + arrayProp + "' of " + className
                + " is a collection or array of beans, and a path through an array has no value in Cosmos DB, so the condition would silently match"
                + " nothing. Test its elements with a subquery, for example Filters.exists(Filters.subQuery(\"" + subQuery + "\", List.of(value)))";
    }

    private String selectionRejection(final NamingPolicy namingPolicy, final Class<?> type, final String selection) {
        return assertThrows(IllegalArgumentException.class,
                () -> new CosmosContainerExecutor(container, namingPolicy).streamItems(List.of("id", selection), null, type)).getMessage();
    }

    private String rejection(final NamingPolicy namingPolicy, final Class<?> type, final Condition condition) {
        return assertThrows(IllegalArgumentException.class, () -> new CosmosContainerExecutor(container, namingPolicy).streamItems(condition, type))
                .getMessage();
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
        public int areaCode;
        @Column("no")
        public int ext;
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

    // four classes, each holding a bean, an array and a list of every one of them (itself included)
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

    public static class MarkerItem {
        public String id;
        @Column("\u0001foo")
        public String ctl;
        @Column("\u0001homes\u0001city\u0001")
        public int spelled;
        public Home home;
        public List<Home> homes;
    }
}
