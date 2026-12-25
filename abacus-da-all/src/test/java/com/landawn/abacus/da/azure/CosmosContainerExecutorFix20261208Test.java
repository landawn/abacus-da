package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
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
import com.landawn.abacus.da.QueryBuilderLeakAssertions;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Regression tests for the names the SQL builder copies as written instead of mapping them: a name inside an array literal
 * ({@code [firstName, id]}) and a name glued to a {@code :} ({@code flag ? a:firstName}, {@code {a:firstName}}) are mapped like
 * every other name of a selection or condition (naming policy, {@code @Column}, the bracket accessor of a numeric column, the
 * rejection of a path through a collection or an array of beans), an object-literal key is sent exactly as written under every
 * naming policy, the rejection of a selected path through a collection of beans names advice that works, and the per-class column
 * data of the column-name pass is computed once per class and naming policy.
 */
public class CosmosContainerExecutorFix20261208Test extends MockitoTestBase {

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

    // ---- 1. names inside an array literal ---------------------------------------------------------------------------------------

    /**
     * Regression: the SQL builder copies the text inside {@code [...]} as written (it reads a bracket-quoted identifier), and the
     * names in it were then qualified as if they had been mapped: {@code ARRAY_CONTAINS([firstName, lastName], 'a')} read
     * {@code c.firstName} under SNAKE_CASE and with {@code @Column("fn")}, a member no document has, while the same name outside the
     * brackets was mapped. A name inside an array literal now gets the naming policy, its {@code @Column} name and the bracket
     * accessor of a numeric or non-path column, like every other name of the condition.
     */
    @Test
    public void testNamesInArrayLiteralOfConditionAreMapped() {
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
                // a numeric @Column name is the bracket accessor inside the brackets too
                () -> assertEquals("SELECT * FROM num c WHERE [c[\"2.5\"]] = [1] AND c[\"2.5\"] > 1.5",
                        where(CAMEL, Num.class, Filters.expr("[score] = [1] AND score > 1.5"))),
                // alias-qualified names and paths, a function and a literal keyword inside the brackets
                () -> assertEquals("SELECT * FROM item c WHERE [c.first_name, UPPER(c.last_name), c.meta.first_name, null, 'firstName'] = c.tags",
                        where(SNAKE, Item.class, Filters.expr("[c.firstName, UPPER(lastName), meta.firstName, null, 'firstName'] = tags"))),
                // next to bound parameters, and in every expression of a junction
                () -> assertEquals("SELECT * FROM item c WHERE (c.first_name = @p0) AND ([c.first_name] = c.tags) AND (c.last_name IN (@p1, @p2))",
                        where(SNAKE, Item.class,
                                Filters.and(Filters.eq("firstName", "v"), Filters.expr("[firstName] = tags"), Filters.in("lastName", List.of("a", "b"))))),
                // a property named like the keyword NOT is the property inside the brackets as outside them
                () -> assertEquals("SELECT * FROM notItem c WHERE c.tags = [c[\"not\"] - 1] AND c.bits = c[\"not\"] - 1",
                        where(CAMEL, NotItem.class, Filters.expr("tags = [not - 1] AND bits = not - 1"))));
    }

    /**
     * Regression: a nested or doubled bracket makes the SQL builder copy more than the array literal, up to the rest of the raw
     * expression ({@code [[firstName], [lastName]] = tags AND lastName = 'x'} was copied whole), so the names after the literal
     * were unmapped too. They are mapped, the names the builder did convert in the next expression are left alone, and the
     * {@code [x IS NULL]} rewrite still applies.
     */
    @Test
    public void testNamesAfterNestedArrayLiteralAreMapped() {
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
                // a string literal that holds a ']' inside the brackets
                () -> assertEquals("SELECT * FROM item c WHERE ['a]b', c.first_name] = c.tags AND c.last_name = 'foo bar'",
                        where(SNAKE, Item.class, Filters.expr("['a]b', firstName] = tags AND lastName = 'foo bar'"))));
    }

    /**
     * What the mapping of array-literal names must not touch: a bracket member access, an index, a name in a subscript (which the
     * SQL builder maps itself), string literals holding {@code [}, {@code :} and {@code ?}, and the text of a sub-query, which
     * keeps its own identifiers. Asserted together with one array literal per query, so that the pass runs.
     */
    @Test
    public void testArrayLiteralMappingLeavesAccessorsLiteralsAndSubQueriesAlone() {
        assertAll(() -> assertEquals(
                "SELECT * FROM item c WHERE c[\"first name\"] = 1 AND c.meta[\"a\"][\"b\"] = 2 AND c.tags[0] = 'a' AND c.name = 'a[b:c?d' AND [c.first_name]"
                        + " = c.tags",
                where(SNAKE, Item.class,
                        Filters.expr("c[\"first name\"] = 1 AND meta[\"a\"][\"b\"] = 2 AND tags[0] = 'a' AND name = 'a[b:c?d' AND [firstName] = tags"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE c.TAGS[c.X] = c.NAME AND c['y'] = [c.FIRST_NAME]",
                        where(SCREAMING, Item.class, Filters.expr("tags[x] = name AND c['y'] = [firstName]"))),
                // a comment the builder copied inside the brackets is removed as before: the words in it are no names (no rejection)
                () -> assertEquals("SELECT * FROM person c WHERE [c.id  , c.flag] = c.tags",
                        where(CAMEL, Person.class, Filters.expr("[id /* homes.city */, flag] = tags"))),
                () -> assertEquals(
                        "SELECT * FROM item c WHERE (c.first_name = @p0) AND (EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE ARRAY_CONTAINS([t.a, firstName],"
                                + " @p1) AND {k: t, lastName: 1} = t)) AND ([c.first_name] = c.tags)",
                        where(SNAKE, Item.class, Filters.and(Filters.eq("firstName", "v"),
                                Filters.exists(Filters.subQuery(
                                        "SELECT VALUE 1 FROM t IN c.tags WHERE ARRAY_CONTAINS([t.a, firstName], ?) AND {k: t, lastName: 1} = t", List.of(1))),
                                Filters.expr("[firstName] = tags")))),
                () -> assertEquals(List.of("v", 1), query.getValue().getParameters().stream().map(p -> p.getValue(Object.class)).toList()));
    }

    /**
     * Regression: a selected array literal was emitted by the SQL builder as written, and its names were qualified unmapped
     * ({@code [firstName, id]} was {@code [c.firstName, c.id]} under every naming policy, {@code [score]} was {@code [c.score]} for
     * {@code @Column("2.5")}). The names are mapped; the member is still keyed by the text as selected.
     */
    @Test
    public void testNamesInSelectedArrayLiteralAreMapped() {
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
                // keyed by the selection as selected: stripped, inner whitespace and quotes kept
                () -> assertEquals(
                        "SELECT VALUE { \"[firstName]\": [c.first_name], \"[lastName,  id]\": [c.last_name,  c.id], \"[\\\"a\\\", firstName]\": [\"a\", c.first_name]"
                                + " } FROM item c",
                        select(SNAKE, Item.class, " [firstName] ", "[lastName,  id]", "[\"a\", firstName]")),
                // a selection that needs no mapping is still sent, and keyed, as selected
                () -> assertEquals("SELECT VALUE { \"[1, 2]\": [1, 2], \"[first_name]\": [c.first_name] } FROM item c",
                        select(SNAKE, Item.class, "[1, 2]", "[first_name]")),
                // One selection that holds a top-level comma is not one member of the VALUE object: rejected as before, never split
                // into members with made-up keys ("[firstName]" and "[firstName], lastName").
                () -> assertEquals("Unexpected generated projection: [firstName]",
                        assertThrows(IllegalStateException.class,
                                () -> new CosmosContainerExecutor(container, SNAKE).streamItems(List.of("[firstName], lastName"), null, Item.class))
                                        .getMessage()),
                () -> assertEquals("Unexpected generated projection: [firstName] ",
                        assertThrows(IllegalStateException.class,
                                () -> new CosmosContainerExecutor(container, SNAKE).streamItems(List.of("[firstName] , [lastName]", "id"), null, Item.class))
                                        .getMessage()),
                // an inline alias cannot be a member of the VALUE object: rejected as before, with the selection as selected
                () -> assertEquals("Unexpected generated projection: [firstName] AS x", assertThrows(IllegalStateException.class,
                        () -> new CosmosContainerExecutor(container, SNAKE).streamItems(List.of("[firstName] AS x"), null, Item.class)).getMessage()));
    }

    /**
     * A column name the SQL builder emits verbatim can hold a quote ({@code @Column("o'clock")}, {@code @Table("o'neil")}), which
     * hides the rest of the generated query from any search for its clauses. The names in an array literal next to such a column
     * are mapped all the same, in the select list and in the condition (the generated text is only ever read side by side with the
     * query as written). After such a {@code @Table} name the SQL builder finds no alias and renders every name it converts bare
     * ({@code ID}, not {@code c.ID}); that is read as its rendering too, so that the names it copied next to it are mapped rather than
     * rejected.
     */
    @Test
    public void testNamesInArrayLiteralAreMappedNextToColumnNameHoldingQuote() {
        assertAll(() -> assertEquals(
                "SELECT VALUE { \"oclock\": c[\"o'clock\"], \"oclock = 'x' OR [fn, oclock] = id\": c[\"o'clock\"] = 'x' OR [c[\"first-name\"], c[\"o'clock\"]]"
                        + " = c.id } FROM c WHERE (c[\"o'clock\"] = @p0) AND ([c[\"first-name x\"], c.id] = [c[\"o'clock\"]])",
                query(CAMEL, DashItem.class, List.of("oclock", "oclock = 'x' OR [fn, oclock] = id"),
                        Filters.and(Filters.eq("oclock", 1), Filters.expr("[fnx, id] = [oclock]")))),
                () -> assertEquals("SELECT * FROM c WHERE c[\"o'clock\"] = 'it''s' AND {a:c[\"first-name\"], oclock: 1} = c.ID",
                        where(SCREAMING, DashItem.class, Filters.expr("oclock = 'it''s' AND {a:fn, oclock: 1} = id"))),
                // the bare ID the builder converted, next to names it copied, in a selection and a condition
                () -> assertEquals(
                        "SELECT VALUE { \"id\": c.ID, \"[fn, id]\": [c[\"first-name\"], c.ID] } FROM c WHERE [c[\"first-name x\"]] = [c.ID]"
                                + " AND (c.ID = 'a' ? 1:c[\"first-name\"]) = 1",
                        query(SCREAMING, DashItem.class, List.of("id", "[fn, id]"), Filters.expr("[fnx] = [id] AND (id = 'a' ? 1:fn) = 1"))));
    }

    /**
     * Regression: a path through a collection or an array of beans, rejected everywhere else, was sent as written inside an array
     * literal and after a glued {@code :} ({@code [c.homes.city]}), in a condition and in a selection; a sub-entity path there was
     * not mapped to the document path either. Each rejection leaves no SQL builder behind.
     */
    @Test
    public void testPathsInArrayLiteralAndAfterGluedColonAreMappedOrRejected() {
        final String condition = "Cannot use 'homes.city' in a condition: property 'homes' of Person is a collection or array of beans, and a path"
                + " through an array has no value in Cosmos DB, so the condition would silently match nothing. Test its elements with a subquery, for example"
                + " Filters.exists(Filters.subQuery(\"SELECT VALUE 1 FROM t IN c.homes WHERE t.city = ?\", List.of(value)))";

        assertAll(() -> assertEquals(condition, rejection(CAMEL, Person.class, Filters.expr("ARRAY_CONTAINS([homes.city], 'x')"))),
                () -> assertEquals(condition, rejection(CAMEL, Person.class, Filters.expr("(id = 'a' ? id:homes.city) = 'x'"))),
                () -> assertEquals(condition.replace("homes", "homeArr"), rejection(CAMEL, Person.class, Filters.expr("[id, homeArr.city] = tags"))),
                () -> assertEquals(
                        "Cannot select '[homes.city]': property 'homes' of Person is a collection or array of beans, and a path through an array has no"
                                + " value in Cosmos DB, so the projection would silently yield no value. Select the array itself with the bracket accessor,"
                                + " c[\"homes\"], and read the members from its elements",
                        selectionRejection(CAMEL, Person.class, "[homes.city]")),
                // a path through a bean is the document path in a condition, and rejected in a selection like outside the brackets
                () -> assertEquals("SELECT * FROM person c WHERE [c.home_address.zip_code] = ['1'] AND (c.flag ? 1:c.home_address.city) = 'x'",
                        where(SNAKE, Person.class, Filters.expr("[homeAddress.zipCode] = ['1'] AND (flag ? 1:homeAddress.city) = 'x'"))),
                () -> assertTrue(selectionRejection(SNAKE, Person.class, "[homeAddress.zipCode]")
                        .startsWith("Cannot select '[homeAddress.zipCode]': property 'homeAddress' of Person is a bean-typed (sub-entity) property")));
    }

    // ---- 2. a name glued to ':' -------------------------------------------------------------------------------------------------

    /**
     * Regression: the SQL builder reads a name glued to a {@code :} as a named parameter and copies it, so the else-branch of
     * {@code cond ? a:b} and an object member's value {@code {a:b}} were qualified unmapped ({@code c.id = 'a' ? c.last_name:c.firstName}
     * with {@code @Column("fn") firstName}), while the spaced form was mapped. Both forms are mapped alike, in conditions and
     * selections.
     */
    @Test
    public void testNameGluedToColonIsMapped() {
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
                // the ternary '?' is still no placeholder, a ':' in a string literal is text, and a name after a quoted operand is mapped
                () -> assertEquals("SELECT * FROM item c WHERE (c.id = @p0) AND ((c.flag ? 'a:b':c.first_name) = 'x')",
                        where(SNAKE, Item.class, Filters.and(Filters.eq("id", "v"), Filters.expr("(flag ? 'a:b':firstName) = 'x'")))),
                () -> assertEquals(List.of("v"), query.getValue().getParameters().stream().map(p -> p.getValue(Object.class)).toList()));
    }

    // ---- 3. object-literal keys -------------------------------------------------------------------------------------------------

    /**
     * Regression: an object-literal key is a member name of the object, not a property reference, but the SQL builder converted every
     * key that is not glued to the <code>{</code> like a name: {@code {a: name, b: x}} was {@code {a: c.NAME, B: c.X}} under
     * SCREAMING_SNAKE_CASE (a stored {@code {a, b}} never equals {@code {a, B}}, and a projected object got the key {@code B}), and a
     * key named like a property became its column name. A key is sent exactly as written under every naming policy, after
     * <code>{</code> and after {@code ,} alike, nested or not; the values are mapped.
     */
    @Test
    public void testObjectLiteralKeysAreSentAsWritten() {
        assertAll(
                () -> assertEquals("SELECT * FROM ITEM c WHERE {a: c.NAME, b: c.X} = {a: 1, b: 2}",
                        where(SCREAMING, Item.class, Filters.expr("{a: name, b: x} = {a: 1, b: 2}"))),
                () -> assertEquals("SELECT VALUE { \"{a: name, b: x}\": {a: c.NAME, b: c.X}, \"{a: 1, bB: 2}\": {a: 1, bB: 2} } FROM ITEM c",
                        select(SCREAMING, Item.class, "{a: name, b: x}", "{a: 1, bB: 2}")),
                // nested objects, an array of objects, quoted keys
                () -> assertEquals(
                        "SELECT * FROM item c WHERE {a: {b: c.name, firstName: c.x}, \"c\": c.id, 'e': [c.last_name, {f: c.first_name, lastName: 1}]} = c.meta",
                        where(SNAKE, Item.class, Filters.expr("{a: {b: name, firstName: x}, \"c\": id, 'e': [lastName, {f: firstName, lastName: 1}]} = meta"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE {a: {b: c.NAME, firstName: c.X}, \"c\": c.ID} = c.META",
                        where(SCREAMING, Item.class, Filters.expr("{a: {b: name, firstName: x}, \"c\": id} = meta"))),
                // a key named like a property with a @Column name, after ',' and after a spaced '{'
                () -> assertEquals("SELECT * FROM col c WHERE { firstName: 1, lastName: c.fn, a : c.last_name } = c.tags",
                        where(SNAKE, Col.class, Filters.expr("{ firstName: 1, lastName: firstName, a : lastName } = tags"))),
                () -> assertEquals("SELECT * FROM COL c WHERE { firstName: 1, lastName: c.fn, a : c.LAST_NAME } = c.TAGS",
                        where(SCREAMING, Col.class, Filters.expr("{ firstName: 1, lastName: firstName, a : lastName } = tags"))),
                () -> assertEquals("SELECT VALUE { \"{b: firstName, firstName: 1}\": {b: c.fn, firstName: 1} } FROM col c",
                        select(SNAKE, Col.class, "{b: firstName, firstName: 1}")),
                // a ternary ':' is no key delimiter: its operands are mapped
                () -> assertEquals("SELECT * FROM col c WHERE {a: c.id = 'a' ? c.fn : c.last_name, lastName: c.id = 'a' ? 1:c.fn} = c.tags",
                        where(SNAKE, Col.class, Filters.expr("{a: id = 'a' ? firstName : lastName, lastName: id = 'a' ? 1:firstName} = tags"))));
    }

    // ---- 4. a query that cannot be read back ------------------------------------------------------------------------------------

    /**
     * Regression: the SQL builder ends an array literal at the first {@code ]}, also at one inside a string literal, and then reads
     * the quotes after it the other way round, so it converted a word inside a later string literal: {@code name = 'foo bar'} was
     * sent as {@code c.name = 'FOO bar'} under SCREAMING_SNAKE_CASE, a comparison with a value the user never wrote, and the names
     * it took for string content were sent unmapped. A query whose generated text differs from the query as written inside a
     * string literal is rejected, with or without a name to map, also inside a sub-query written in the expression (whose names the
     * builder converts, so only its literals are compared). No SQL builder is left behind, the same expression is mapped under
     * a naming policy that leaves the literal alone, and both pieces of advice in the message work. A quote glued to a name, as in
     * a column name {@code o'clock} written in the expression, opens no literal and is not rejected.
     */
    @Test
    public void testStringLiteralChangedBySqlBuilderIsRejected() {
        final String message = "Cannot send the string literal 'foo bar': the SQL builder changed it to 'FOO bar', because it read the text before it"
                + " differently from Cosmos DB (it ends an array literal at the first ']', also at one inside a string literal). Supply the string values"
                + " of this expression through value conditions such as Filters.eq, which send them as parameters, or keep the array literal in a"
                + " Filters.expr or selection of its own";
        final Condition condition = Filters.expr("['a]b', firstName] = tags AND name = 'foo bar'");

        assertEquals(message, rejection(SCREAMING, Item.class, condition));
        assertEquals(message, rejection(SCREAMING, Item.class, Filters.expr("['a]b'] = tags AND name = 'foo bar'")));
        assertEquals(message, rejection(SCREAMING, Item.class, Filters.expr("['a]b', 1] = [1] AND 'foo bar' = 'x'")));
        assertEquals(message,
                assertThrows(IllegalArgumentException.class,
                        () -> new CosmosContainerExecutor(container, SCREAMING).streamItems(List.of("id", "['a]b', 'foo bar']"), null, Item.class))
                                .getMessage());
        // a naming policy that converts nothing in the literal: everything is mapped
        assertEquals("SELECT * FROM item c WHERE ['a]b', c.first_name] = c.tags AND c.name = 'foo bar'", where(SNAKE, Item.class, condition));
        // the advice: the string as a value condition, or the array literal in an expression of its own
        assertEquals("SELECT * FROM ITEM c WHERE (['a]b', c.FIRST_NAME] = c.TAGS) AND (c.NAME = @p0)",
                where(SCREAMING, Item.class, Filters.and(Filters.expr("['a]b', firstName] = tags"), Filters.eq("name", "foo bar"))));
        assertEquals("SELECT * FROM ITEM c WHERE (['a]b', c.FIRST_NAME] = c.TAGS) AND (c.NAME = 'foo bar')",
                where(SCREAMING, Item.class, Filters.and(Filters.expr("['a]b', firstName] = tags"), Filters.expr("name = 'foo bar'"))));
        // inside a sub-query written in the expression too, whose names the builder converts; a literal it leaves alone is sent
        assertEquals(message.replace("'foo bar'", "'fooBar baz'").replace("'FOO bar'", "'foo_bar baz'"),
                rejection(SNAKE, Item.class, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags WHERE ['a]b'] = [t] AND t = 'fooBar baz')")));
        assertEquals(message, rejection(SCREAMING, Item.class,
                Filters.expr("[x] = tags AND ARRAY_LENGTH(ARRAY(SELECT VALUE t FROM t IN c.tags WHERE ['a]b'] = [t] AND t = 'foo bar')) > 0")));
        assertEquals(
                "SELECT * FROM item c WHERE EXISTS(SELECT value t FROM t IN c.tags WHERE t = 'fooBar baz' AND t != c.first_name) AND [c.first_name] = c.tags",
                where(SNAKE, Item.class,
                        Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t = 'fooBar baz' AND t != c.firstName) AND [firstName] = tags")));
        // A quote glued to a name opens no literal: a column name holding one, written in a raw expression, is read as that column
        // (the SQL builder converts the text after it, which Cosmos DB would read as a literal without the column name).
        assertEquals("SELECT * FROM CLOCK c WHERE [c[\"o'clock\"]] = c.TAGS AND c.ID = 'x'",
                where(SCREAMING, Clock.class, Filters.expr("[o'clock] = tags AND id = 'x'")));
        assertEquals("SELECT * FROM c WHERE [c[\"o'clock\"]] = c.ID", where(SCREAMING, DashItem.class, Filters.expr("[o'clock] = id")));
    }

    /**
     * The last line of defence, for a generated query that cannot be read side by side with the query as written for any other
     * reason: a name inside an array literal, glued to a {@code :} or after a nested array literal that the SQL builder would render
     * differently is rejected with the fragment and the way to write it; a query whose names in those positions are already what
     * the builder renders (stored names, functions, keywords, the alias) passes and is sent as generated, also a stored name written
     * bare, which gets the alias later, unless it is a property named like a keyword.
     */
    @Test
    public void testNameThatCannotBeMappedReliablyIsRejected() throws Exception {
        // the last argument (null): which texts the builder copied after a nested array literal is not known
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
                // A stored name written bare gets the alias later and passes (below), but not a property named like a keyword: left
                // bare, the not before a sign would be read as the keyword ([NOT -1]) instead of the property.
                () -> assertEquals("Cannot map 'not' in '[not - 1]" + advice,
                        assertThrows(InvocationTargetException.class,
                                () -> check.invoke(null, "SELECT * FROM notItem c WHERE [not - 1] = c.tags", null, NotItem.class,
                                        QueryUtil.propToColumnInfoMap(NotItem.class, CAMEL), CAMEL, null)).getCause().getMessage()),
                // nothing to map: stored names, a function, keywords in any case, the alias, a string, a sub-query, an object key
                () -> check.invoke(null,
                        "SELECT c.id AS \"[firstName]\" FROM item c WHERE [c.first_name, first_name, UPPER(c.x), x is NULL, c[\"firstName\"], 'firstName']"
                                + " = c.tags AND EXISTS (SELECT VALUE [firstName] FROM t IN c.tags) AND {firstName: 1} = c.meta AND c.last_name = 1",
                        null, Item.class, snake, SNAKE, null),
                // where the copied text is known to end with the raw expression, a name after it is the builder's to map
                () -> check.invoke(null, "SELECT * FROM item c WHERE ([[1]] = c.tags) AND (lastName = 1)", null, Item.class, snake, SNAKE,
                        List.of("[[1]] = c.tags")));
    }

    // ---- 4b. rules next to the mapping --------------------------------------------------------------------------------------------

    /**
     * Regression: inside an array literal an upper-case keyword was mapped as a property named like it. Under SCREAMING_SNAKE_CASE
     * the column of a property {@code not}, {@code in} or {@code as} is the keyword itself and a key of the SQL builder's mapping,
     * so {@code [x IS NOT NULL]} became {@code [c.X IS c["NOT"] null]}. A keyword in its upper-case spelling stays the keyword there
     * unless a property is named exactly so. A property written by its own name still resolves to its column.
     * The builder also recognizes the complete IS NOT NULL predicate outside an array.
     */
    @Test
    public void testUpperCaseKeywordInArrayLiteralIsNotMappedAsPropertyNamedLikeIt() {
        assertAll(
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE [NOT IS_NULL(c.X)] = c.TAGS",
                        where(SCREAMING, KeywordItem.class, Filters.expr("[x IS NOT NULL] = tags"))),
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE [c.X NOT IN (1, 2), NOT c.FLAG, c.X > 1 AND NOT c.FLAG] = c.TAGS",
                        where(SCREAMING, KeywordItem.class, Filters.expr("[x NOT IN (1, 2), NOT flag, x > 1 AND NOT flag] = tags"))),
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE (c.FLAG ? 1:NOT c.FLAG) = 1",
                        where(SCREAMING, KeywordItem.class, Filters.expr("(flag ? 1:NOT flag) = 1"))),
                // written by its own name, the property is the property, under every naming policy
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE [c[\"NOT\"] - 1, c[\"IN\"], c[\"AS\"]] = c.TAGS",
                        where(SCREAMING, KeywordItem.class, Filters.expr("[not - 1, in, as] = tags"))),
                () -> assertEquals("SELECT * FROM keyword_item c WHERE [c[\"not\"] - 1, c[\"in\"], c[\"as\"], NOT c.flag] = c.tags",
                        where(SNAKE, KeywordItem.class, Filters.expr("[not - 1, in, as, NOT flag] = tags"))),
                // The builder recognizes NOT in the predicate even when the entity also has a column named NOT.
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE NOT IS_NULL(c.X)", where(SCREAMING, KeywordItem.class, Filters.expr("x IS NOT NULL"))),
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE c[\"NOT\"] - 1 = 0", where(SCREAMING, KeywordItem.class, Filters.expr("not - 1 = 0"))),
                () -> assertEquals("SELECT * FROM KEYWORD_ITEM c WHERE (NOT IS_NULL(c.X)) AND (NOT (c.FLAG = @p0)) AND ([NOT IS_NULL(c.X)] = c.TAGS)",
                        where(SCREAMING, KeywordItem.class,
                                Filters.and(Filters.isNotNull("x"), Filters.not(Filters.eq("flag", true)), Filters.expr("[x IS NOT NULL] = tags")))));
    }

    /**
     * Regression: the rule above took every upper-case reserved word inside an array literal or after a glued {@code :} for a keyword,
     * so a column named like a clause keyword ({@code @Column("VALUE")}) was converted by the naming policy alone: {@code [VALUE]}
     * was {@code [c["value"]]} under CAMEL_CASE and SNAKE_CASE, a member no document has, while {@code VALUE} outside the brackets is
     * the column. Only the operator and literal keywords of an expression stay keywords there ({@code ESCAPE} only before a string
     * literal); any other word is mapped as outside the brackets, under every naming policy.
     */
    @Test
    public void testColumnNamedLikeClauseKeywordIsMappedInArrayLiteralAsOutside() {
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
                    // the operator and literal keywords stay keywords (the naming policy spells ESCAPE), ESCAPE only before a string literal
                    () -> assertEquals(
                            "SELECT * FROM " + table + " c WHERE [NOT IS_NULL(" + x + "), " + x + " NOT IN (1, 2), " + x + " > 1 AND NOT " + flag + ", " + x
                                    + " BETWEEN 1 AND 2, " + (policy == SCREAMING ? "c.NAME LIKE 'a!%' ESCAPE" : "c.name LIKE 'a!%' escape")
                                    + " '!', c[\"ESCAPE\"], true, null] = " + tags,
                            where(policy, KwCol.class, Filters.expr("[x IS NOT NULL, x NOT IN (1, 2), x > 1 AND NOT flag, x BETWEEN 1 AND 2,"
                                    + " name LIKE 'a!%' ESCAPE '!', ESCAPE, TRUE, NULL] = tags"))));
        }
    }

    /**
     * Regression: reading a sub-query side by side with its generated text, the bracket accessor the SQL builder writes itself for
     * some columns (a number-like {@code @Column("2.5")}, a stored name written as {@code @Column("c[\"geo.city\"]")}) was compared
     * as if it were the quoted key after it, so {@code c.geo["k"] = 'x'} inside {@code EXISTS(...)} was rejected as a changed literal;
     * and a sub-query whose {@code SELECT} follows a comment was not taken for one, so its keywords were mapped as columns named like
     * them ({@code EXISTS( c["SELECT"] c["VALUE"] 1 ...)}). Both are sent as generated again, under every naming policy, in
     * conditions and selections.
     */
    @Test
    public void testSubQueryIsReadPastBracketAccessorColumnsAndComments() {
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
                    // a sub-query after a comment, inside an array literal and after one, for an entity with a column named VALUE
                    () -> assertEquals("SELECT * FROM " + kwCol + " c WHERE [EXISTS( SELECT VALUE 1 FROM t IN c.tags)] = [true]",
                            where(policy, KwCol.class, Filters.expr("[EXISTS(/*c*/SELECT VALUE 1 FROM t IN c.tags)] = [true]"))),
                    () -> assertEquals(
                            "SELECT * FROM " + kwCol + " c WHERE [[1]] = " + tags + " AND EXISTS(  SELECT VALUE t FROM t IN c.tags) AND c[\"VALUE\"] = 1",
                            where(policy, KwCol.class, Filters.expr("[[1]] = tags AND EXISTS(/* c */ SELECT VALUE t FROM t IN c.tags) AND VALUE = 1"))),
                    () -> assertEquals("SELECT * FROM " + kwCol + " c WHERE [( \n SELECT VALUE t FROM t IN c.tags)] = " + tags,
                            where(policy, KwCol.class, Filters.expr("[(-- c\n SELECT VALUE t FROM t IN c.tags)] = tags"))));
        }
    }

    /**
     * Regression: the last line of defence let a name that only lacks the alias through unless it was spelled like any reserved
     * word, so with a column named {@code ORDER} or {@code VALUE} next to a column name holding a quote (which keeps the two
     * renderings from being read side by side) {@code [o'clock, ORDER] = tags} was rejected. Only the keywords that stay keywords
     * there ({@code NOT}, {@code IS}, ...) are held back, as in the mapping itself.
     */
    @Test
    public void testColumnNamedLikeClauseKeywordPassesCheckNextToColumnNameHoldingQuote() {
        for (final NamingPolicy policy : List.of(CAMEL, SNAKE, SCREAMING)) {
            final String table = policy == CAMEL ? "qKw" : policy == SCREAMING ? "Q_KW" : "q_kw";

            assertEquals("SELECT * FROM " + table + " c WHERE [c[\"o'clock\"], c[\"ORDER\"]] = " + (policy == SCREAMING ? "c.TAGS" : "c.tags"),
                    where(policy, QKw.class, Filters.expr("[o'clock, ORDER] = tags")), policy.name());
        }

        assertAll(
                () -> assertEquals("SELECT * FROM Q_KW c WHERE [c[\"o'clock\"]] = c.TAGS AND [c[\"VALUE\"]] = [1]",
                        where(SCREAMING, QKw.class, Filters.expr("[o'clock] = tags AND [VALUE] = [1]"))),
                () -> assertEquals("SELECT * FROM Q_KW c WHERE [c[\"o'clock\"]] = c.TAGS AND (c.FLAG ? 1:c[\"VALUE\"]) = 1",
                        where(SCREAMING, QKw.class, Filters.expr("[o'clock] = tags AND (flag ? 1:VALUE) = 1"))));
    }

    /**
     * Regression: the query was read for copied names only if it held a {@code [} that follows no letter or digit, but the SQL
     * builder converts only a word that starts with an ASCII letter or underscore and copies any other word, its subscript
     * included, so the name in the subscript of a member that starts with a non-ASCII letter or a digit was sent unmapped. Since
     * abacus-query 4.10.1 the builder also converts a word that starts with a non-ASCII letter ({@code ñ} is {@code Ñ} under
     * SCREAMING_SNAKE_CASE, as {@code tags} is {@code TAGS}); one that starts with a digit is still copied.
     */
    @Test
    public void testNameInSubscriptOfWordTheBuilderCopiesIsMapped() {
        assertAll(() -> assertEquals("SELECT * FROM item c WHERE c[\"ñ\"][c.first_name] = 1", where(SNAKE, Item.class, Filters.expr("ñ[firstName] = 1"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE c.TAGS[c.X] = 1 AND c[\"Ñ\"][c.FIRST_NAME] = 1",
                        where(SCREAMING, Item.class, Filters.expr("tags[x] = 1 AND ñ[firstName] = 1"))),
                () -> assertEquals("SELECT * FROM item c WHERE 1a[c.first_name] = 1", where(SNAKE, Item.class, Filters.expr("1a[firstName] = 1"))),
                () -> assertEquals("SELECT * FROM ITEM c WHERE 1a[c.FIRST_NAME] = 1", where(SCREAMING, Item.class, Filters.expr("1a[firstName] = 1"))));
    }

    /**
     * Regression: a positional placeholder was not taken for a complete operand, so an {@code AND} or {@code OR} after it was read as
     * a property wherever a {@code [}, a sign or an operator followed ({@code name = ? AND ['a'] = tags} became
     * {@code c.name = ? c["AND"] ['a'] = c.tags}, which Cosmos DB rejects). A {@code not} before a {@code [} stays a field with a
     * subscript, also with whitespace between ({@code NOT [1] = tags} is {@code c["NOT"] [1] = c.tags}; Cosmos DB would bind a
     * unary {@code NOT} there to {@code [1]} alone, not to the comparison), and a comparison is negated with parentheses.
     */
    @Test
    public void testKeywordBeforeArrayLiteralIsNotReadAsProperty() {
        assertAll(
                () -> assertEquals("SELECT * FROM item c WHERE c.name = ? AND ['a'] = c.tags AND c.x = ? OR -c.bits > 0",
                        where(SNAKE, Item.class, Filters.expr("name = ? AND ['a'] = tags AND x = ? OR -bits > 0"))),
                () -> assertEquals("SELECT * FROM item c WHERE ? OR [1] = c.tags", where(SNAKE, Item.class, Filters.expr("? OR [1] = tags"))),
                // unchanged: the ternary '?' completes no operand, and a not before '[' is the field, glued or not
                () -> assertEquals("SELECT * FROM item c WHERE (c.flag ? c[\"and\"] [0] : c.x) = 1 AND c[\"not\"][0] = 1 AND c.x = c[\"not\"] [0]",
                        where(SNAKE, Item.class, Filters.expr("(flag ? and [0] : x) = 1 AND not[0] = 1 AND x = not [0]"))),
                () -> assertEquals("SELECT * FROM item c WHERE c[\"NOT\"] [1] = c.tags AND c.flag AND NOT ([c.first_name] = c.tags)",
                        where(SNAKE, Item.class, Filters.expr("NOT [1] = tags AND flag AND NOT ([firstName] = tags)"))),
                () -> assertEquals("SELECT * FROM item c WHERE IS_DEFINED(c[\"not\"] [0]) AND [c.x] = c.tags",
                        where(SNAKE, Item.class, Filters.expr("IS_DEFINED(not [0]) AND [x] = tags"))));
    }

    /**
     * Guard: the side-by-side reading asked, for every {@code [} that is closed nowhere, where it ends, with two scans to the end of
     * the text each, so a long run of unclosed brackets took time quadratic in its length (seconds for 20,000, minutes for the
     * 100,000 here). It is answered once.
     */
    @Test
    public void testUnclosedArrayLiteralsAreReadInLinearTime() {
        final Condition condition = Filters.expr("[ ".repeat(100_000) + "firstName");
        final CosmosContainerExecutor executor = new CosmosContainerExecutor(container, SNAKE);

        final String query = org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(java.time.Duration.ofSeconds(60), () -> {
            executor.streamItems(condition, Item.class).toList();
            return this.query.getValue().getQueryText();
        });

        assertTrue(query.startsWith("SELECT * FROM item c WHERE [ [ ") && query.endsWith("[ c.first_name"), () -> query.substring(query.length() - 40));
    }

    /** The second rendering of the query, and a rejection raised while the copied names are mapped, leave no SQL builder behind. */
    @Test
    public void testMappingCopiedNamesLeavesNoSqlBuilderBehind() {
        final int before = QueryBuilderLeakAssertions.activeStringBuilderCounter().get();

        assertEquals("SELECT VALUE { \"[firstName]\": [c.first_name] } FROM item c WHERE {a:c.first_name} = c.meta",
                query(SNAKE, Item.class, List.of("[firstName]"), Filters.expr("{a:firstName} = meta")));
        assertEquals(before, QueryBuilderLeakAssertions.activeStringBuilderCounter().get());

        QueryBuilderLeakAssertions.assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                () -> new CosmosContainerExecutor(container, CAMEL).streamItems(Filters.expr("[homes.city] = tags"), Person.class),
                "the rejection of a copied path must release its SQL builders");
    }

    // ---- 5. the rejection of a selected path through a collection of beans ------------------------------------------------------

    /**
     * Regression: a selected path through a {@code List} of beans got the sub-entity message, whose advice ({@code @Column} on the
     * collection) makes the SQL builder send the path as written, {@code c.homes.city}, which silently yields no value; the same
     * path in another letter case got the array message, whose advice (select the array itself) is rejected for a sub-entity
     * collection, and a collection below a sub-entity bean got the sub-entity remedy for the bean. Every spelling now gets the
     * array message, and it names a selection that works: the array with the bracket accessor, as the document has it.
     */
    @Test
    public void testSelectedPathThroughBeanCollectionNamesAdviceThatWorks() {
        assertAll(() -> assertEquals(arraySelectionMessage("homes.city", "homes", "c[\"homes\"]"), selectionRejection(CAMEL, Person.class, "homes.city")),
                () -> assertEquals(arraySelectionMessage("homes.City", "homes", "c[\"homes\"]"), selectionRejection(CAMEL, Person.class, "homes.City")),
                () -> assertEquals(arraySelectionMessage("UPPER(c.homes.city)", "homes", "c[\"HOMES\"]"),
                        selectionRejection(SCREAMING, Person.class, "UPPER(c.homes.city)")),
                () -> assertEquals(arraySelectionMessage("homeAddress.phones.areaCode", "homeAddress.phones", "c[\"home_address\"][\"phones\"]"),
                        selectionRejection(SNAKE, Person.class, "homeAddress.phones.areaCode")),
                () -> assertEquals(arraySelectionMessage("homeArr.city", "homeArr", "c[\"home_arr\"]"),
                        selectionRejection(SNAKE, Person.class, "homeArr.city")),
                // the advice works for a collection, an array and an array below a bean, under every naming policy
                () -> assertEquals("SELECT VALUE { \"c[\\\"homes\\\"]\": c[\"homes\"], \"c[\\\"homeArr\\\"]\": c[\"homeArr\"] } FROM person c",
                        select(CAMEL, Person.class, "c[\"homes\"]", "c[\"homeArr\"]")),
                () -> assertEquals("SELECT VALUE { \"c[\\\"home_address\\\"][\\\"phones\\\"]\": c[\"home_address\"][\"phones\"] } FROM person c",
                        select(SNAKE, Person.class, "c[\"home_address\"][\"phones\"]")),
                () -> assertEquals("SELECT VALUE { \"c[\\\"HOMES\\\"]\": c[\"HOMES\"] } FROM PERSON c", select(SCREAMING, Person.class, "c[\"HOMES\"]")),
                // what the old advice led to: the property name is rejected, and a sub-entity path keeps the sub-entity message
                () -> assertTrue(selectionRejection(CAMEL, Person.class, "homes")
                        .startsWith("Cannot select 'homes': property 'homes' of Person is a bean-typed (sub-entity) property")),
                () -> assertTrue(selectionRejection(CAMEL, Person.class, "homeAddress.city")
                        .startsWith("Cannot select 'homeAddress.city': property 'homeAddress' of Person is a bean-typed (sub-entity) property")));
    }

    /**
     * The selections the Javadoc names as rejected and as sent: a path the SQL builder maps through a sub-entity's table (a path to
     * one of the sub-entity's own columns, at any depth) is rejected; a path that ends at a nested bean or at a collection of beans
     * is not such a path and is selected as the document path.
     */
    @Test
    public void testSelectedSubEntityPathsRejectedAndSentAsDocumented() {
        assertAll(
                () -> assertTrue(selectionRejection(CAMEL, Person.class, "homeAddress.country.isoCode")
                        .startsWith("Cannot select 'homeAddress.country.isoCode': property 'homeAddress' of Person is a bean-typed (sub-entity) property")),
                () -> assertEquals(
                        "SELECT VALUE { \"homeAddress.country\": c.homeAddress.country, \"homeAddress.phones\": c.homeAddress.phones } FROM person c",
                        select(CAMEL, Person.class, "homeAddress.country", "homeAddress.phones")),
                () -> assertEquals("SELECT VALUE { \"homeAddress.country\": c.home_address.country } FROM person c",
                        select(SNAKE, Person.class, "homeAddress.country")));
    }

    // ---- 6. per-class column data ----------------------------------------------------------------------------------------------

    /**
     * Regression: the column names written with the bracket accessor were collected, checked against the SQL builder's mapping and
     * sorted, and the FROM clause of a {@code @Table} name was put together, for every query. They are kept per class and naming
     * policy: the same instance for every query, unmodifiable, and the queries that use them are unchanged.
     */
    @Test
    public void testColumnNamesOfColumnNamePassAreCachedPerClassAndNamingPolicy() throws Exception {
        final Method columnNames = Class.forName(CosmosContainerExecutor.class.getName() + "$CosmosSqlBuilder")
                .getDeclaredMethod("columnNames", Class.class, NamingPolicy.class);
        columnNames.setAccessible(true);

        for (final NamingPolicy policy : List.of(CAMEL, SNAKE, SCREAMING)) {
            final Object cached = columnNames.invoke(null, DashItem.class, policy);

            assertSame(cached, columnNames.invoke(null, DashItem.class, policy), policy.name());
            // longest first, so that a name is never matched by a shorter one it starts with
            assertEquals(List.of("first-name x", "first-name", "o'clock"), component(cached, "names"), policy.name());
            assertThrows(UnsupportedOperationException.class, () -> ((List<String>) component(cached, "names")).add("x"));
            assertEquals(" FROM o'neil c", component(cached, "fromClause"));
            assertEquals(Boolean.TRUE, component(cached, "dropFromSource"));

            final Object plain = columnNames.invoke(null, Item.class, policy);

            assertSame(plain, columnNames.invoke(null, Item.class, policy));
            assertNull(component(plain, "names"));
            assertNull(component(plain, "fromClause"));
            assertEquals(Boolean.FALSE, component(plain, "dropFromSource"));
        }

        // a class without mapped properties has no column data, and one value serves all of them
        assertSame(columnNames.invoke(null, Map.class, CAMEL), columnNames.invoke(null, String.class, SNAKE));

        // the queries built from the cached data, repeated: bracket accessors for the column names, the quoted FROM source dropped
        for (int i = 0; i < 2; i++) {
            assertEquals(
                    "SELECT VALUE { \"fn\": c[\"first-name\"], \"fnx\": c[\"first-name x\"] } FROM c WHERE (c[\"o'clock\"] = @p0) AND (c[\"first-name\"] = 'x')",
                    query(CAMEL, DashItem.class, List.of("fn", "fnx"), Filters.and(Filters.eq("oclock", 1), Filters.expr("first-name = 'x'"))));
            assertEquals("SELECT * FROM c WHERE c[\"first-name x\"] = @p0", where(SCREAMING, DashItem.class, Filters.eq("fnx", 1)));
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> T component(final Object record, final String name) throws Exception {
        final Method accessor = record.getClass().getDeclaredMethod(name);
        accessor.setAccessible(true);
        return (T) accessor.invoke(record);
    }

    private static String arraySelectionMessage(final String selection, final String arrayProp, final String arrayAccessor) {
        return "Cannot select '" + selection + "': property '" + arrayProp + "' of Person is a collection or array of beans, and a path through an array"
                + " has no value in Cosmos DB, so the projection would silently yield no value. Select the array itself with the bracket accessor, "
                + arrayAccessor + ", and read the members from its elements";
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

    private String where(final NamingPolicy namingPolicy, final Class<?> type, final Condition condition) {
        return query(namingPolicy, type, null, condition);
    }

    private String select(final NamingPolicy namingPolicy, final Class<?> type, final String... selectPropNames) {
        return query(namingPolicy, type, List.of(selectPropNames), null);
    }

    private String query(final NamingPolicy namingPolicy, final Class<?> type, final List<String> selectPropNames, final Condition condition) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(selectPropNames, condition, type).toList();

        return query.getValue().getQueryText();
    }

    public static class Item {
        public String id;
        public String name;
        public String firstName;
        public String lastName;
        public boolean flag;
        public Integer x;
        public Integer bits;
        public List<String> tags;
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

    public static class KeywordItem {
        public String id;
        public Integer x;
        public boolean flag;
        public Integer not;
        public Integer in;
        public Integer as;
        public List<String> tags;
    }

    public static class Country {
        public String isoCode;
    }

    public static class Phone {
        public int areaCode;
    }

    public static class Address {
        public String city;
        public String zipCode;
        public Country country;
        public List<Phone> phones;
    }

    public static class Person {
        public String id;
        public boolean flag;
        public Address homeAddress;
        public List<Address> homes;
        public Address[] homeArr;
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
}
