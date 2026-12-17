package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.FeedResponse;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.NonColumn;
import com.landawn.abacus.annotation.ReadOnly;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;

class CosmosContainerExecutorConsistencyTest {

    public static class Item {
        public String id;
        public String name;
    }

    private final CosmosContainer container = mock(CosmosContainer.class);
    private final CosmosContainerExecutor executor = new CosmosContainerExecutor(container);

    @Test
    void subqueryWhereAllowsWhitespaceAndParenthesizedPredicates() {
        assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE\tIS_NULL(t.x))",
                query(Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE\tt.x IS NULL"))));
        assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE NOT IS_NULL((t.x)))",
                query(Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE(t.x)IS NOT NULL"))));
        assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags where\n  IS_NULL(t[\"where\"]))",
                query(Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags where\n  t.where IS NULL"))));
    }

    @Test
    void spacedKeywordMembersStayInsideTheNullOperand() {
        final String subquery = "SELECT VALUE 1 FROM t IN c.tags WHERE t . where IS NULL AND t. WHERE[3] IS NULL OR t.x + t . not IS NULL";
        assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE IS_NULL(t[\"where\"]) "
                + "AND IS_NULL(t[\"WHERE\"][3]) OR IS_NULL(t.x + t[\"not\"]))", query(Filters.exists(Filters.subQuery(subquery))));
    }

    @Test
    void trailingDecimalDotAndKeywordPrefixesDoNotHideNullTests() {
        final String subquery = "SELECT VALUE 1 FROM t IN c.tags WHERE t.x = 1. OR t.wherever IS NULL AND t.isNotNull IS NULL";
        assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE t.x = 1. " + "OR IS_NULL(t.wherever) AND IS_NULL(t.isNotNull))",
                query(Filters.exists(Filters.subQuery(subquery))));
    }

    @Test
    void parenthesizedProjectionStaysWithinTheSubquery() {
        assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE IS_NULL((t.x)) FROM t IN c.tags WHERE IS_NULL(t.y))",
                query(Filters.exists(Filters.subQuery("SELECT VALUE(t.x)IS NULL FROM t IN c.tags WHERE t.y IS NULL"))));
    }

    @Test
    void valueClauseStaysOutsideAnAdjacentLiteralNullTest() {
        for (final String literal : List.of("[t.x]", "{x: t.x}", "'IS NULL'", "\"quoted\"", "-1", "+1", "~(t.x)")) {
            final String subquery = "SELECT VALUE" + literal + " IS NOT NULL FROM t IN c.tags";
            assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE NOT IS_NULL(" + literal + ") FROM t IN c.tags)",
                    query(Filters.exists(Filters.subQuery(subquery))));
        }
    }

    @Test
    void adjacentProjectionParameterKeepsItsPositionAndQualifiedValuesRemainOperands() {
        final String subquery = "SELECT TOP ? VALUE? + t.value-1 IS NULL FROM t IN c.tags WHERE t.x = ?";
        assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT TOP @p0 VALUE IS_NULL(@p1 + t[\"value\"]-1) FROM t IN c.tags WHERE t.x = @p2)",
                parameterizedSubquery(subquery, List.of(1, 2, 3)));
        assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT TOP @p0 IS_NULL((t.x)) FROM t IN c.tags)",
                parameterizedSubquery("SELECT TOP ?(t.x) IS NULL FROM t IN c.tags", List.of(1)));
    }

    @Test
    void subqueryObjectKeyNamedIsDoesNotConsumeTheFollowingPredicate() {
        final String text = "SELECT VALUE {is: t.id, names: [t.name]} FROM t IN c.tags WHERE t.name IS NOT NULL";
        assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE {is: t.id, names: [t.name]} FROM t IN c.tags WHERE NOT IS_NULL(t.name))",
                query(Filters.exists(Filters.subQuery(text))));
    }

    @Test
    void boundIsTestsPreserveQuotedLiteralsAndParameterOrder() {
        final String text = "SELECT VALUE 1 FROM t IN c.tags WHERE\n(t.x)\tis not\t? AND t.y IS ? AND t.z = 'IS NULL ?'";
        assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE\n(t.x) != @p0 AND t.y = @p1 AND t.z = 'IS NULL ?')",
                parameterizedSubquery(text, List.of(1, 2)));
    }

    @Test
    void bracketAccessorsEscapeIdentifierIgnorableControlCharacters() {
        assertEquals("SELECT * FROM item c WHERE EXISTS (SELECT VALUE 1 FROM t IN c.tags WHERE t[\"a\\u0001b\"] = 1)",
                query(Filters.exists(Filters.subQuery("SELECT VALUE 1 FROM t IN c.tags WHERE t.a\001b = 1"))));
    }

    @Test
    void splitProjectionCannotReuseSeveralSiblings() {
        assertThrows(IllegalStateException.class, () -> executor.streamItems(List.of("c.id", "c.id, c.name", "c.name"), null, Item.class));
        verifyNoInteractions(container);
    }

    @Test
    void projectionUsesOneEncounterOrderEvenWhenAnUnorderedSetChangesItsIterationOrder() {
        final Collection<String> selections = new AbstractSet<>() {
            private boolean reversed;

            @Override
            public Iterator<String> iterator() {
                final List<String> values = List.of("ABS(1)", "ABS(2)");
                reversed = !reversed;
                return (reversed ? values : values.reversed()).iterator();
            }

            @Override
            public int size() {
                return 2;
            }
        };

        assertEquals("SELECT VALUE { \"ABS(1)\": ABS(1), \"ABS(2)\": ABS(2) } FROM directory c", query(selections, null, Directory.class));
    }

    public record Aliases(@Column(name = "label") String id, @Column(name = "id") String label, @ReadOnly @Column(name = "UPC") Long legacy,
            @Column(name = "upc") String code) {
    }

    @Test
    void projectionsKeepTheRequestedOrderAndCasingOfSwappedAndCaseDistinctAliases() {
        assertEquals("SELECT VALUE { \"label\": c.id, \"id\": c.label, \"legacy\": c.UPC, \"code\": c.upc } FROM aliases c WHERE c.upc = @p0",
                query(List.of("label", "id", "legacy", "code"), Filters.eq("code", "sku"), Aliases.class));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = { "c.id | id, name", "id, name | c.id", "ABS(1) | ABS(1), name" })
    void splitProjectionCannotBorrowAnotherSelectionsKey(final String first, final String second) {
        assertThrows(IllegalStateException.class, () -> executor.streamItems(List.of(first, second), null, Item.class));
        verifyNoInteractions(container);
    }

    @Test
    void queryMethodsRejectBlankTextBeforeCreatingPages() {
        assertThrows(IllegalArgumentException.class, () -> executor.queryItems(" \t", Item.class));
        assertThrows(IllegalArgumentException.class, () -> executor.streamItems("\n", Item.class));
        assertThrows(IllegalArgumentException.class, () -> executor.queryItems(new SqlQuerySpec("  "), Item.class));
        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(new SqlQuerySpec("\t"), Item.class));
        verifyNoInteractions(container);
    }

    @Test
    @SuppressWarnings("unchecked")
    void sameIteratorAndCloseFailureDoesNotHideOriginalException() {
        final CosmosPagedIterable<Item> rows = mock(CosmosPagedIterable.class);
        final Stream<FeedResponse<Item>> pages = mock(Stream.class);
        final RuntimeException failure = new IllegalStateException("closed");
        when(container.queryItems("SELECT * FROM c", null, Item.class)).thenReturn(rows);
        when(rows.streamByPage()).thenReturn(pages);
        when(pages.iterator()).thenThrow(failure);
        doThrow(failure).when(pages).close();

        final var result = executor.streamItems("SELECT * FROM c", Item.class);
        assertSame(failure, assertThrows(RuntimeException.class, result::toList));
        verify(pages).close();
    }

    public static class Address {
        @Column(name = "geo")
        public Coordinates location;
        public List<Address> more;
        @Column(name = "streetName")
        public String street;
        public String postalCode;
        @Column(name = "UPC")
        public String upper;
        @Column(name = "upc")
        public String lower;
    }

    @SuppressWarnings("serial")
    public static class Addresses extends LinkedHashSet<Address> {
    }

    public static class Household {
        public String id;
        public Addresses homes;
    }

    public static class Coordinates {
        public String lat;
    }

    public static class Box<T extends Address> {
        public T value;
    }

    public static class BoundedOwner<T extends Address> {
        public Box<?> wild;
        public List<T> homes;
    }

    @Test
    void openOwnerArgumentsRetainTheirDeclaredBoundsInConditionsAndProjections() {
        final String sql = query(Filters.eq("wild.value.street", "a"), BoundedOwner.class);
        assertTrue(sql.endsWith(" WHERE c.wild[\"value\"].streetName = @p0"), () -> sql);
        for (final String name : List.of("wild.value.more.street", "homes.street", "homes.location.lat")) {
            assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Filters.eq(name, "a"), BoundedOwner.class), name);
            assertThrows(IllegalArgumentException.class, () -> executor.streamItems(List.of(name), null, BoundedOwner.class), name);
        }
    }

    public static class Group<T> {
        public T main;
        public T[] units;
        public List<T> entries;
    }

    @SuppressWarnings("serial")
    public static class Bounded<T extends Address> extends ArrayList<T> {
    }

    @SuppressWarnings("serial")
    public static class Tagged<T> extends ArrayList<Address> {
    }

    public static class Directory {
        public String id;
        public Household family;
        public Group<Address> owner;
        public Group<Household> residents;
        public List<Group<Address>> groups;
        public Group<Address>[] teams;
        public Bounded<?> bounded;
        public Tagged<Item> tagged;
        @Column
        public Addresses direct;
        @NonColumn
        public Addresses ignored;
        public List<String> labels;
    }

    public static class OnlyAddresses {
        public List<Address> homes;
    }

    public static class IterableAddresses {
        public Iterable<Address> homes;
    }

    @Test
    void anIterableOfBeansNeedsAnArrayIteratorAndTheExactLeafName() {
        final var filter = assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Filters.eq("homes.lower", "a"), IterableAddresses.class));
        assertTrue(filter.getMessage().contains("FROM t IN c.homes WHERE t.upc = ?"), filter::getMessage);
        final var projection = assertThrows(IllegalArgumentException.class, () -> executor.streamItems(List.of("homes.lower"), null, IterableAddresses.class));
        assertTrue(projection.getMessage().contains("c[\"homes\"]"), projection::getMessage);
        verifyNoInteractions(container);
    }

    @Test
    void arrayFilterExamplesUseExactColumnCaseEvenInsideGenericOwners() {
        for (final String name : List.of("UPC", "upc")) {
            final var filter = assertThrows(IllegalArgumentException.class,
                    () -> executor.streamItems(Filters.eq("owner.entries." + name, "a"), Directory.class));
            assertTrue(filter.getMessage().contains("FROM t IN c.owner.entries WHERE t." + name + " = ?"), filter::getMessage);
        }
        verifyNoInteractions(container);
    }

    public static class Folder {
        public Folder next;
        public Group<Address> owner;
    }

    @Test
    void anEntityWithOnlyOneCollectionStillChecksPaths() {
        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Filters.eq("homes.street", "a"), OnlyAddresses.class));
        assertThrows(IllegalArgumentException.class, () -> executor.streamItems(List.of("homes.postalCode"), null, OnlyAddresses.class));
        verifyNoInteractions(container);
    }

    @Test
    void anUnrelatedTypeArgumentDoesNotAddFieldsToTheArrayElement() {
        // Item declares name, but Tagged<Item> contains Address and follows the unknown-member rule for name.
        final String sql = query(Filters.eq("tagged.name", "a"), Directory.class);
        assertTrue(sql.endsWith(" WHERE c.tagged.name = @p0"), () -> sql);
        final String projection = query(List.of("tagged.name"), null, Directory.class);
        assertTrue(projection.contains("\"tagged.name\": c.tagged.name"), () -> projection);
    }

    @Test
    void repeatedOwnersRetainTheBoundTypeAndLeafAlias() {
        final String sql = query(Filters.eq("next.next.owner.main.street", "a"), Folder.class);
        assertTrue(sql.endsWith(" WHERE c.next.next.owner.main.streetName = @p0"), () -> sql);
        final var error = assertThrows(IllegalArgumentException.class,
                () -> executor.streamItems(Filters.eq("next.next.owner.entries.street", "a"), Folder.class));
        assertTrue(error.getMessage().contains("FROM t IN c.next.next.owner.entries WHERE t.streetName = ?"), error::getMessage);
    }

    @Test
    void collectionSubclassIsAnArrayEvenWhenItIsTheOnlySpecialProperty() {
        final var filter = assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Filters.eq("homes.street", "a"), Household.class));
        assertTrue(filter.getMessage().contains("SELECT VALUE 1 FROM t IN c.homes WHERE t.streetName = ?"), filter::getMessage);

        final var projection = assertThrows(IllegalArgumentException.class, () -> executor.streamItems(List.of("homes.street"), null, Household.class));
        assertTrue(projection.getMessage().contains("c[\"homes\"]"), projection::getMessage);
        verifyNoInteractions(container);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = { "family.homes.street | c.family.homes", "bounded.street | c.bounded", "tagged.street | c.tagged",
            "owner.entries.street | c.owner.entries", "owner.units.street | c.owner.units", "residents.main.homes.street | c.residents.main.homes",
            "groups.main.street | c.groups", "teams.main.street | c.teams" })
    void memberChecksUseTheActualElementAndParentTypes(final String path, final String array) {
        final var filter = assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Filters.expr("c." + path + " = 'x'"), Directory.class));
        assertTrue(filter.getMessage().contains("FROM t IN " + array + " WHERE "), filter::getMessage);
        assertTrue(filter.getMessage().contains("streetName = ?"), filter::getMessage);
        final var selection = assertThrows(IllegalArgumentException.class, () -> executor.streamItems(List.of("id", path), null, Directory.class));
        assertTrue(selection.getMessage().startsWith("Cannot select '" + path + "'"), selection::getMessage);
        verifyNoInteractions(container);
    }

    @Test
    void nestedArrayRemedyKeepsEachIteratorAndTheMappedLeaf() {
        final var filter = assertThrows(IllegalArgumentException.class, () -> executor.streamItems(Filters.eq("groups.entries.street", "a"), Directory.class));
        assertTrue(filter.getMessage().contains("FROM t IN c.groups WHERE EXISTS (SELECT VALUE 1 FROM t2 IN t.entries WHERE t2.streetName = ?)"),
                filter::getMessage);
        verifyNoInteractions(container);
    }

    @Test
    void beanMemberOfAGenericOwnerUsesItsStoredName() {
        final String sql = query(Filters.eq("owner.main.street", "a"), Directory.class);
        assertTrue(sql.endsWith(" WHERE c.owner.main.streetName = @p0"), () -> sql);
        final String expression = query(Filters.expr("c.owner.main.street = 'a'"), Directory.class);
        assertTrue(expression.endsWith(" WHERE c.owner.main.streetName = 'a'"), () -> expression);
    }

    @Test
    void indexedValuesExcludedPropertiesAndUnknownMembersRemainUsable() {
        for (final String path : List.of("direct.street", "ignored.street", "labels.street", "family.homes.other")) {
            final String sql = query(Filters.eq(path, "a"), Directory.class);
            assertTrue(sql.endsWith(" WHERE c." + path + " = @p0"), () -> sql);
        }
        final String indexed = query(Filters.expr("homes[0].postalCode = 'a'"), Household.class);
        assertTrue(indexed.endsWith(" WHERE c.homes[0].postal_code = 'a'"), () -> indexed);
    }

    private String query(final Condition condition) {
        return query(condition, Item.class);
    }

    private String parameterizedSubquery(final String text, final List<?> values) {
        final SqlQuerySpec spec = querySpec(null, Filters.exists(Filters.subQuery(text, values)), Item.class);
        // Renumbered markers can look correct in the SQL even if a rewrite reordered or lost their bound values.
        final var parameters = spec.getParameters();
        assertEquals(values.size(), parameters.size());
        for (int i = 0; i < values.size(); i++) {
            assertEquals("@p" + i, parameters.get(i).getName());
            assertEquals(values.get(i), parameters.get(i).getValue(Object.class));
        }
        return spec.getQueryText();
    }

    private <T> String query(final Condition condition, final Class<T> itemType) {
        return query(null, condition, itemType);
    }

    private <T> String query(final Collection<String> columns, final Condition condition, final Class<T> itemType) {
        return querySpec(columns, condition, itemType).getQueryText();
    }

    @SuppressWarnings("unchecked")
    private <T> SqlQuerySpec querySpec(final Collection<String> columns, final Condition condition, final Class<T> itemType) {
        final CosmosPagedIterable<T> rows = mock(CosmosPagedIterable.class);
        final ArgumentCaptor<SqlQuerySpec> query = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(container.queryItems(query.capture(), any(), eq(itemType))).thenReturn(rows);
        when(rows.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        executor.streamItems(columns, condition, itemType).toList();
        return query.getValue();
    }
}
