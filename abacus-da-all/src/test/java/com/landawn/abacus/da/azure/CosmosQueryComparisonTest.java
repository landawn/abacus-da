package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.da.azure.CosmosContainerExecutorLineCoverageTest.Shipment;
import com.landawn.abacus.query.Dsl;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.SqlBuilder;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Exercises the comparison of two independently rendered queries. The current SQL builder cannot emit both sides of
 * most incompatible pairs, so these tests pass the two renderings directly to the executor's comparison routine.
 */
class CosmosQueryComparisonTest {
    private static final String WHERE = "SELECT * FROM t c WHERE ";

    private static Class<?> builder() throws ClassNotFoundException {
        return Class.forName(CosmosContainerExecutor.class.getName() + "$CosmosSqlBuilder");
    }

    public static class Depot {
        public String id;
        @Column("service area")
        public String area;
    }

    @Test
    void concurrentFirstLookupsPublishOneColumnDescriptionPerNamingPolicy() throws Exception {
        final Method lookup = method(builder(), "columnNames", Class.class, NamingPolicy.class);
        final int workers = 8;
        final CyclicBarrier start = new CyclicBarrier(workers);
        final List<Future<Object>> lookups = new ArrayList<>();
        try (var pool = Executors.newFixedThreadPool(workers)) {
            for (int i = 0; i < workers; i++) {
                lookups.add(pool.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    return lookup.invoke(null, Depot.class, NamingPolicy.CAMEL_CASE);
                }));
            }
            final Object metadata = lookups.getFirst().get();
            assertEquals(List.of("service area"), method(metadata.getClass(), "names").invoke(metadata));
            for (final var lookupResult : lookups) {
                assertSame(metadata, lookupResult.get());
            }
        }
    }

    private static Method method(final Class<?> type, final String name, final Class<?>... signature) throws ReflectiveOperationException {
        final Method result = type.getDeclaredMethod(name, signature);
        result.setAccessible(true);
        return result;
    }

    private static Object shipmentMapping() throws ReflectiveOperationException {
        final Object metadata = method(builder(), "mapping", Class.class, NamingPolicy.class).invoke(null, Shipment.class, NamingPolicy.CAMEL_CASE);
        return method(metadata.getClass(), "map").invoke(metadata);
    }

    private static String reconcile(final String written, final String generated, final int selections) throws ReflectiveOperationException {
        final Class<?> statement = Class.forName(CosmosContainerExecutor.class.getName() + "$AsWrittenQuery");
        final var constructor = statement.getDeclaredConstructor(String.class, int[].class);
        constructor.setAccessible(true);
        final int start = written.startsWith(WHERE) ? WHERE.length() : "SELECT ".length();
        final Object original = constructor.newInstance(written, new int[] { start, written.length() });
        final Method compare = method(CosmosContainerExecutor.class, "cosmosNamesMapped", String.class, statement, String.class, int.class, Class.class,
                ImmutableMap.class, NamingPolicy.class);

        return (String) compare.invoke(null, generated, original, null, selections, Shipment.class, shipmentMapping(), NamingPolicy.CAMEL_CASE);
    }

    @Test
    void anUnexpectedClauseLayoutDisablesTheOptionalRewrite() throws Exception {
        final String simple = "SELECT * FROM t c";
        assertNull(reconcile(simple, "VALUES (1)", 0));
        assertNull(reconcile("SELECT *", simple, 0));
        assertNull(reconcile(simple, "SELECT * LIMIT 1", 0));
        assertNull(reconcile(WHERE + "id = ?", simple, 0));
        // A single selection containing a list of expressions cannot be mapped one-to-one.
        assertNull(reconcile("SELECT 'before', id FROM t c", "SELECT 'after', id FROM t c", 1));
        final var error = assertThrows(java.lang.reflect.InvocationTargetException.class,
                () -> reconcile("SELECT 'before' FROM t c", "SELECT 'after' FROM t c", 1));
        assertTrue(assertInstanceOf(IllegalArgumentException.class, error.getCause()).getMessage().contains("the string literal 'before'"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', value = { "/* first */ id | /* second */ id", "(SELECT VALUE 1) | 1", "items.id | other", "id | other",
            "meta[0].city | meta[0].country", "id + 1 | id - 1" })
    void unrecognizedConditionChangesAreNeverPartiallyApplied(final String written, final String generated) throws Exception {
        assertNull(reconcile(WHERE + written, WHERE + generated, 0));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', value = { "F(id) | G(id)", "id | other", "items.id | itemId" })
    void aSubqueryWithUnrecognizedNamesFallsBackToTheWholeRenderedGroup(final String written, final String generated) throws Exception {
        final String select = WHERE + "EXISTS(SELECT VALUE ";
        final String from = " FROM s)";
        final String expected = select + generated + from;
        assertEquals(expected, reconcile(select + written + from, expected, 0));
    }

    @Test
    void anUnchangedSubqueryCanBeUsedAsOneProjection() throws Exception {
        final String projection = "SELECT (SELECT VALUE id FROM s) FROM t c";
        assertEquals(projection, reconcile(projection, projection, 1));
        final Method end = method(CosmosContainerExecutor.class, "renderedCosmosNameEnd", String.class, int.class, int.class, String.class);
        assertEquals(2, end.invoke(null, "id = 1", 0, 6, "c.id"));
        assertEquals(-1, end.invoke(null, "identifier", 0, 10, "c.id"));
    }

    @Test
    void aCommentCannotIntroduceAnArrayPathIntoTheCondition() throws Exception {
        final Method check = method(CosmosContainerExecutor.class, "checkNoCosmosNameLeftAsWritten", String.class, String.class, Class.class,
                ImmutableMap.class, NamingPolicy.class, List.class);
        assertNull(check.invoke(null, WHERE + "1 = 1 /* [items.id] */", null, Shipment.class, shipmentMapping(), NamingPolicy.CAMEL_CASE, List.of()));
    }

    @Test
    void aPathDiagnosticDoesNotSuggestAnArrayJoinForAnUnknownOrScalarMember() throws Exception {
        final Method reject = method(builder(), "arrayPathRejection", Class.class, String.class, NamingPolicy.class, String.class);
        for (final String path : List.of("absent.id", "id.city")) {
            final var error = (IllegalArgumentException) reject.invoke(null, Shipment.class, path, NamingPolicy.CAMEL_CASE, null);
            assertEquals("Cannot use '" + path + "': a path through a collection or array of beans of Shipment has no value in Cosmos DB", error.getMessage());
        }

        final Method rest = method(builder(), "renderedPathRest", String.class, String.class, int.class, NamingPolicy.class);
        assertEquals("home_city", rest.invoke(null, "geo.position.home_city", "meta.homeCity", 5, NamingPolicy.SNAKE_CASE));
        final Class<?> pathMap = Class.forName(builder().getName() + "$CosmosPathMap");
        final Method plain = method(pathMap, "isPlainSqlDottedName", String.class);
        assertEquals(false, plain.invoke(null, ""));
        assertEquals(true, plain.invoke(null, "meta.city"));
    }

    @Test
    void theOffsetIndexIsDiscardedForAnUnrelatedQuery() throws Exception {
        final Class<?> type = Class.forName(CosmosContainerExecutor.class.getName() + "$AsWrittenSqlBuilder");
        final Method ranges = method(type, "rawRanges", String.class);
        final SqlBuilder original = (SqlBuilder) method(type, "select", Collection.class).invoke(null, List.of("*"));
        assertNull(ranges.invoke(original, ""));
        original.from("t c").where(Filters.expr("id = 1")).build();
        assertNull(ranges.invoke(original, "SELECT * FROM t c WHERE id = 2"));
    }

    @Test
    void placeholderRestorationTouchesOnlyCompleteNamesAssignedForTheCurrentExpression() throws Exception {
        final Method plain = method(builder(), "isPlainRenderedName", String.class);
        assertEquals(false, plain.invoke(null, ""));
        assertEquals(true, plain.invoke(null, "c.$item_2"));
        assertEquals(false, plain.invoke(null, "c[\"city\"]"));

        final Method select = method(builder(), "select", Dsl.class, Collection.class, Class.class, ImmutableMap.class);
        final SqlBuilder query = (SqlBuilder) select.invoke(null, Dsl.PSB, List.of("*"), Shipment.class, shipmentMapping());
        final String prefix = "__cosmos_mapped_name_";
        final String literal = prefix + "12__";
        query.from("t c").where(Filters.expr(literal + " = " + prefix + "9__ AND " + prefix + "x = 3"));
        final Method restore = method(builder(), "restoreMappedNames", int.class, String.class, Map.class);
        restore.invoke(query, WHERE.length(), prefix, Map.of(literal, "c[\"city\"]"));
        assertEquals(WHERE + "c[\"city\"] = " + prefix + "9__ AND " + prefix + "x = 3", query.build().query());
    }
}
