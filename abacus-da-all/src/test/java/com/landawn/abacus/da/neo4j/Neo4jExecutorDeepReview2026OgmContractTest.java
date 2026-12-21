package com.landawn.abacus.da.neo4j;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;
import org.mockito.invocation.Invocation;
import org.neo4j.ogm.annotation.EndNode;
import org.neo4j.ogm.annotation.GeneratedValue;
import org.neo4j.ogm.annotation.Id;
import org.neo4j.ogm.annotation.NodeEntity;
import org.neo4j.ogm.annotation.Property;
import org.neo4j.ogm.annotation.Relationship;
import org.neo4j.ogm.annotation.RelationshipEntity;
import org.neo4j.ogm.annotation.StartNode;
import org.neo4j.ogm.annotation.typeconversion.Convert;
import org.neo4j.ogm.cypher.BooleanOperator;
import org.neo4j.ogm.cypher.ComparisonOperator;
import org.neo4j.ogm.cypher.Filter;
import org.neo4j.ogm.cypher.Filters;
import org.neo4j.ogm.cypher.PropertyValueTransformer;
import org.neo4j.ogm.cypher.function.ContainsAnyComparison;
import org.neo4j.ogm.cypher.function.DistanceComparison;
import org.neo4j.ogm.cypher.function.DistanceFromNativePoint;
import org.neo4j.ogm.cypher.function.DistanceFromPoint;
import org.neo4j.ogm.cypher.function.FilterFunction;
import org.neo4j.ogm.cypher.function.NativeDistanceComparison;
import org.neo4j.ogm.cypher.function.PropertyComparison;
import org.neo4j.ogm.cypher.query.Pagination;
import org.neo4j.ogm.cypher.query.SortOrder;
import org.neo4j.ogm.driver.Driver;
import org.neo4j.ogm.exception.core.MappingException;
import org.neo4j.ogm.exception.core.MissingOperatorException;
import org.neo4j.ogm.model.GraphModel;
import org.neo4j.ogm.model.RowModel;
import org.neo4j.ogm.request.GraphModelRequest;
import org.neo4j.ogm.request.GraphRowListModelRequest;
import org.neo4j.ogm.request.Request;
import org.neo4j.ogm.request.RestModelRequest;
import org.neo4j.ogm.request.RowModelRequest;
import org.neo4j.ogm.response.Response;
import org.neo4j.ogm.response.model.DefaultGraphModel;
import org.neo4j.ogm.response.model.DefaultRowModel;
import org.neo4j.ogm.response.model.NodeModel;
import org.neo4j.ogm.session.Session;
import org.neo4j.ogm.session.SessionFactory;
import org.neo4j.ogm.session.event.Event;
import org.neo4j.ogm.session.event.EventListener;
import org.neo4j.ogm.session.event.EventListenerAdapter;
import org.neo4j.ogm.transaction.AbstractTransaction;
import org.neo4j.ogm.typeconversion.AttributeConverter;
import org.neo4j.ogm.types.spatial.GeographicPoint2d;

/**
 * Pins the Neo4j-OGM behaviors that the {@link Neo4jExecutor} Javadoc documents, against a real OGM
 * {@link SessionFactory}/{@code Neo4jSession} whose {@link Driver} is mocked (no database): negative load depth for a
 * relationship entity, {@code getGraphId} for a primary-index-only entity, {@code save} of unmapped objects and
 * elements, the per-entity transactions of a collection {@code delete}, how {@code count} and the {@code Filter}/
 * {@code Filters} {@code loadAll} overloads send copies of the caller's {@link Filter} objects (distinct parameter names,
 * nothing resolved or re-indexed in place) and when they pass them as they are, which results {@code findOnly} and
 * {@code stream} count, {@code loadAll} by IDs of another Java type, the element checks of {@code delete}, and the
 * factory configuration a pooled session keeps.
 */
public class Neo4jExecutorDeepReview2026OgmContractTest {

    // ---- 2026-10-24 sliceW ----

    @NodeEntity
    public static class NativeIdNode {
        @Id
        @GeneratedValue
        Long id;
        Integer age;

        public NativeIdNode() {
        }

        NativeIdNode(final Long id) {
            this.id = id;
        }
    }

    @NodeEntity
    public static class PrimaryIndexNode {
        @Id
        String uuid;

        public PrimaryIndexNode() {
        }

        PrimaryIndexNode(final String uuid) {
            this.uuid = uuid;
        }
    }

    @RelationshipEntity(type = "LINKS")
    public static class Link {
        @Id
        @GeneratedValue
        Long id;
        @StartNode
        NativeIdNode from;
        @EndNode
        NativeIdNode to;
    }

    private static final class StopException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        StopException(final String message) {
            super(message);
        }
    }

    private final AtomicInteger commits = new AtomicInteger();
    private final AtomicInteger rollbacks = new AtomicInteger();
    private Driver driver;
    private Request request;

    @BeforeEach
    public void setUp() {
        driver = mock(Driver.class);
        when(driver.getTypeSystem()).thenCallRealMethod();
        when(driver.requiresTransaction()).thenReturn(true);
        when(driver.getTransactionFactorySupplier()).thenReturn(manager -> (type, bookmarks) -> new AbstractTransaction(manager) {
            @Override
            protected void rollback0() {
                rollbacks.incrementAndGet();
            }

            @Override
            protected void commit0() {
                commits.incrementAndGet();
            }
        });
        when(driver.getExceptionTranslator()).thenReturn(e -> e instanceof RuntimeException ? (RuntimeException) e : new RuntimeException(e));
        request = mock(Request.class);
        when(driver.request(any())).thenReturn(request);
    }

    // Only the tests that use these entities need OGM to scan and map them.
    private Neo4jExecutor nativeExecutor() {
        return new Neo4jExecutor(new SessionFactory(driver, NativeIdNode.class.getName(), PrimaryIndexNode.class.getName(), Link.class.getName()));
    }

    @Test
    public void testNegativeDepthIsRejectedForRelationshipEntityBeforeAnyQuery() {
        final Neo4jExecutor executor = nativeExecutor();
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.load(Link.class, 1L, -1)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Link.class, -1)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Link.class, List.of(1L), -1)), () -> verifyNoInteractions(request));
    }

    @Test
    public void testGetGraphIdOfEntityWithoutNativeIdFieldIsAlwaysNull() {
        final Neo4jExecutor executor = nativeExecutor();
        final NativeIdNode saved = new NativeIdNode(7L);
        final NativeIdNode transientNode = new NativeIdNode();

        assertAll(() -> assertNull(executor.getGraphId(new PrimaryIndexNode("u-1"))), () -> assertEquals(Long.valueOf(7L), executor.getGraphId(saved)),
                () -> assertNull(executor.getGraphId(transientNode)),
                // documented side effect: OGM writes a temporary negative placeholder into the native-ID field
                () -> assertTrue(transientNode.id != null && transientNode.id < 0, "placeholder id: " + transientNode.id));
    }

    @Test
    public void testSaveRejectsUnmappedSingleObjectSkipsUnmappedElementAndFailsOnNullElement() {
        final Neo4jExecutor executor = nativeExecutor();
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.save(new Object())),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.save(new Object(), 0)), () -> {
                    executor.save(List.of(new Object()));
                    // nothing was sent to the database for the skipped element
                    verify(request, never()).execute(any(RowModelRequest.class));
                }, () -> assertThrows(NullPointerException.class, () -> executor.save(Arrays.asList(new NativeIdNode(), null))));
    }

    @Test
    public void testDeleteOfIterableUsesOneTransactionPerEntity() {
        final Neo4jExecutor executor = nativeExecutor();
        final List<String> statements = new ArrayList<>();
        final StopException secondDeleteFailure = new StopException("second DELETE failed");
        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> {
            statements.add(invocation.<RowModelRequest> getArgument(0).getStatement());

            if (statements.size() == 2) {
                throw secondDeleteFailure;
            }

            return null;
        });

        final StopException thrown = assertThrows(StopException.class,
                () -> executor.delete(List.of(new NativeIdNode(10L), new NativeIdNode(11L), new NativeIdNode(12L))));

        assertAll(() -> assertSame(secondDeleteFailure, thrown),
                // the first entity's DELETE was committed in a transaction of its own, the second one's was rolled back,
                // and the third was never attempted
                () -> assertEquals(2, statements.size()), () -> assertEquals(1, commits.get()), () -> assertEquals(1, rollbacks.get()));
    }

    @Test
    public void testCountOfUnmappedClass() {
        final Neo4jExecutor executor = nativeExecutor();
        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.count(Object.class, Collections.emptyList()));

        assertAll(() -> assertEquals(RuntimeException.class, thrown.getClass()), () -> assertTrue(thrown.getMessage().contains("is not a persistable class")),
                () -> assertEquals(0L, executor.count(Object.class)));
    }

    @Test
    public void testCountFiltersInPlainListGetDistinctParameterNamesLikeFiltersObject() {
        final Neo4jExecutor executor = nativeExecutor();
        final List<Map<String, Object>> parameters = new ArrayList<>();
        when(request.execute(any(RestModelRequest.class))).thenAnswer(invocation -> {
            parameters.add(new LinkedHashMap<>(invocation.<RestModelRequest> getArgument(0).getParameters()));

            throw new StopException("captured");
        });

        final Filter plainMin = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filter plainMax = new Filter("age", ComparisonOperator.LESS_THAN, 65);
        plainMax.setBooleanOperator(BooleanOperator.AND);
        assertThrows(StopException.class, () -> executor.count(NativeIdNode.class, Arrays.asList(plainMin, plainMax)));

        final Filters filters = new Filters().add(new Filter("age", ComparisonOperator.GREATER_THAN, 18))
                .and(new Filter("age", ComparisonOperator.LESS_THAN, 65));
        assertThrows(StopException.class, () -> executor.count(NativeIdNode.class, filters));

        assertAll(() -> assertEquals(2, parameters.size()),
                // plain list (2026-10-24 apply-neo4j): count sends copies indexed by position, so the lower bound 18 is no
                // longer lost to a shared age_0 parameter
                () -> assertEquals(Map.of("age_0", 18, "age_1", 65), parameters.get(0)),
                () -> assertEquals(Map.of("age_0", 18, "age_1", 65), parameters.get(1)));
    }

    // ---- 2026-10-24 apply-neo4j ----

    @NodeEntity
    public static class Owner {
        @Id
        @GeneratedValue
        Long id;
        Integer age;
        String name;
        @Property(name = "owner_title")
        String title;
        String status;
        @Relationship(type = "OWNS")
        List<Pet> pets;
        @Relationship(type = "FOSTERS")
        List<Pet> fosterPets;
    }

    @NodeEntity
    public static class Pet {
        @Id
        @GeneratedValue
        Long id;
        Integer age;
        String name;
        @Property(name = "pet_title")
        String title;
        @Convert(PetValueConverter.class)
        String status;
        @Convert(PetValueConverter.class)
        @Property(name = "stored_tag")
        String tag;
        @Property(name = "rate%")
        Integer rate;
        @Property(name = "pet`name")
        @Convert(PetValueConverter.class)
        String nickname;
        @Property(name = "pet`labels")
        List<String> labels;
        @Property(name = "$distanceValue")
        String alternatePoint;
        @Property(name = "pet\\tag")
        String pathWithEscape;
        @Property(name = "票\\路径%🦋")
        String filePath;
        byte[] photo;
        @Convert(TagConverter.class)
        List<String> tags;
        List<PetState> states;
        PetState[] history;
        @Relationship(type = "TREATED_BY")
        Vet vet;
    }

    @NodeEntity
    public static class Vet {
        @Id
        @GeneratedValue
        Long id;
        Integer age;
        @Property(name = "vet_title")
        String title;
    }

    @RelationshipEntity(type = "ADOPTED")
    public static class Adoption {
        @Id
        @GeneratedValue
        Long id;
        @StartNode
        Owner owner;
        @EndNode
        Pet pet;
        @Property(name = "adoption_title")
        String title;
        String status;
        Integer years;
    }

    @NodeEntity
    public static class KnowsPerson {
        @Id
        @GeneratedValue
        Long id;
        String name;
        @Relationship(type = "KNOWS", direction = Relationship.Direction.OUTGOING)
        List<Knows> following;
        @Relationship(type = "KNOWS", direction = Relationship.Direction.INCOMING)
        List<Knows> followedBy;
    }

    /**
     * A relationship entity whose start/end fields also carry a contrary {@code @Relationship} direction (Neo4j-OGM lets
     * {@code @StartNode}/{@code @EndNode} win), plus an extra relationship field whose {@code OUTGOING} direction puts a
     * nested filter on it into Neo4j-OGM's start-node group.
     */
    @RelationshipEntity(type = "MIXED")
    public static class MixedAdoption {
        @Id
        @GeneratedValue
        Long id;
        @StartNode
        @Relationship(type = "MIXED", direction = Relationship.Direction.INCOMING)
        Owner owner;
        @EndNode
        @Relationship(type = "MIXED", direction = Relationship.Direction.OUTGOING)
        Pet pet;
        @Relationship(type = "REFERRED_BY", direction = Relationship.Direction.OUTGOING)
        Vet referrer;
        Integer years;
    }

    /** A relationship entity whose start and end nodes have the same label. */
    @RelationshipEntity(type = "KNOWS")
    public static class Knows {
        @Id
        @GeneratedValue
        Long id;
        @StartNode
        KnowsPerson from;
        @EndNode
        KnowsPerson to;
        Integer since;
    }

    /** A {@code Filter} subclass, which {@code count} cannot copy faithfully. */
    private static final class CustomFilter extends Filter {
        CustomFilter(final String propertyName, final ComparisonOperator operator, final Object value) {
            super(propertyName, operator, value);
        }
    }

    private final List<String> countStatements = new ArrayList<>();
    private final List<Map<String, Object>> countParameters = new ArrayList<>();

    /** Captures the statement and parameters of every count query and aborts the query before a result is read. */
    private void captureCountQueries() {
        when(request.execute(any(RestModelRequest.class))).thenAnswer(invocation -> {
            final RestModelRequest countRequest = invocation.getArgument(0);
            countStatements.add(countRequest.getStatement());
            countParameters.add(new LinkedHashMap<>(countRequest.getParameters()));

            throw new StopException("captured");
        });
    }

    private static void countCaptured(final Neo4jExecutor target, final Class<?> targetClass, final Iterable<Filter> filters) {
        assertThrows(StopException.class, () -> target.count(targetClass, filters));
    }

    private Neo4jExecutor petExecutor() {
        final String prefix = Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$";

        return new Neo4jExecutor(new SessionFactory(driver, prefix + "Owner", prefix + "Pet", prefix + "Vet", prefix + "Adoption"));
    }

    private static Filter joined(final BooleanOperator booleanOperator, final Filter filter) {
        filter.setBooleanOperator(booleanOperator);

        return filter;
    }

    private static Filter nested(final String nestedPropertyName, final Class<?> nestedPropertyType, final Filter filter) {
        filter.setNestedPropertyName(nestedPropertyName);
        filter.setNestedPropertyType(nestedPropertyType);

        return filter;
    }

    private static Filter deepNested(final Filter filter) {
        filter.setNestedPath(new Filter.NestedPathSegment("pets", Pet.class), new Filter.NestedPathSegment("vet", Vet.class));

        return filter;
    }

    @Test
    public void testCountPlainListLeavesCallerFiltersUnmodified() {
        final Neo4jExecutor executor = nativeExecutor();
        captureCountQueries();

        final Filter min = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filter max = joined(BooleanOperator.AND, new Filter("age", ComparisonOperator.LESS_THAN, 65));

        countCaptured(executor, NativeIdNode.class, Arrays.asList(min, max));

        assertAll(() -> assertEquals(Map.of("age_0", 18, "age_1", 65), countParameters.get(0)),
                // copies were sent: the caller's filters keep their index 0 and are not resolved against the counted class
                () -> assertEquals(Map.of("age_0", 18), min.parameters()), () -> assertEquals(Map.of("age_0", 65), max.parameters()),
                () -> assertNull(min.getOwnerEntityType()), () -> assertNull(max.getOwnerEntityType()),
                () -> assertEquals(BooleanOperator.NONE, min.getBooleanOperator()), () -> assertEquals(BooleanOperator.AND, max.getBooleanOperator()));
    }

    @Test
    public void testCountPlainListKeepsIndexesGivenByAnotherFiltersObject() {
        final Neo4jExecutor executor = nativeExecutor();
        captureCountQueries();

        final Filter excluded = new Filter("age", ComparisonOperator.EQUALS, 40);
        excluded.setNegated(true);
        final Filter min = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filter max = new Filter("age", ComparisonOperator.LESS_THAN, 65);
        final Filters owning = new Filters().add(excluded).and(min).and(max); // indexes 0, 1, 2

        countCaptured(executor, NativeIdNode.class, Arrays.asList(min, max));
        countCaptured(executor, NativeIdNode.class, owning);

        assertAll(
                // the copies are indexed by their position in the list ...
                () -> assertEquals(Map.of("age_0", 18, "age_1", 65), countParameters.get(0)),
                // ... while the caller's filters keep the indexes their Filters object gave them (re-indexing them to 0 and 1
                // would make that Filters object send age_0 twice)
                () -> assertEquals(Map.of("age_1", 18), min.parameters()), () -> assertEquals(Map.of("age_2", 65), max.parameters()),
                () -> assertEquals(Map.of("age_0", 40, "age_1", 18, "age_2", 65), countParameters.get(1)));
    }

    @Test
    public void testCountSendsCopiesOfFiltersObjectAndLeavesItUnmodified() {
        final Neo4jExecutor executor = nativeExecutor();
        captureCountQueries();

        final Filter min = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filter max = new Filter("age", ComparisonOperator.LESS_THAN, 65);

        countCaptured(executor, NativeIdNode.class, new Filters().add(min).and(max));

        assertAll(() -> assertEquals(Map.of("age_0", 18, "age_1", 65), countParameters.get(0)),
                // 2026-10-27 sliceW: a Filters object is copied too, so OGM no longer resolves the caller's own filters
                // (until then it was passed as it is and min/max got NativeIdNode as owner type)
                () -> assertNull(min.getOwnerEntityType()), () -> assertNull(max.getOwnerEntityType()));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testCountHandsSessionCopiesAndUncopyableIterablesAsTheyAre() {
        final SessionFactory mockFactory = mock(SessionFactory.class);
        final Session session = mock(Session.class);
        when(mockFactory.openSession()).thenReturn(session);
        final Neo4jExecutor mockExecutor = new Neo4jExecutor(mockFactory);

        final Filters filters = new Filters().add(new Filter("age", ComparisonOperator.GREATER_THAN, 18));
        final List<Filter> empty = Collections.emptyList();
        final List<Filter> withNull = Arrays.asList(new Filter("age", ComparisonOperator.GREATER_THAN, 18), null);
        final List<Filter> withSubclass = Arrays.asList(new Filter("age", ComparisonOperator.GREATER_THAN, 18),
                joined(BooleanOperator.AND, new CustomFilter("age", ComparisonOperator.LESS_THAN, 65)));
        final Filter withSegmentSubclass = new Filter("age", ComparisonOperator.GREATER_THAN, 1);
        withSegmentSubclass.setNestedPath(new Filter.NestedPathSegment("pets", Pet.class) {
        });
        final List<Filter> withCustomSegment = List.of(withSegmentSubclass);
        final Filter min = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filter max = joined(BooleanOperator.AND, new Filter("age", ComparisonOperator.LESS_THAN, 65));
        final List<Filter> plain = Arrays.asList(min, max);

        for (final Iterable<Filter> argument : Arrays.<Iterable<Filter>> asList(filters, empty, withNull, withSubclass, withCustomSegment, plain)) {
            mockExecutor.count(NativeIdNode.class, argument);
        }

        final ArgumentCaptor<Iterable> captor = ArgumentCaptor.forClass(Iterable.class);
        verify(session, times(6)).count(eq(NativeIdNode.class), captor.capture());
        final List<Iterable> passed = captor.getAllValues();

        assertAll(() -> {
            // 2026-10-27 sliceW: a Filters object is copied like any other iterable (it used to be passed as it is)
            assertInstanceOf(Filters.class, passed.get(0));
            assertNotSame(filters, passed.get(0));
            final Filter original = filters.iterator().next();
            final Filter copy = ((Filters) passed.get(0)).iterator().next();
            assertNotSame(original, copy);
            assertEquals(original.parameters(), copy.parameters());
        }, () -> assertSame(empty, passed.get(1)),
                // a filter that cannot be copied faithfully: the iterable is passed on as it is (today's behavior)
                () -> assertSame(withNull, passed.get(2)), () -> assertSame(withSubclass, passed.get(3)), () -> assertSame(withCustomSegment, passed.get(4)),
                () -> {
                    final Iterable<Filter> copies = passed.get(5);
                    assertInstanceOf(Filters.class, copies);

                    final List<Filter> copied = new ArrayList<>();
                    copies.forEach(copied::add);

                    assertEquals(2, copied.size());
                    assertNotSame(min, copied.get(0));
                    assertNotSame(max, copied.get(1));
                    assertEquals(Map.of("age_0", 18), copied.get(0).parameters());
                    assertEquals(Map.of("age_1", 65), copied.get(1).parameters());
                    assertEquals(BooleanOperator.AND, copied.get(1).getBooleanOperator());
                });
    }

    @Test
    public void testCountPlainListRendersNestedAndBooleanOperatorFiltersLikeFiltersObject() {
        captureCountQueries();

        final Neo4jExecutor petExecutor = petExecutor();
        final Map<String, Supplier<List<Filter>>> nodeCases = new LinkedHashMap<>();
        nodeCases.put("nested property", () -> List.of(nested("pets", Pet.class, new Filter("age", ComparisonOperator.GREATER_THAN, 1)),
                nested("pets", Pet.class, joined(BooleanOperator.AND, new Filter("age", ComparisonOperator.LESS_THAN, 10)))));
        nodeCases.put("OR, negation, ignore case", () -> {
            final Filter notBob = joined(BooleanOperator.AND, new Filter("name", ComparisonOperator.EQUALS, "bob"));
            notBob.setNegated(true);

            return List.of(new Filter("age", ComparisonOperator.LESS_THAN, 18),
                    joined(BooleanOperator.OR, new Filter("age", ComparisonOperator.GREATER_THAN, 65)), notBob,
                    joined(BooleanOperator.AND, new Filter("name", ComparisonOperator.EQUALS, "REX").ignoreCase()));
        });
        nodeCases.put("deep nested path", () -> List.of(deepNested(new Filter("age", ComparisonOperator.GREATER_THAN, 30)),
                deepNested(joined(BooleanOperator.AND, new Filter("age", ComparisonOperator.LESS_THAN, 60)))));
        nodeCases.put("principal and nested", () -> List.of(new Filter("name", ComparisonOperator.EQUALS, "ann"),
                nested("pets", Pet.class, joined(BooleanOperator.AND, new Filter("name", ComparisonOperator.EQUALS, "rex")))));

        final List<Executable> checks = new ArrayList<>();
        nodeCases.forEach((name, filters) -> checks.add(() -> assertRendersLikeFiltersObject(petExecutor, Owner.class, name, filters)));
        checks.add(() -> assertRendersLikeFiltersObject(petExecutor, Adoption.class, "relationship entity",
                () -> List.of(new Filter("years", ComparisonOperator.GREATER_THAN, 1),
                        joined(BooleanOperator.AND, new Filter("years", ComparisonOperator.LESS_THAN, 5)))));

        assertAll(checks);
    }

    private void assertRendersLikeFiltersObject(final Neo4jExecutor target, final Class<?> targetClass, final String name,
            final Supplier<List<Filter>> filters) {
        final int first = countStatements.size();
        final List<Filter> plain = filters.get();

        countCaptured(target, targetClass, plain);
        countCaptured(target, targetClass, new Filters(filters.get()));

        assertEquals(countStatements.get(first + 1), countStatements.get(first), name);
        assertEquals(countParameters.get(first + 1), countParameters.get(first), name);
        // the reference Filters object really gives every filter its own parameter
        assertEquals(plain.size(), countParameters.get(first + 1).size(), name + ": " + countParameters.get(first + 1));
    }

    @Test
    public void testCountPlainListLeavesCallerNestedFiltersUnresolvedAndReusable() {
        captureCountQueries();

        final Neo4jExecutor petExecutor = petExecutor();
        final Filter.NestedPathSegment petsSegment = new Filter.NestedPathSegment("pets", Pet.class);
        final Filter.NestedPathSegment vetSegment = new Filter.NestedPathSegment("vet", Vet.class);
        final Filter deep = new Filter("age", ComparisonOperator.GREATER_THAN, 30);
        deep.setNestedPath(petsSegment, vetSegment);
        final Filter nestedName = nested("pets", Pet.class, joined(BooleanOperator.AND, new Filter("name", ComparisonOperator.EQUALS, "rex")));

        countCaptured(petExecutor, Owner.class, Arrays.asList(deep, nestedName));

        // OGM shortens the nested path of a filter it counts relationship entities with; the caller's filter must survive it
        final Filter.NestedPathSegment petSegment = new Filter.NestedPathSegment("pet", Pet.class);
        final Filter adoptedPet = new Filter("age", ComparisonOperator.GREATER_THAN, 2);
        adoptedPet.setNestedPath(petSegment);
        final List<Filter> adoptionFilters = List.of(adoptedPet);

        countCaptured(petExecutor, Adoption.class, adoptionFilters);
        countCaptured(petExecutor, Adoption.class, adoptionFilters);

        assertAll(() -> assertEquals(3, countStatements.size()), () -> assertNull(petsSegment.getRelationshipType()),
                () -> assertNull(vetSegment.getNestedEntityTypeLabel()), () -> assertEquals(List.of(petsSegment, vetSegment), deep.getNestedPath()),
                () -> assertNull(deep.getOwnerEntityType()), () -> assertNull(nestedName.getRelationshipType()),
                () -> assertNull(nestedName.getNestedEntityTypeLabel()), () -> assertEquals(List.of(petSegment), adoptedPet.getNestedPath()),
                () -> assertNull(adoptedPet.getOwnerEntityType()),
                // the same plain list counted twice renders the same query
                () -> assertEquals(countStatements.get(1), countStatements.get(2)), () -> assertEquals(countParameters.get(1), countParameters.get(2)));
    }

    // ---- 2026-10-27 sliceW ----

    /** The label Neo4j-OGM derives for {@link NativeIdNode}. */
    private static final String NATIVE_ID_NODE_LABEL = Neo4jExecutorDeepReview2026OgmContractTest.class.getSimpleName() + "$NativeIdNode";

    private static final Map<String, Object> NO_PARAMETERS = Collections.emptyMap();

    private static NodeModel nativeIdNodeModel(final long id, final int age) {
        final NodeModel node = new NodeModel(id);
        node.setLabels(new String[] { NATIVE_ID_NODE_LABEL });
        node.setProperties(Map.of("age", age));

        return node;
    }

    /** One result row as the driver hands it to Neo4j-OGM for an entity query: the nodes the row returns. */
    private static GraphModel graphRow(final NodeModel... nodes) {
        final DefaultGraphModel row = new DefaultGraphModel();

        for (final NodeModel node : nodes) {
            row.addNode(node);
        }

        return row;
    }

    /** One single-column result row as the driver hands it to Neo4j-OGM for a scalar query. */
    private static RowModel scalarRow(final Object value) {
        return new DefaultRowModel(new Object[] { value }, new String[] { "x" });
    }

    @SafeVarargs
    private static <T> Response<T> responseOf(final T... rows) {
        final Deque<T> remaining = new ArrayDeque<>(Arrays.asList(rows));

        return new Response<>() {
            @Override
            public T next() {
                return remaining.poll();
            }

            @Override
            public void close() {
            }

            @Override
            public String[] columns() {
                return new String[] { "x" };
            }
        };
    }

    private static List<Long> idsOf(final Iterable<NativeIdNode> nodes) {
        final List<Long> ids = new ArrayList<>();
        nodes.forEach(node -> ids.add(node.id));

        return ids;
    }

    @Test
    public void testEntityQueryResultsAreTheDistinctEntitiesOfTheResultNotItsRows() {
        final Neo4jExecutor executor = nativeExecutor();
        final String cypher = "MATCH (p:NativeIdNode) RETURN p";

        // one node returned by two rows (e.g. one row per relationship of p)
        when(request.execute(any(GraphModelRequest.class)))
                .thenAnswer(invocation -> responseOf(graphRow(nativeIdNodeModel(1, 30)), graphRow(nativeIdNodeModel(1, 30))));
        final List<Long> repeatedNode = idsOf(executor.stream(NativeIdNode.class, cypher, NO_PARAMETERS).toList());
        final NativeIdNode onlyOfRepeatedNode = executor.findOnly(NativeIdNode.class, cypher, NO_PARAMETERS).get();

        // one row returning two such nodes (RETURN p, friend)
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(invocation -> responseOf(graphRow(nativeIdNodeModel(1, 30), nativeIdNodeModel(2, 40))));
        final List<Long> oneRowTwoNodes = idsOf(executor.stream(NativeIdNode.class, cypher, NO_PARAMETERS).toList());
        final RuntimeException twoResults = assertThrows(RuntimeException.class, () -> executor.findOnly(NativeIdNode.class, cypher, NO_PARAMETERS));

        // rows b, a, b: each entity once, in the order of first appearance
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(
                invocation -> responseOf(graphRow(nativeIdNodeModel(2, 40)), graphRow(nativeIdNodeModel(1, 30)), graphRow(nativeIdNodeModel(2, 40))));
        final List<Long> firstAppearanceOrder = idsOf(executor.stream(NativeIdNode.class, cypher, NO_PARAMETERS).toList());

        assertAll(() -> assertEquals(List.of(1L), repeatedNode), () -> assertEquals(Long.valueOf(1L), onlyOfRepeatedNode.id),
                () -> assertEquals(List.of(1L, 2L), oneRowTwoNodes), () -> assertTrue(twoResults.getMessage().contains("found 2"), twoResults.getMessage()),
                () -> assertEquals(List.of(2L, 1L), firstAppearanceOrder));
    }

    @Test
    public void testScalarQueryMapsRowByRowAndFindOnlyRejectsPrimitiveTargetClass() {
        final Neo4jExecutor executor = nativeExecutor();
        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> responseOf(scalarRow(5L), scalarRow(5L)));
        final List<Long> twoEqualRows = executor.stream(Long.class, "UNWIND [5, 5] AS x RETURN x", NO_PARAMETERS).toList();
        final RuntimeException twoResults = assertThrows(RuntimeException.class,
                () -> executor.findOnly(Long.class, "UNWIND [5, 5] AS x RETURN x", NO_PARAMETERS));

        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> responseOf(scalarRow(5L)));
        final Long wrapper = executor.findOnly(Long.class, "RETURN 5", NO_PARAMETERS).get();
        final List<Long> primitiveStream = executor.stream(long.class, "RETURN 5", NO_PARAMETERS).toList();
        final MappingException primitive = assertThrows(MappingException.class, () -> executor.findOnly(long.class, "RETURN 5", NO_PARAMETERS));

        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> responseOf(scalarRow(null)));
        final boolean wrapperNullIsEmpty = executor.findOnly(Long.class, "RETURN null", NO_PARAMETERS).isEmpty();
        // a null value is read as the primitive default 0L, which fails the same way
        assertThrows(MappingException.class, () -> executor.findOnly(long.class, "RETURN null", NO_PARAMETERS));
        final List<Long> wrapperNullStream = executor.stream(Long.class, "RETURN null", NO_PARAMETERS).toList();
        final List<Long> primitiveNullStream = executor.stream(long.class, "RETURN null", NO_PARAMETERS).toList();
        // a non-numeric primitive class keeps a null value
        final boolean booleanNullIsEmpty = executor.findOnly(boolean.class, "RETURN null", NO_PARAMETERS).isEmpty();

        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> responseOf(scalarRow(true)));
        assertThrows(MappingException.class, () -> executor.findOnly(boolean.class, "RETURN true", NO_PARAMETERS));

        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> responseOf());
        final boolean primitiveNoRowIsEmpty = executor.findOnly(long.class, "MATCH (n:None) RETURN count(n)", NO_PARAMETERS).isEmpty();

        assertAll(() -> assertEquals(List.of(5L, 5L), twoEqualRows), () -> assertTrue(twoResults.getMessage().contains("found 2"), twoResults.getMessage()),
                () -> assertEquals(Long.valueOf(5L), wrapper), () -> assertEquals(List.of(5L), primitiveStream),
                () -> assertTrue(primitive.getMessage().contains("to long"), primitive.getMessage()), () -> assertTrue(wrapperNullIsEmpty),
                () -> assertEquals(Collections.singletonList(null), wrapperNullStream), () -> assertEquals(List.of(0L), primitiveNullStream),
                () -> assertTrue(booleanNullIsEmpty), () -> assertTrue(primitiveNoRowIsEmpty));
    }

    @Test
    public void testLoadAllByIdsSilentlyMissesIdsOfAnotherJavaType() {
        final Neo4jExecutor executor = nativeExecutor();
        when(request.execute(any(GraphModelRequest.class)))
                .thenAnswer(invocation -> responseOf(graphRow(nativeIdNodeModel(1, 30)), graphRow(nativeIdNodeModel(2, 40))));

        final Collection<NativeIdNode> byIntegers = executor.loadAll(NativeIdNode.class, Arrays.asList(1, 2));
        final Collection<NativeIdNode> byIntegersSorted = executor.loadAll(NativeIdNode.class, Arrays.asList(1, 2), new SortOrder().add("age"));
        final Collection<NativeIdNode> byLongs = executor.loadAll(NativeIdNode.class, Arrays.asList(2L, 1L));

        assertAll(() -> assertTrue(byIntegers.isEmpty(), byIntegers::toString), () -> assertTrue(byIntegersSorted.isEmpty(), byIntegersSorted::toString),
                // the same rows are found by Long ids, in the order of the ids supplied
                () -> assertEquals(List.of(2L, 1L), idsOf(byLongs)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.load(NativeIdNode.class, 1)));
    }

    @Test
    public void testDeleteRejectsNullOrUnmappedElementBeforeDeletingAnything() {
        final Neo4jExecutor executor = nativeExecutor();
        final NativeIdNode saved = new NativeIdNode(5L);

        assertAll(() -> assertThrows(NullPointerException.class, () -> executor.delete(Arrays.asList(saved, null))),
                () -> assertThrows(NullPointerException.class, () -> executor.delete(new Object[] { saved, null })),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.delete(Arrays.asList(saved, new Object()))),
                // nothing was sent: the element checks run before the first DELETE
                () -> verifyNoInteractions(request));
    }

    @Test
    public void testPooledSessionKeepsTheFactoryConfigurationItWasOpenedWith() {
        final SessionFactory factory = new SessionFactory(driver, Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$NativeIdNode");
        final AtomicInteger preDeletes = new AtomicInteger();
        final EventListener listener = new EventListenerAdapter() {
            @Override
            public void onPreDelete(final Event event) {
                preDeletes.incrementAndGet();
            }
        };

        final Neo4jExecutor usedBefore = new Neo4jExecutor(factory);
        usedBefore.deleteAll(NativeIdNode.class); // opens the session it pools afterwards
        factory.register(listener);
        usedBefore.deleteAll(NativeIdNode.class); // reuses that session, opened before the registration
        final int afterPooledSessionBeforeRegistration = preDeletes.get();

        final Neo4jExecutor usedAfter = new Neo4jExecutor(factory);
        usedAfter.deleteAll(NativeIdNode.class); // opens a session after the registration
        final int afterNewSession = preDeletes.get();
        factory.deregister(listener);
        usedAfter.deleteAll(NativeIdNode.class); // its pooled session still calls the listener
        final int afterDeregistration = preDeletes.get();

        assertAll(() -> assertEquals(0, afterPooledSessionBeforeRegistration), () -> assertEquals(1, afterNewSession),
                () -> assertEquals(2, afterDeregistration));
    }

    @NodeEntity
    public static class RenamedNode {
        @Id
        @GeneratedValue
        Long id;
        @Property(name = "full_name")
        String name;
    }

    @NodeEntity
    public static class PlainNameNode {
        @Id
        @GeneratedValue
        Long id;
        String name;
    }

    private final List<String> loadStatements = new ArrayList<>();
    private final List<Map<String, Object>> loadParameters = new ArrayList<>();

    /** An executor over RenamedNode, PlainNameNode and NativeIdNode whose depth-0 loads capture their statement and parameters. */
    private Neo4jExecutor capturingLoadExecutor() {
        captureLoadQueries();
        final String prefix = Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$";

        return new Neo4jExecutor(new SessionFactory(driver, prefix + "RenamedNode", prefix + "PlainNameNode", prefix + "NativeIdNode"));
    }

    private void captureLoadQueries() {
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(invocation -> {
            final GraphModelRequest graphRequest = invocation.getArgument(0);
            loadStatements.add(graphRequest.getStatement());
            loadParameters.add(new LinkedHashMap<>(graphRequest.getParameters()));

            return responseOf();
        });
    }

    @Test
    public void testLoadAllLeavesTheCallersFilterAndFiltersUnmodified() {
        final Neo4jExecutor target = capturingLoadExecutor();

        final Filter byName = new Filter("name", ComparisonOperator.EQUALS, "ann");
        target.loadAll(RenamedNode.class, byName, 0);

        final Filter one = new Filter("age", ComparisonOperator.EQUALS, 1);
        final Filter two = new Filter("age", ComparisonOperator.EQUALS, 2);
        new Filters().add(one).or(two); // gives two the index 1
        target.loadAll(NativeIdNode.class, two, 0);

        final Filter inFilters = new Filter("name", ComparisonOperator.EQUALS, "bob");
        target.loadAll(RenamedNode.class, new Filters().add(inFilters), 0);

        assertAll(() -> assertEquals(3, loadStatements.size()),
                // the copies were resolved against RenamedNode ...
                () -> assertTrue(loadStatements.get(0).contains("n.`full_name`"), loadStatements.get(0)),
                () -> assertTrue(loadStatements.get(2).contains("n.`full_name`"), loadStatements.get(2)),
                () -> assertEquals(Map.of("age_0", 2), loadParameters.get(1)),
                // ... while the caller's filters keep their own state: not resolved, not re-indexed
                () -> assertEquals("name", byName.getPropertyName()), () -> assertNull(byName.getOwnerEntityType()),
                () -> assertEquals(Map.of("age_1", 2), two.parameters()), () -> assertNull(two.getOwnerEntityType()),
                () -> assertEquals("name", inFilters.getPropertyName()), () -> assertNull(inFilters.getOwnerEntityType()));
    }

    @Test
    public void testFiltersObjectReusedAfterSingleFilterLoadAllStillSendsBothParameters() {
        final Neo4jExecutor target = capturingLoadExecutor();
        captureCountQueries();

        final Filter one = new Filter("age", ComparisonOperator.EQUALS, 1);
        final Filter two = new Filter("age", ComparisonOperator.EQUALS, 2);
        final Filters either = new Filters().add(one).or(two);

        target.loadAll(NativeIdNode.class, two, 0);
        target.loadAll(NativeIdNode.class, either, 0);
        countCaptured(target, NativeIdNode.class, either);

        // The earlier code re-indexed two to 0, so either sent age_0 twice and "age = 1 OR age = 2" ran as "age = 2 OR age = 2"
        assertAll(() -> assertEquals(Map.of("age_0", 1, "age_1", 2), loadParameters.get(1)),
                () -> assertEquals(Map.of("age_0", 1, "age_1", 2), countParameters.get(0)));
    }

    @Test
    public void testFilterReusedForASecondClassResolvesAgainstThatClass() {
        final Neo4jExecutor target = capturingLoadExecutor();
        captureCountQueries();

        final Filter byName = new Filter("name", ComparisonOperator.EQUALS, "ann");
        target.loadAll(RenamedNode.class, byName, 0);
        target.loadAll(PlainNameNode.class, byName, 0);

        final Filters byNameFilters = new Filters().add(new Filter("name", ComparisonOperator.EQUALS, "bob"));
        target.loadAll(RenamedNode.class, byNameFilters, 0);
        target.loadAll(PlainNameNode.class, byNameFilters, 0);

        countCaptured(target, RenamedNode.class, byNameFilters);
        countCaptured(target, PlainNameNode.class, byNameFilters);

        assertAll(() -> assertEquals(4, loadStatements.size()), () -> assertTrue(loadStatements.get(0).contains("n.`full_name`"), loadStatements.get(0)),
                // The earlier code kept the first class's resolution: PlainNameNode was queried on full_name and matched nothing
                () -> assertTrue(loadStatements.get(1).contains("n.`name`"), loadStatements.get(1)),
                () -> assertTrue(loadStatements.get(2).contains("n.`full_name`"), loadStatements.get(2)),
                () -> assertTrue(loadStatements.get(3).contains("n.`name`"), loadStatements.get(3)),
                () -> assertTrue(countStatements.get(0).contains("n.`full_name`"), countStatements.get(0)),
                () -> assertTrue(countStatements.get(1).contains("n.`name`"), countStatements.get(1)));
    }

    @Test
    public void testEveryFilterLoadAllOverloadHandsOgmCopiesAndOtherArgumentsUnchanged() {
        final SessionFactory mockFactory = mock(SessionFactory.class);
        final Session session = mock(Session.class);
        when(mockFactory.openSession()).thenReturn(session);
        final Neo4jExecutor mockExecutor = new Neo4jExecutor(mockFactory);

        final SortOrder sortOrder = new SortOrder().add("age");
        final Pagination pagination = new Pagination(0, 10);
        final List<List<Object>> tails = List.of(List.of(), List.of(1), List.of(sortOrder), List.of(sortOrder, 1), List.of(pagination), List.of(pagination, 1),
                List.of(sortOrder, pagination), List.of(sortOrder, pagination, 1));

        final Filter filter = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filter first = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filters filters = new Filters().add(first).and(new Filter("age", ComparisonOperator.LESS_THAN, 65));

        mockExecutor.loadAll(NativeIdNode.class, filter);
        mockExecutor.loadAll(NativeIdNode.class, filter, 1);
        mockExecutor.loadAll(NativeIdNode.class, filter, sortOrder);
        mockExecutor.loadAll(NativeIdNode.class, filter, sortOrder, 1);
        mockExecutor.loadAll(NativeIdNode.class, filter, pagination);
        mockExecutor.loadAll(NativeIdNode.class, filter, pagination, 1);
        mockExecutor.loadAll(NativeIdNode.class, filter, sortOrder, pagination);
        mockExecutor.loadAll(NativeIdNode.class, filter, sortOrder, pagination, 1);
        mockExecutor.loadAll(NativeIdNode.class, filters);
        mockExecutor.loadAll(NativeIdNode.class, filters, 1);
        mockExecutor.loadAll(NativeIdNode.class, filters, sortOrder);
        mockExecutor.loadAll(NativeIdNode.class, filters, sortOrder, 1);
        mockExecutor.loadAll(NativeIdNode.class, filters, pagination);
        mockExecutor.loadAll(NativeIdNode.class, filters, pagination, 1);
        mockExecutor.loadAll(NativeIdNode.class, filters, sortOrder, pagination);
        mockExecutor.loadAll(NativeIdNode.class, filters, sortOrder, pagination, 1);

        // arguments that cannot be copied faithfully, or need no copy, are passed as they are
        final CustomFilter custom = new CustomFilter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filters withCustom = new Filters().add(custom);
        final Filters empty = new Filters();
        mockExecutor.loadAll(NativeIdNode.class, custom);
        mockExecutor.loadAll(NativeIdNode.class, withCustom);
        mockExecutor.loadAll(NativeIdNode.class, empty);
        mockExecutor.loadAll(NativeIdNode.class, (Filters) null);

        final List<Invocation> loads = new ArrayList<>();
        mockingDetails(session).getInvocations().stream().filter(invocation -> invocation.getMethod().getName().equals("loadAll")).forEach(loads::add);

        final List<Executable> checks = new ArrayList<>();
        checks.add(() -> assertEquals(20, loads.size()));

        for (int i = 0; i < 16; i++) {
            final Invocation load = loads.get(i);
            final boolean single = i < 8;
            final List<Object> tail = tails.get(i % 8);

            checks.add(() -> {
                final Object[] arguments = load.getArguments();
                assertSame(NativeIdNode.class, arguments[0]);
                // the same OGM overload as before, with every other argument passed as it is
                assertSame(single ? Filter.class : Filters.class, load.getMethod().getParameterTypes()[1]);
                assertEquals(tail.size(), arguments.length - 2, load.toString());

                for (int j = 0; j < tail.size(); j++) {
                    assertEquals(tail.get(j), arguments[j + 2], load.toString());
                }

                if (single) {
                    assertNotSame(filter, arguments[1]);
                    assertEquals(Map.of("age_0", 18), ((Filter) arguments[1]).parameters());
                } else {
                    assertNotSame(filters, arguments[1]);
                    final List<Filter> copies = new ArrayList<>();
                    ((Filters) arguments[1]).forEach(copies::add);
                    assertEquals(2, copies.size());
                    assertNotSame(first, copies.get(0));
                    assertEquals(Map.of("age_0", 18), copies.get(0).parameters());
                    assertEquals(Map.of("age_1", 65), copies.get(1).parameters());
                    assertEquals(BooleanOperator.AND, copies.get(1).getBooleanOperator());
                }
            });
        }

        checks.add(() -> assertSame(custom, loads.get(16).getArguments()[1]));
        checks.add(() -> assertSame(withCustom, loads.get(17).getArguments()[1]));
        checks.add(() -> assertSame(empty, loads.get(18).getArguments()[1]));
        checks.add(() -> assertNull(loads.get(19).getArguments()[1]));

        assertAll(checks);
    }

    // 2026-10-27 second-pass review (r2W): the loadAll fallbacks and nested paths

    @NodeEntity
    public static class FriendNode {
        @Id
        @GeneratedValue
        Long id;
        Integer age;
        @Relationship(type = "KNOWS")
        List<FriendNode> friends;
    }

    @Test
    public void testLoadAllPassesAnUncopyableArgumentAsItIsSoOgmResolvesItInPlace() {
        final Neo4jExecutor target = capturingLoadExecutor();
        final Neo4jExecutor pets = petExecutor();

        final CustomFilter custom = new CustomFilter("name", ComparisonOperator.EQUALS, "ann");
        target.loadAll(RenamedNode.class, custom, 0);

        // all or nothing: the plain filter of a Filters object that also holds a Filter subclass is not copied either
        final Filter plain = new Filter("name", ComparisonOperator.EQUALS, "bob");
        target.loadAll(RenamedNode.class, new Filters().add(plain).and(new CustomFilter("name", ComparisonOperator.EQUALS, "cy")), 0);

        final Filter.NestedPathSegment customSegment = new Filter.NestedPathSegment("pets", Pet.class) {
        };
        final Filter withCustomSegment = new Filter("age", ComparisonOperator.GREATER_THAN, 1);
        withCustomSegment.setNestedPath(customSegment);
        pets.loadAll(Owner.class, withCustomSegment, 0);

        assertAll(() -> assertEquals(3, loadStatements.size()),
                // Neo4j-OGM resolved the caller's own objects ("Filter Arguments" in the Neo4jExecutor class documentation)
                () -> assertEquals("full_name", custom.getPropertyName()), () -> assertSame(RenamedNode.class, custom.getOwnerEntityType()),
                () -> assertEquals("full_name", plain.getPropertyName()), () -> assertSame(RenamedNode.class, plain.getOwnerEntityType()),
                () -> assertSame(Owner.class, withCustomSegment.getOwnerEntityType()), () -> assertEquals("OWNS", customSegment.getRelationshipType()));
    }

    @Test
    public void testLoadAllHandsSessionFiltersWithAnUncopyableNestedPathAsTheyAre() {
        final SessionFactory mockFactory = mock(SessionFactory.class);
        final Session session = mock(Session.class);
        when(mockFactory.openSession()).thenReturn(session);
        final Neo4jExecutor mockExecutor = new Neo4jExecutor(mockFactory);

        final Filter withCustomSegment = new Filter("age", ComparisonOperator.GREATER_THAN, 1);
        withCustomSegment.setNestedPath(new Filter.NestedPathSegment("pets", Pet.class) {
        });
        final Filter withNullSegment = new Filter("age", ComparisonOperator.GREATER_THAN, 1);
        withNullSegment.setNestedPath((Filter.NestedPathSegment) null);
        final Filters filtersWithCustomSegment = new Filters().add(new Filter("age", ComparisonOperator.LESS_THAN, 9)).and(withCustomSegment);
        final Filters filtersWithNullSegment = new Filters().add(withNullSegment);

        mockExecutor.loadAll(Owner.class, withCustomSegment);
        mockExecutor.loadAll(Owner.class, withNullSegment);
        mockExecutor.loadAll(Owner.class, filtersWithCustomSegment);
        mockExecutor.loadAll(Owner.class, filtersWithNullSegment);

        final ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
        verify(session, times(2)).loadAll(eq(Owner.class), filterCaptor.capture());
        final ArgumentCaptor<Filters> filtersCaptor = ArgumentCaptor.forClass(Filters.class);
        verify(session, times(2)).loadAll(eq(Owner.class), filtersCaptor.capture());

        assertAll(() -> assertSame(withCustomSegment, filterCaptor.getAllValues().get(0)),
                () -> assertSame(withNullSegment, filterCaptor.getAllValues().get(1)),
                () -> assertSame(filtersWithCustomSegment, filtersCaptor.getAllValues().get(0)),
                () -> assertSame(filtersWithNullSegment, filtersCaptor.getAllValues().get(1)));
    }

    @Test
    public void testLoadAllCopiesNestedPathsSegmentBySegment() {
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();
        final Neo4jExecutor friends = new Neo4jExecutor(new SessionFactory(driver, Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$FriendNode"));

        final Filter.NestedPathSegment petsSegment = new Filter.NestedPathSegment("pets", Pet.class);
        final Filter.NestedPathSegment vetSegment = new Filter.NestedPathSegment("vet", Vet.class);
        final Filter deep = new Filter("age", ComparisonOperator.GREATER_THAN, 30);
        deep.setNestedPath(petsSegment, vetSegment);
        pets.loadAll(Owner.class, new Filters().add(deep), 0);

        // one segment instance at two positions of a path (friends of friends)
        final Filter.NestedPathSegment friendsSegment = new Filter.NestedPathSegment("friends", FriendNode.class);
        final Filter repeated = new Filter("age", ComparisonOperator.EQUALS, 7);
        repeated.setNestedPath(friendsSegment, friendsSegment);
        friends.loadAll(FriendNode.class, repeated, 0);

        final Filter distinct = new Filter("age", ComparisonOperator.EQUALS, 7);
        distinct.setNestedPath(new Filter.NestedPathSegment("friends", FriendNode.class), new Filter.NestedPathSegment("friends", FriendNode.class));
        friends.loadAll(FriendNode.class, distinct, 0);

        assertAll(() -> assertEquals(3, loadStatements.size()),
                // the caller's path and segments are neither resolved nor replaced
                () -> assertEquals(List.of(petsSegment, vetSegment), deep.getNestedPath()), () -> assertNull(deep.getOwnerEntityType()),
                () -> assertNull(petsSegment.getRelationshipType()), () -> assertNull(vetSegment.getNestedEntityTypeLabel()),
                () -> assertNull(friendsSegment.getRelationshipType()),
                // every position gets a segment copy of its own, so Neo4j-OGM's identity-based last-segment check renders a
                // repeated instance like distinct segments (the original renders "(:`Label`)(m0)", which is not valid Cypher)
                () -> assertEquals(loadStatements.get(2), loadStatements.get(1)));
    }

    @Test
    public void testReusedChainedFilterInLeadingOrStandalonePositionDropsStaleBooleanOperator() {
        captureLoadQueries();
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final Filter otherOwnerFilter0 = new Filter("age", ComparisonOperator.GREATER_THAN, 0);
        final Filter petNameFilter = nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "ann"));
        new Filters().add(otherOwnerFilter0).or(petNameFilter); // mutates petNameFilter: index=1, booleanOperator=OR

        pets.loadAll(Owner.class, petNameFilter, 0);
        countCaptured(pets, Owner.class, List.of(petNameFilter));

        final Filter otherOwnerFilter = new Filter("name", ComparisonOperator.EQUALS, "bob");
        final Filter reusedAgeFilter = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        new Filters().add(otherOwnerFilter).or(reusedAgeFilter); // mutates reusedAgeFilter: index=1, booleanOperator=OR
        final Filter nestedPetFilter = nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        final Filters conjunctive = new Filters().add(reusedAgeFilter).and(nestedPetFilter);

        pets.loadAll(Owner.class, conjunctive, 0);
        countCaptured(pets, Owner.class,
                List.of(reusedAgeFilter, nested("pets", Pet.class, joined(BooleanOperator.AND, new Filter("name", ComparisonOperator.EQUALS, "rex")))));

        assertAll(() -> assertEquals(BooleanOperator.OR, petNameFilter.getBooleanOperator()),
                // guard: the caller's filter reused as the leading filter of a Filters object and of a plain list keeps its OR
                () -> assertEquals(BooleanOperator.OR, reusedAgeFilter.getBooleanOperator()),
                () -> assertEquals(BooleanOperator.AND, nestedPetFilter.getBooleanOperator()),
                // guards only: Neo4j-OGM's node-entity query builder ignores the operator of a lone nested filter, so these two
                // hold with or without the reset (the relationship-entity case, which does depend on it, is
                // testReusedChainedNestedFilterOnRelationshipEntityRendersValidCypher)
                () -> assertTrue(!loadStatements.get(0).contains("WHERE ( OR ") && !loadStatements.get(0).contains("WHERE ( AND "), loadStatements.get(0)),
                () -> assertTrue(!countStatements.get(0).contains("WHERE ( OR ") && !countStatements.get(0).contains("WHERE ( AND "), countStatements.get(0)),
                // the leftover OR of the leading non-nested filter combined with a nested one is rejected by Neo4j-OGM with an
                // UnsupportedOperationException unless it is reset, so no statement would be captured
                () -> assertEquals(2, loadParameters.get(1).size()), () -> assertEquals(2, countParameters.get(1).size()));
    }

    /**
     * A nested filter still carrying {@code OR} from an earlier {@code .or(...)} chain, used on its own for a relationship
     * entity: Neo4j-OGM's relationship query builder writes the operator of the first start-node filter verbatim, so
     * without the reset of the standalone copy's operator both {@code count} and {@code loadAll} render
     * {@code WHERE ( OR n.name = ...)}, which is not valid Cypher.
     */
    @Test
    public void testReusedChainedNestedFilterOnRelationshipEntityRendersValidCypher() {
        // a relationship-entity load at depth 1 is sent as a graph-row-list request
        when(request.execute(any(GraphRowListModelRequest.class))).thenAnswer(invocation -> {
            loadStatements.add(((GraphRowListModelRequest) invocation.getArgument(0)).getStatement());

            throw new StopException("captured");
        });
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final Filter otherAdoptionFilter = new Filter("years", ComparisonOperator.GREATER_THAN, 1);
        final Filter ownerNameFilter = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        new Filters().add(otherAdoptionFilter).or(ownerNameFilter); // mutates ownerNameFilter: index=1, booleanOperator=OR

        countCaptured(pets, Adoption.class, List.of(ownerNameFilter));
        assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, ownerNameFilter, 1));

        assertAll(() -> assertEquals(BooleanOperator.OR, ownerNameFilter.getBooleanOperator()), () -> assertEquals(1, countStatements.size()),
                () -> assertEquals(1, loadStatements.size()), () -> assertTrue(countStatements.get(0).contains("WHERE ( n.`name` = "), countStatements.get(0)),
                () -> assertTrue(loadStatements.get(0).contains("WHERE ( n.`name` = "), loadStatements.get(0)),
                () -> assertTrue(!countStatements.get(0).contains(" OR ") && !loadStatements.get(0).contains(" OR "),
                        countStatements.get(0) + " / " + loadStatements.get(0)));
    }

    /**
     * Before the fix: Neo4j-OGM's relationship query builder moves the start-node and end-node filters into groups and writes each
     * group's first operator verbatim, so an ordinary chain such as {@code [years > 1, AND owner.name]} on a relationship
     * entity rendered {@code WHERE ( AND n.name = ... ) AND r0.years > ...} for {@code count} and the {@code Filters}
     * overloads of {@code loadAll}, which Neo4j rejects. The executor now resets an {@code AND} on the first start-node and
     * the first end-node copy.
     */
    @Test
    public void testChainedStartAndEndNodeFiltersOnRelationshipEntityRenderValidCypher() {
        when(request.execute(any(GraphRowListModelRequest.class))).thenAnswer(invocation -> {
            loadStatements.add(((GraphRowListModelRequest) invocation.getArgument(0)).getStatement());

            throw new StopException("captured");
        });
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final Filter years = new Filter("years", ComparisonOperator.GREATER_THAN, 1);
        final Filter ownerName = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Filters callers = new Filters().add(years).and(ownerName);

        countCaptured(pets, Adoption.class, callers);
        assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, callers, 1));
        assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, callers, new SortOrder("years"), new Pagination(0, 5), 1));
        // a plain list whose nested filter carries AND
        countCaptured(pets, Adoption.class, List.of(new Filter("years", ComparisonOperator.GREATER_THAN, 1),
                joined(BooleanOperator.AND, nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))));
        // two start-node filters: only the first is reset, the second keeps its AND
        countCaptured(pets, Adoption.class,
                new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                        .and(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))
                        .and(nested("owner", Owner.class, new Filter("age", ComparisonOperator.EQUALS, 3))));
        // an end-node filter only
        countCaptured(pets, Adoption.class, new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                .and(nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"))));
        // both: Neo4j-OGM joins the end-node group to the start-node group with AND itself
        countCaptured(pets, Adoption.class,
                new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                        .and(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))
                        .and(nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"))));
        // The years constraint belongs to just the first alternative.
        final Filters mixed = new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                .and(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))
                .or(nested("owner", Owner.class, new Filter("age", ComparisonOperator.EQUALS, 3)));
        assertThrows(UnsupportedOperationException.class, () -> pets.count(Adoption.class, mixed));
        assertThrows(UnsupportedOperationException.class, () -> pets.loadAll(Adoption.class, mixed));

        assertAll(() -> assertEquals(5, countStatements.size()), () -> assertEquals(2, loadStatements.size()),
                () -> assertTrue(countStatements.get(0).contains("WHERE ( n.`name` = $`owner_name_1` ) AND r0.`years` > $`years_0`"), countStatements.get(0)),
                () -> assertTrue(loadStatements.get(0).contains("WHERE ( n.`name` = $`owner_name_1` ) AND r0.`years` > $`years_0`"), loadStatements.get(0)),
                () -> assertTrue(loadStatements.get(1).contains("WHERE ( n.`name` = $`owner_name_1` ) AND r0.`years` > $`years_0`"), loadStatements.get(1)),
                () -> assertTrue(countStatements.get(1).contains("WHERE ( n.`name` = $`owner_name_1` ) AND r0.`years` > $`years_0`"), countStatements.get(1)),
                () -> assertTrue(countStatements.get(2).contains("WHERE ( n.`name` = $`owner_name_1` AND n.`age` = $`owner_age_2` ) AND "),
                        countStatements.get(2)),
                () -> assertTrue(countStatements.get(3).contains("$Pet`) WHERE n.`name` = $`name_1` WITH n MATCH (n)<-[r0:`ADOPTED`]-(m) WHERE r0.`years` > "),
                        countStatements.get(3)),
                () -> assertTrue(countStatements.get(4).contains("WHERE ( n.`name` = $`owner_name_1` AND m.`name` = $`pet_name_2` ) AND "),
                        countStatements.get(4)),
                () -> assertTrue(countStatements.stream().noneMatch(s -> s.contains("( AND ") || s.contains("( OR ")), countStatements::toString),
                // the caller's filters keep their operators
                () -> assertEquals(BooleanOperator.NONE, years.getBooleanOperator()), () -> assertEquals(BooleanOperator.AND, ownerName.getBooleanOperator()),
                () -> assertNull(ownerName.getOwnerEntityType()));
    }

    /** Relationship predicates can be conjoined with endpoints but cannot be extracted from an alternative. */
    @Test
    public void relationshipConditionsCannotMoveAcrossEndpointAlternatives() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        final String prefix = Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$";
        final Neo4jExecutor knows = new Neo4jExecutor(new SessionFactory(driver, prefix + "KnowsPerson", prefix + "Knows"));

        assertThrows(UnsupportedOperationException.class,
                () -> pets.count(Adoption.class, new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                        .or(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))));

        final Filters leading = new Filters().add(new Filter("since", ComparisonOperator.GREATER_THAN, 1))
                .and(personName("from", "ann", false))
                .or(personName("to", "bob", false));
        final Filters trailing = new Filters().add(personName("from", "ann", true))
                .or(personName("to", "bob", false))
                .and(new Filter("since", ComparisonOperator.GREATER_THAN, 1));
        for (final Filters mixed : List.of(leading, trailing)) {
            assertThrows(UnsupportedOperationException.class, () -> knows.count(Knows.class, mixed));
            assertThrows(UnsupportedOperationException.class, () -> knows.loadAll(Knows.class, mixed));
        }
        verifyNoInteractions(request);
        countCaptured(knows, Knows.class,
                new Filters().add(new Filter("since", ComparisonOperator.GREATER_THAN, 1))
                        .and(nested("from", KnowsPerson.class, new Filter("name", ComparisonOperator.EQUALS, "ann")))
                        .and(nested("to", KnowsPerson.class, new Filter("name", ComparisonOperator.EQUALS, "bob"))));

        assertEquals(1, countStatements.size());
        assertTrue(countStatements.getFirst().contains("WHERE ( n.`name` = $`from_name_1` AND m.`name` = $`to_name_2` ) AND r0.`since` > "));
    }

    /**
     * Neo4j-OGM resolves a nested property name ignoring case ({@code ClassInfo.relationshipFieldByName}), so
     * {@code owner} and {@code OWNER} are one start-node group. The reset must group the same way: only the group's first
     * filter is reset (a case-sensitive grouping would also reset the second filter, and Neo4j-OGM would then throw a
     * {@code MissingOperatorException}). Without the reset the first and third statements are valid and the second and fourth
     * render the invalid {@code WHERE ( AND ...}.
     */
    @Test
    public void testFirstNodeFilterResetGroupsNestedPropertyNamesIgnoringCase() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        countCaptured(pets, Adoption.class, new Filters().add(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))
                .and(nested("OWNER", Owner.class, new Filter("age", ComparisonOperator.EQUALS, 3))));
        countCaptured(pets, Adoption.class,
                new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                        .and(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))
                        .and(nested("Owner", Owner.class, new Filter("age", ComparisonOperator.EQUALS, 3))));
        countCaptured(pets, Adoption.class,
                new Filters().add(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))
                        .and(nested("Owner", Owner.class, new Filter("age", ComparisonOperator.EQUALS, 3)))
                        .and(new Filter("years", ComparisonOperator.GREATER_THAN, 1)));
        countCaptured(pets, Adoption.class,
                new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                        .and(nested("PET", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex")))
                        .and(nested("pet", Pet.class, new Filter("age", ComparisonOperator.EQUALS, 2))));

        assertAll(() -> assertEquals(4, countStatements.size()),
                () -> assertTrue(countStatements.get(0).contains("WHERE ( n.`name` = $`owner_name_0` AND n.`age` = $`OWNER_age_1` )"), countStatements.get(0)),
                () -> assertTrue(countStatements.get(1).contains("WHERE ( n.`name` = $`owner_name_1` AND n.`age` = $`Owner_age_2` ) AND r0.`years` > "),
                        countStatements.get(1)),
                () -> assertTrue(countStatements.get(2).contains("WHERE ( n.`name` = $`owner_name_0` AND n.`age` = $`Owner_age_1` ) AND r0.`years` > "),
                        countStatements.get(2)),
                () -> assertTrue(
                        countStatements.get(3)
                                .contains("$Pet`) WHERE n.`name` = $`name_1` AND n.`age` = $`age_2` WITH n MATCH (n)<-[r0:`ADOPTED`]-(m) WHERE r0.`years` > "),
                        countStatements.get(3)));
    }

    /**
     * The reset groups by the resolved field's direction, not by name: a start-node and an end-node filter with case
     * variants of their names are each the first of their group, and on {@link MixedAdoption} {@code @StartNode}/
     * {@code @EndNode} win over a contrary {@code @Relationship} direction, while the extra {@code OUTGOING}
     * {@code referrer} field joins the start-node group (a grouping by lower-cased name would also reset its filter, and
     * Neo4j-OGM would throw a {@code MissingOperatorException}).
     */
    @Test
    public void testFirstNodeFilterResetGroupsByResolvedDirection() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        final String prefix = Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$";
        final Neo4jExecutor mixed = new Neo4jExecutor(new SessionFactory(driver, prefix + "Owner", prefix + "Pet", prefix + "Vet", prefix + "MixedAdoption"));

        countCaptured(pets, Adoption.class,
                new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                        .and(nested("Pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex")))
                        .and(nested("OWNER", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"))));
        countCaptured(mixed, MixedAdoption.class,
                new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                        .and(nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex")))
                        .and(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))
                        .and(nested("OWNER", Owner.class, new Filter("age", ComparisonOperator.EQUALS, 3))));
        countCaptured(mixed, MixedAdoption.class,
                new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                        .and(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))
                        .and(nested("referrer", Vet.class, new Filter("age", ComparisonOperator.EQUALS, 50))));
        countCaptured(mixed, MixedAdoption.class, new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                .and(nested("referrer", Vet.class, new Filter("age", ComparisonOperator.EQUALS, 50))));

        assertAll(() -> assertEquals(4, countStatements.size()),
                () -> assertTrue(countStatements.get(0).contains("WHERE ( n.`name` = $`OWNER_name_1` AND m.`name` = $`Pet_name_2` ) AND r0.`years` > "),
                        countStatements.get(0)),
                () -> assertTrue(
                        countStatements.get(1)
                                .contains("WHERE ( n.`name` = $`owner_name_1` AND n.`age` = $`OWNER_age_3` AND m.`name` = $`pet_name_2` ) AND r0.`years` > "),
                        countStatements.get(1)),
                () -> assertTrue(countStatements.get(2).contains("WHERE ( n.`name` = $`owner_name_1` AND n.`age` = $`referrer_age_2` ) AND r0.`years` > "),
                        countStatements.get(2)),
                () -> assertTrue(countStatements.get(3).contains("WHERE ( n.`age` = $`referrer_age_1` ) AND r0.`years` > "), countStatements.get(3)));
    }

    @Test
    public void nestedRelationshipPropertiesRespectTheSelectedDirection() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor knows = new Neo4jExecutor(new SessionFactory(driver, KnowsPerson.class.getName(), Knows.class.getName()));
        final Filter direct = nested("following", Knows.class, new Filter("since", ComparisonOperator.EQUALS, 2024));
        final Filter path = new Filter("since", ComparisonOperator.EQUALS, 2025);
        path.setNestedPath(new Filter.NestedPathSegment("FOLLOWING", Knows.class));

        final Filters either = direct.or(path);
        countCaptured(knows, KnowsPerson.class, either);
        knows.loadAll(KnowsPerson.class, either, 0);
        for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
            assertTrue(query.contains("MATCH (n)-[r0:`KNOWS`]->(m0) WHERE r0.`since` = $`following_since_0` OR r0.`since` = $`following_since_1`"), query);
        }
        assertEquals(Map.of("following_since_0", 2024, "following_since_1", 2025), countParameters.getLast());
        assertEquals(countParameters.getLast(), loadParameters.getLast());

        final Filter reverse = nested("followedBy", Knows.class, new Filter("since", ComparisonOperator.EQUALS, 2026));
        assertThrows(UnsupportedOperationException.class, () -> knows.count(KnowsPerson.class, direct.and(reverse)));
        assertThrows(UnsupportedOperationException.class, () -> knows.loadAll(KnowsPerson.class, direct.or(reverse), 0));
        assertEquals(1, countStatements.size());
        assertEquals(1, loadStatements.size());
        assertNull(direct.getRelationshipDirection());
        assertNull(path.getNestedPath().getFirst().getNestedEntityTypeLabel());
    }

    @NodeEntity(label = "KNOWS")
    public static class Network {
        @Id
        @GeneratedValue
        Long id;
        @Relationship(type = "LINK")
        List<Network> following;
        @Relationship(type = "BRANCH")
        List<Network> branches;
        @Relationship(type = "CONTACT")
        List<KnowsPerson> contacts;
        @Relationship(type = "OTHER")
        List<Knows> mismatched;
    }

    @Test
    public void deepNodeAndRelationshipPredicatesCannotShareAnAlias() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor networks = new Neo4jExecutor(
                new SessionFactory(driver, Network.class.getName(), KnowsPerson.class.getName(), Knows.class.getName()));
        final Filter edge = new Filter("since", ComparisonOperator.EQUALS, 2010);
        edge.setNestedPath(new Filter.NestedPathSegment("contacts", KnowsPerson.class), new Filter.NestedPathSegment("following", Knows.class));
        final Filter node = new Filter("since", ComparisonOperator.EQUALS, 2012);
        final Filter.NestedPathSegment branch = new Filter.NestedPathSegment("branches", Network.class);
        node.setNestedPath(branch, new Filter.NestedPathSegment("following", Network.class));

        // The node label and the relationship type are both KNOWS. OGM would put both
        // predicates on the first node (or both on the first relationship).
        for (final Filters filters : List.of(node.and(edge), edge.and(node))) {
            assertThrows(UnsupportedOperationException.class, () -> networks.count(Network.class, filters));
            assertThrows(UnsupportedOperationException.class, () -> networks.loadAll(Network.class, filters, 0));
        }
        node.setNestedPath(branch, branch);
        assertThrows(UnsupportedOperationException.class, () -> networks.count(Network.class, node.and(edge)));
        verifyNoInteractions(request);

        // In this order OGM looks up the second terminal by field as well as label.
        final Filters distinct = edge.and(node);
        countCaptured(networks, Network.class, distinct);
        networks.loadAll(Network.class, distinct, 0);
        for (final String query : List.of(countStatements.getFirst(), loadStatements.getFirst())) {
            assertTrue(query.contains("WHERE r0.`since` = $`since_0`") && query.contains("WHERE m1.`since` = $`since_1`"), query);
        }
        assertEquals(Map.of("since_0", 2010, "since_1", 2012), countParameters.getFirst());
        assertEquals(countParameters.getFirst(), loadParameters.getFirst());
        assertNull(branch.getRelationshipType());
    }

    @Test
    public void aPathThroughARelationshipMustContinueToTheOtherEndpoint() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor people = new Neo4jExecutor(new SessionFactory(driver, KnowsPerson.class.getName(), Knows.class.getName()));
        for (final boolean outgoing : List.of(false, true)) {
            final Filter.NestedPathSegment edge = new Filter.NestedPathSegment(outgoing ? "following" : "followedBy", Knows.class);
            final Filter person = new Filter("name", ComparisonOperator.EQUALS, "Ann");
            person.setNestedPath(edge, new Filter.NestedPathSegment(outgoing ? "from" : "to", KnowsPerson.class));
            assertThrows(UnsupportedOperationException.class, () -> people.count(KnowsPerson.class, List.of(person)));
            assertThrows(UnsupportedOperationException.class, () -> people.loadAll(KnowsPerson.class, person, 0));

            person.setNestedPath(edge, new Filter.NestedPathSegment(outgoing ? "to" : "from", KnowsPerson.class));
            countCaptured(people, KnowsPerson.class, List.of(person));
            people.loadAll(KnowsPerson.class, person, 0);
            for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
                assertTrue(query.contains(outgoing ? "MATCH (n)-[:`KNOWS`]->(m0)" : "MATCH (n)<-[:`KNOWS`]-(m0)"), query);
                assertTrue(query.contains("WHERE m0.`name` = $`name_0`"), query);
            }
            assertNull(edge.getRelationshipDirection());
        }
        assertEquals(2, countStatements.size());
        assertEquals(2, loadStatements.size());
    }

    @Test
    public void aRelationshipPathCannotRequireTwoTypesForTheSameEdge() {
        final Neo4jExecutor networks = new Neo4jExecutor(
                new SessionFactory(driver, Network.class.getName(), KnowsPerson.class.getName(), Knows.class.getName()));
        final Filter edge = new Filter("since", ComparisonOperator.EQUALS, 2010);
        edge.setNestedPath(new Filter.NestedPathSegment("branches", Network.class), new Filter.NestedPathSegment("mismatched", Knows.class));
        assertThrows(IllegalArgumentException.class, () -> networks.count(Network.class, List.of(edge)));
        assertThrows(IllegalArgumentException.class, () -> networks.loadAll(Network.class, edge, 0));
        verifyNoInteractions(request);
    }

    @Test
    public void differentHopCountsCannotBindTheSameTerminalAlias() {
        final Neo4jExecutor friends = new Neo4jExecutor(new SessionFactory(driver, FriendNode.class.getName()));
        final Filter.NestedPathSegment step = new Filter.NestedPathSegment("friends", FriendNode.class);
        final Filter two = new Filter("age", ComparisonOperator.EQUALS, 18);
        two.setNestedPath(step, step);
        final Filter three = new Filter("age", ComparisonOperator.EQUALS, 20);
        three.setNestedPath(step, step, step);
        assertThrows(UnsupportedOperationException.class, () -> friends.count(FriendNode.class, two.and(three)));
        assertThrows(UnsupportedOperationException.class, () -> friends.loadAll(FriendNode.class, three.and(two), 0));
        verifyNoInteractions(request);
    }

    @Test
    public void containsAnyRequiresACollectionOnTheGraphSideOfACollectionConverter() {
        final Neo4jExecutor pets = petExecutor();
        for (final String property : List.of("tags", "photo")) {
            final Object value = property.equals("tags") ? List.of("a", "b") : new byte[] { 1, 2 };
            final Filter filter = new Filter(property, new ContainsAnyComparison(value));
            assertThrows(IllegalArgumentException.class, () -> pets.count(Pet.class, List.of(filter)));
            assertThrows(IllegalArgumentException.class, () -> pets.loadAll(Pet.class, filter, 0));
        }
        verifyNoInteractions(request);
    }

    @Test
    public void nodeFiltersOnTheSameFieldShareOnePredicateGroup() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();

        for (final boolean path : List.of(false, true)) {
            for (final boolean reverse : List.of(false, true)) {
                final Filter direct = nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
                final Filter other = new Filter("name", ComparisonOperator.EQUALS, "max");
                if (path) {
                    other.setNestedPath(new Filter.NestedPathSegment("PETS", Pet.class));
                } else {
                    nested("PETS", Pet.class, other);
                }
                final Filters filters = reverse ? other.or(direct) : direct.or(other);

                countCaptured(pets, Owner.class, filters);
                pets.loadAll(Owner.class, filters, 0);
                for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
                    assertTrue(query.contains("WHERE m0.`name` = $`pets_name_0` OR m0.`name` = $`pets_name_1` "), query);
                    assertEquals(query.indexOf("`OWNS`"), query.lastIndexOf("`OWNS`"), query);
                }
                final Map<String, String> expected = Map.of("pets_name_0", reverse ? "max" : "rex", "pets_name_1", reverse ? "rex" : "max");
                assertEquals(expected, countParameters.getLast());
                assertEquals(expected, loadParameters.getLast());
                assertEquals(path, other.isDeepNested());
                assertEquals("PETS", path ? other.getNestedPath().getFirst().getPropertyName() : other.getNestedPropertyName());
            }
        }
    }

    @Test
    public void nodeAlternativesCannotSilentlyMoveToDifferentWhereClauses() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter own = nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        final Filter foster = nested("fosterPets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "max"));
        final Filters either = own.or(foster);
        assertThrows(UnsupportedOperationException.class, () -> pets.count(Owner.class, either));
        assertThrows(UnsupportedOperationException.class, () -> pets.loadAll(Owner.class, either, 0));

        final Filters interleaved = new Filters().add(own)
                .and(new Filter("age", ComparisonOperator.EQUALS, 22))
                .or(nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "max")));
        final Filters leading = new Filters().add(new Filter("name", ComparisonOperator.EQUALS, "a"))
                .and(nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "x")))
                .or(nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "y")));
        final Filters trailing = new Filters().add(nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "x")))
                .or(nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "y")))
                .and(new Filter("age", ComparisonOperator.EQUALS, 22));
        for (final Filters mixed : List.of(leading, trailing, interleaved)) {
            assertThrows(UnsupportedOperationException.class, () -> pets.count(Owner.class, mixed));
            assertThrows(UnsupportedOperationException.class, () -> pets.loadAll(Owner.class, mixed, 0));
        }
        verifyNoInteractions(request);
    }

    @Test
    public void nodePathsOfDifferentLengthsKeepTheirOwnTerminalPredicates() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor friends = new Neo4jExecutor(new SessionFactory(driver, FriendNode.class.getName()));
        final Filter.NestedPathSegment step = new Filter.NestedPathSegment("friends", FriendNode.class);
        final Filter first = new Filter("age", ComparisonOperator.EQUALS, 18);
        first.setNestedPath(step);
        final Filter second = new Filter("age", ComparisonOperator.EQUALS, 20);
        second.setNestedPath(step, step);
        final Filters both = first.and(second);
        countCaptured(friends, FriendNode.class, both);
        friends.loadAll(FriendNode.class, both, 0);

        for (final String query : List.of(countStatements.getFirst(), loadStatements.getFirst())) {
            assertTrue(query.contains("WHERE m0.`age` = ") && query.contains("WHERE m1.`age` = "), query);
            assertTrue(query.contains("MATCH (n)-[:`KNOWS`]->(m0)") && query.contains("-[:`KNOWS`]->(m1)"), query);
        }
        assertEquals(Map.of("friends_age_0", 18, "age_1", 20), countParameters.getFirst());
        assertEquals(countParameters.getFirst(), loadParameters.getFirst());
        assertThrows(UnsupportedOperationException.class, () -> friends.count(FriendNode.class, first.or(second)));
        assertEquals(List.of(step), first.getNestedPath());
        assertEquals(List.of(step, step), second.getNestedPath());
        assertNull(step.getRelationshipType());
    }

    @Test
    public void conflictingDeepPathsAreRejectedBeforeTheMapperCanJoinTheirLeaves() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter first = deepNested(new Filter("age", ComparisonOperator.EQUALS, 30));
        final Filter second = new Filter("age", ComparisonOperator.EQUALS, 40);
        second.setNestedPath(new Filter.NestedPathSegment("fosterPets", Pet.class), new Filter.NestedPathSegment("vet", Vet.class));
        final Filters paths = first.and(second);
        assertThrows(UnsupportedOperationException.class, () -> pets.count(Owner.class, paths));
        assertThrows(UnsupportedOperationException.class, () -> pets.loadAll(Owner.class, paths, 0));

        final Filter.NestedPathSegment head = new Filter.NestedPathSegment("owner", Owner.class);
        first.getNestedPath().addFirst(head);
        second.getNestedPath().addFirst(head);
        assertThrows(UnsupportedOperationException.class, () -> pets.count(Adoption.class, paths));
        assertThrows(UnsupportedOperationException.class, () -> pets.loadAll(Adoption.class, paths, 1));
        verifyNoInteractions(request);
    }

    @Test
    public void oneStepEndFilterDoesNotChangeTheLabelChosenForDirectStartFilters() {
        captureCountQueries();
        captureRelationshipLoads();
        final Neo4jExecutor pets = new Neo4jExecutor(
                new SessionFactory(driver, Owner.class.getName(), Pet.class.getName(), Vet.class.getName(), MixedAdoption.class.getName()));
        final Filter owner = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Filter referrer = nested("referrer", Vet.class, new Filter("age", ComparisonOperator.EQUALS, 50));
        final Filter incoming = new Filter("name", ComparisonOperator.EQUALS, "rex");
        incoming.setNestedPath(new Filter.NestedPathSegment("pet", Pet.class));
        final Filters filters = new Filters().add(owner).and(referrer).and(incoming);
        countCaptured(pets, MixedAdoption.class, filters);
        assertThrows(StopException.class, () -> pets.loadAll(MixedAdoption.class, filters, 1));
        for (final String query : List.of(countStatements.getFirst(), loadStatements.getFirst())) {
            assertTrue(query.contains("$Owner`)-[r0:`MIXED`]->(m:") && query.contains("$Pet`) WHERE"), query);
        }
        assertEquals(Map.of("owner_name_0", "bob", "referrer_age_1", 50, "pet_name_2", "rex"), countParameters.getFirst());
        assertNull(incoming.getNestedPropertyName());
    }

    @Test
    public void customFiltersDisableValidationForTheWholeGroupInEitherOrder() {
        final SessionFactory factory = mock(SessionFactory.class);
        final Session session = mock(Session.class);
        when(factory.openSession()).thenReturn(session);
        final SessionFactory mapped = new SessionFactory(driver, Owner.class.getName(), Pet.class.getName(), Vet.class.getName());
        when(factory.metaData()).thenReturn(mapped.metaData());
        final Neo4jExecutor target = new Neo4jExecutor(factory);
        final Filter unknown = nested("customField", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        final Filter custom = new CustomFilter("age", ComparisonOperator.EQUALS, 3);
        for (final Filters filters : List.of(unknown.and(custom), custom.and(unknown))) {
            target.count(Owner.class, filters);
            target.loadAll(Owner.class, filters);
            verify(session).count(Owner.class, filters);
            verify(session).loadAll(Owner.class, filters);
        }
    }

    @Test
    public void convertedContainsAnyAcceptsListsArraysAndSinglePassInputs() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        for (final String property : List.of("states", "history")) {
            final AtomicInteger opened = new AtomicInteger();
            final Iterable<PetState> once = () -> {
                assertEquals(1, opened.incrementAndGet());
                return List.of(PetState.AVAILABLE).iterator();
            };

            for (final Object value : List.of(new PetState[] { PetState.AVAILABLE }, List.of(PetState.AVAILABLE), once)) {
                final Filter filter = nested("pets", Pet.class, new Filter(property, new ContainsAnyComparison(value)));
                countCaptured(pets, Owner.class, List.of(filter));
                assertEquals(List.of("AVAILABLE"), graphValue(countParameters.getLast().get("pets_" + property + "_0")));
            }
            assertEquals(1, opened.get());
        }
    }

    @Test
    public void unrepresentableEndpointLabelsFailBeforeAnUnrelatedPathCanReplaceThem() {
        captureCountQueries();
        final Neo4jExecutor pets = new Neo4jExecutor(
                new SessionFactory(driver, Owner.class.getName(), Pet.class.getName(), Vet.class.getName(), MixedAdoption.class.getName()));
        final Filter owner = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Filter referrer = nested("referrer", Vet.class, new Filter("age", ComparisonOperator.EQUALS, 50));
        final Filters filters = new Filters().add(owner).and(referrer).and(vetAge());
        assertThrows(UnsupportedOperationException.class, () -> pets.count(MixedAdoption.class, filters));
        assertThrows(UnsupportedOperationException.class, () -> pets.loadAll(MixedAdoption.class, filters, 1));
        final Filters alternatives = new Filters().add(owner).and(referrer).or(nested("owner", Owner.class, new Filter("age", ComparisonOperator.EQUALS, 24)));
        assertThrows(UnsupportedOperationException.class, () -> pets.count(MixedAdoption.class, alternatives));
        verifyNoInteractions(request);
    }

    private record TrimmedIn<T>(List<T> candidates) implements FilterFunction<List<T>> {
        @Override
        public List<T> getValue() {
            return candidates;
        }

        @Override
        public String expression(final String node, final String property, final UnaryOperator<String> name) {
            return "trim(" + node + ".`" + property + "`) IN $`" + name.apply("terms") + "` ";
        }

        @Override
        public Map<String, Object> parameters(final UnaryOperator<String> name, final PropertyValueTransformer transformer) {
            return Map.of(name.apply("terms"), candidates.stream().map(transformer::transformPropertyValue).toList());
        }
    }

    @Test
    public void customFunctionsUseTheMappedPropertyAndConverterForEachNestedFilter() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter first = nested("pets", Pet.class, new Filter("tag", new TrimmedIn<>(List.of("ready"))));
        final Filter second = nested("pets", Pet.class, new Filter("stored_tag", new TrimmedIn<>(List.of("waiting", "absent"))));
        final Filters filters = first.or(second);

        countCaptured(pets, Owner.class, filters);
        pets.loadAll(Owner.class, filters, 0);

        for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
            assertTrue(query.contains("trim(m0.`stored_tag`) IN $`pets_stored_tag_0` OR trim(m0.`stored_tag`) IN $`pets_stored_tag_1`"), query);
        }
        final Map<String, List<String>> expected = Map.of("pets_stored_tag_0", List.of("db-ready"), "pets_stored_tag_1", List.of("db-waiting", "db-absent"));
        assertEquals(expected, countParameters.getLast());
        assertEquals(expected, loadParameters.getLast());
        assertEquals(Map.of("pets_tag_0", List.of("ready")), first.parameters());
        assertNull(second.getPropertyConverter());
    }

    @Test
    public void customFunctionsConvertEachListOrArrayCandidateAsOneProperty() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter tags = new Filter("tags", new TrimmedIn<>(List.of(List.of("red", "blue"), List.of("green"))));
        final Filter photos = new Filter("photo", new TrimmedIn<>(List.of(new byte[] { 1, 2 }, new byte[] { 3 })));
        final Filters filters = tags.and(photos);

        countCaptured(pets, Pet.class, filters);
        pets.loadAll(Pet.class, filters, 0);

        final Map<String, List<String>> expected = Map.of("tags_0", List.of("red+blue", "green"), "photo_1", List.of("AQI=", "Aw=="));
        assertEquals(expected, countParameters.getLast());
        assertEquals(expected, loadParameters.getLast());
    }

    @Test
    public void convertedMembershipValuesKeepTheirOuterList() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();
        for (final List<String> input : List.of(List.<String> of(), List.of("ready"), List.of("ready", "waiting"))) {
            final List<String> expected = input.stream().map(value -> "db-" + value).toList();
            for (final Object values : List.of(input, input.toArray(String[]::new))) {
                for (final Filter filter : List.of(new Filter("tag", ComparisonOperator.IN, values), new Filter("tag", new ContainsAnyComparison(values)))) {
                    countCaptured(pets, Pet.class, List.of(filter));
                    assertEquals(Map.of("stored_tag_0", expected), countParameters.getLast());

                    nested("pets", Pet.class, filter);
                    countCaptured(pets, Owner.class, List.of(filter));
                    pets.loadAll(Owner.class, filter, 0);
                    assertEquals(Map.of("pets_stored_tag_0", expected), countParameters.getLast());
                    assertEquals(countParameters.getLast(), loadParameters.getLast());
                    assertTrue(countStatements.getLast().contains(" IN $`pets_stored_tag_0`"), countStatements::getLast);
                    assertNull(filter.getPropertyConverter());
                }
            }
        }
    }

    @Test
    public void mappedArrayAndCollectionEqualityUsesTheWholeProperty() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();
        final Map<String, Object> input = Map.of("photo", new byte[] { 1, 2 }, "tags", List.of("red", "blue"), "states",
                List.of(PetState.AVAILABLE, PetState.ADOPTED), "history", PetState.values());
        final Map<String, Object> expected = Map.of("photo", "AQI=", "tags", "red+blue", "states", List.of("AVAILABLE", "ADOPTED"), "history",
                List.of("AVAILABLE", "ADOPTED"));

        for (final Map.Entry<String, Object> entry : input.entrySet()) {
            final String name = entry.getKey();
            final Filter filter = new Filter(name, ComparisonOperator.EQUALS, entry.getValue());
            countCaptured(pets, Pet.class, List.of(filter));
            assertEquals(expected.get(name), graphValue(countParameters.getLast().get(name + "_0")), name);

            nested("pets", Pet.class, filter);
            countCaptured(pets, Owner.class, List.of(filter));
            pets.loadAll(Owner.class, filter, 0);
            assertEquals(expected.get(name), graphValue(countParameters.getLast().get("pets_" + name + "_0")), name);
            assertEquals(expected.get(name), graphValue(loadParameters.getLast().get("pets_" + name + "_0")), name);
            assertNull(filter.getPropertyConverter());
        }
    }

    private static Object graphValue(final Object value) {
        return value instanceof final Object[] array ? Arrays.asList(array) : value;
    }

    @Test
    public void convertedCandidatesDistinguishCollectionPropertiesFromScalarValues() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter candidates = nested("pets", Pet.class, new Filter("tags", ComparisonOperator.IN, List.of(List.of("a", "b"))));
        countCaptured(pets, Owner.class, List.of(candidates));
        assertEquals(Map.of("pets_tags_0", List.of("a+b")), countParameters.getLast());

        final Filter states = nested("pets", Pet.class, new Filter("states", new ContainsAnyComparison(List.of(PetState.ADOPTED))));
        countCaptured(pets, Owner.class, List.of(states));
        assertEquals(List.of("ADOPTED"), graphValue(countParameters.getLast().get("pets_states_0")));

        final Filter array = nested("pet", Pet.class, new Filter("history", new ContainsAnyComparison(new PetState[] { PetState.AVAILABLE })));
        countCaptured(pets, Adoption.class, List.of(array));
        assertEquals(List.of("AVAILABLE"), graphValue(countParameters.getLast().get("history_0")));
    }

    @Test
    public void distanceFiltersKeepSeparateCoordinatesAndThresholds() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter here = new Filter(new DistanceComparison(new DistanceFromPoint(1d, 2d, 3d)));
        final Filter there = new Filter(new DistanceComparison(ComparisonOperator.GREATER_THAN, new DistanceFromPoint(4d, 5d, 6d)));
        final Filters filters = here.and(there);
        countCaptured(pets, Pet.class, filters);
        pets.loadAll(Pet.class, filters, 0);

        for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
            assertTrue(query.contains("latitude: $lat, longitude: $lon})) < $distance AND"), query);
            assertTrue(query.contains("latitude: $d1_lat, longitude: $d1_lon})) > $d1_distance"), query);
        }
        final Map<String, Double> expected = Map.of("lat", 1d, "lon", 2d, "distance", 3d, "d1_lat", 4d, "d1_lon", 5d, "d1_distance", 6d);
        assertEquals(expected, countParameters.getLast());
        assertEquals(expected, loadParameters.getLast());

        // Reusing a filter on its own keeps OGM's original names.
        countCaptured(pets, Pet.class, List.of(there));
        assertEquals(Map.of("lat", 4d, "lon", 5d, "distance", 6d), countParameters.getLast());
        assertNull(there.getOwnerEntityType());
    }

    private List<Filter> customSessionFilters(final Iterable<Filter> input) {
        final SessionFactory factory = mock(SessionFactory.class);
        final Session session = mock(Session.class);
        when(factory.openSession()).thenReturn(session);
        final var metadata = petExecutor().sessionFactory().metaData();
        when(factory.metaData()).thenReturn(metadata);
        final List<Filter> copies = new ArrayList<>();
        when(session.count(eq(Pet.class), any())).thenAnswer(invocation -> {
            final Iterable<Filter> filters = invocation.getArgument(1);
            filters.forEach(copies::add);
            return 0L;
        });
        new Neo4jExecutor(factory).count(Pet.class, input);
        return copies;
    }

    @Test
    public void customSessionCanIgnoreCaseOnMappedPropertyCopies() {
        final List<Filter> originals = new ArrayList<>();
        final List<ComparisonOperator> operators = List.of(ComparisonOperator.EQUALS, ComparisonOperator.CONTAINING, ComparisonOperator.STARTING_WITH,
                ComparisonOperator.ENDING_WITH);
        for (final ComparisonOperator operator : operators) {
            originals.add(joined(BooleanOperator.AND, new Filter("tag", operator, "Rex")));
        }
        originals.add(joined(BooleanOperator.AND, new Filter("age", ComparisonOperator.GREATER_THAN, 1)));
        originals.add(joined(BooleanOperator.AND, new Filter(new DistanceComparison(new DistanceFromPoint(1d, 2d, 3d)))));

        final List<Filter> copies = customSessionFilters(originals);
        for (int i = 0; i < operators.size(); i++) {
            final Filter copy = copies.get(i);
            final Filter original = originals.get(i);
            final String unchanged = original.toCypher("p", true);
            final String key = "stored_tag_" + i;
            final Map<String, Object> parameters = copy.parameters();
            assertEquals(Map.of(key, "db-Rex"), parameters);
            assertSame(copy, copy.ignoreCase());
            assertEquals("WHERE toLower(p.`stored_tag`) " + operators.get(i).getValue() + " toLower($`" + key + "`)", copy.toCypher("p", true).strip());
            assertEquals(parameters, copy.parameters());
            assertEquals(unchanged, original.toCypher("p", true));
        }
        assertThrows(IllegalStateException.class, copies.get(operators.size())::ignoreCase);
        assertThrows(IllegalStateException.class, copies.getLast()::ignoreCase);
    }

    @Test
    public void mixedDistanceFiltersKeepQuotedNodeIdentifiersInCustomSessions() {
        final GeographicPoint2d point = new GeographicPoint2d(4, 5);
        final Filter nativePoint = new Filter("alternatePoint", NativeDistanceComparison.distanceComparisonFor(new DistanceFromNativePoint(point, 6)));
        final Filter geographic = new Filter(new DistanceComparison(new DistanceFromPoint(1d, 2d, 3d)));
        final Filter tag = new Filter("tag", ComparisonOperator.EQUALS, "available");
        final Filters mixed = geographic.and(nativePoint).and(tag).and(geographic).and(nativePoint);
        final List<Filter> copies = customSessionFilters(mixed);

        // A custom session can use a quoted Cypher identifier. Its '$' and '.point'
        // are literal text, even when a distance function uses the same names.
        final String node = "`site.point$lat`";
        assertEquals(5, copies.size());
        assertEquals(Map.of("lat", 1d, "lon", 2d, "distance", 3d), copies.get(0).parameters());
        assertEquals("AND point.distance($ogmPoint," + node + ".`$distanceValue`) < $distanceValue", copies.get(1).toCypher(node, false).strip());
        assertEquals(Map.of("stored_tag_2", "db-available"), copies.get(2).parameters());
        assertEquals("AND point.distance(point({latitude: " + node + ".latitude, longitude: " + node
                + ".longitude}),point({latitude: $d1_lat, longitude: $d1_lon})) < $d1_distance", copies.get(3).toCypher(node, false).strip());
        assertEquals(Map.of("d1_lat", 1d, "d1_lon", 2d, "d1_distance", 3d), copies.get(3).parameters());
        assertEquals("AND point.distance($d1_ogmPoint," + node + ".`$distanceValue`) < $d1_distanceValue", copies.get(4).toCypher(node, false).strip());
        assertEquals(Map.of("d1_ogmPoint", point, "d1_distanceValue", 6d), copies.get(4).parameters());
        assertEquals(Map.of("ogmPoint", point, "distanceValue", 6d), nativePoint.parameters());
        assertEquals("alternatePoint", nativePoint.getPropertyName());
    }

    @Test
    public void missingNativeDistancePropertyFailsBeforeDispatch() {
        final Neo4jExecutor pets = petExecutor();
        final NativeDistanceComparison nearby = NativeDistanceComparison.distanceComparisonFor(new DistanceFromNativePoint(new GeographicPoint2d(1, 2), 3));
        for (final Filter filter : List.of(new Filter(nearby), new Filter("", nearby))) {
            final IllegalArgumentException count = assertThrows(IllegalArgumentException.class, () -> pets.count(Pet.class, List.of(filter)));
            final IllegalArgumentException load = assertThrows(IllegalArgumentException.class, () -> pets.loadAll(Pet.class, filter, 0));
            assertTrue(count.getMessage().contains("property name"), count::getMessage);
            assertEquals(count.getMessage(), load.getMessage());
            assertNull(filter.getOwnerEntityType());
        }
        verifyNoInteractions(request);
    }

    @Test
    public void nativeDistanceFiltersDoNotRewriteTheStoredProperty() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();
        final GeographicPoint2d first = new GeographicPoint2d(1, 2);
        final GeographicPoint2d second = new GeographicPoint2d(4, 5);
        final Filter here = new Filter("point", NativeDistanceComparison.distanceComparisonFor(new DistanceFromNativePoint(first, 3)));
        final Filter there = new Filter("alternatePoint", NativeDistanceComparison.distanceComparisonFor(new DistanceFromNativePoint(second, 6)));
        final Filters filters = here.and(there);
        countCaptured(pets, Pet.class, filters);
        pets.loadAll(Pet.class, filters, 0);

        for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
            assertTrue(query.contains("point.distance($ogmPoint,n.`point`) < $distanceValue AND"), query);
            assertTrue(query.contains("point.distance($d1_ogmPoint,n.`$distanceValue`) < $d1_distanceValue"), query);
        }
        final Map<String, Object> expected = Map.of("ogmPoint", first, "distanceValue", 3d, "d1_ogmPoint", second, "d1_distanceValue", 6d);
        assertEquals(expected, countParameters.getLast());
        assertEquals(expected, loadParameters.getLast());
        assertEquals("alternatePoint", there.getPropertyName());
    }

    @Test
    public void convertedFiltersKeepEmbeddedBackticksInPropertyAndParameterNames() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter name = nested("pets", Pet.class, new Filter("nickname", ComparisonOperator.EQUALS, "rex").ignoreCase());
        final Filter labels = nested("pets", Pet.class, new Filter("labels", new ContainsAnyComparison(List.of("friendly", "sleepy"))));
        final Filters filters = name.and(labels);
        countCaptured(pets, Owner.class, filters);
        pets.loadAll(Owner.class, filters, 0);

        for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
            assertTrue(query.contains("toLower(m0.`pet``name`) = toLower($`pets_pet``name_0`)"), query);
            assertTrue(query.contains("IN $`pets_pet``labels_1` WHERE collectionFields in m0.`pet``labels`"), query);
        }
        final Map<String, Object> expected = Map.of("pets_pet`name_0", "db-rex", "pets_pet`labels_1", List.of("friendly", "sleepy"));
        assertEquals(expected, countParameters.getLast());
        assertEquals(expected, loadParameters.getLast());
    }

    @NodeEntity
    public static class CaseNames {
        @Id
        @GeneratedValue
        Long id;
        @Property(name = "item_lower")
        String item;
        @Property(name = "item_upper")
        String ITEM;
        @Property(name = "upc")
        @Convert(PetValueConverter.class)
        String code;
        @Property(name = "another")
        String UPC;
        @Relationship(type = "CHILD")
        List<CaseNames> children;
        @Relationship(type = "OTHER_CHILD")
        List<CaseNames> CHILDREN;
    }

    @Test
    public void exactFieldAndGraphNamesTakePrecedenceOverCaseInsensitiveMatching() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor target = new Neo4jExecutor(new SessionFactory(driver, CaseNames.class.getName()));
        final Filters filters = new Filters().add(new Filter("item", ComparisonOperator.EQUALS, "a"))
                .and(new Filter("ITEM", ComparisonOperator.EQUALS, "b"))
                .and(new Filter("upc", ComparisonOperator.EQUALS, "c"))
                .and(new Filter("UPC", ComparisonOperator.EQUALS, "d"));
        countCaptured(target, CaseNames.class, filters);
        target.loadAll(CaseNames.class, filters, 0);
        final Map<String, Object> expected = Map.of("item_lower_0", "a", "item_upper_1", "b", "upc_2", "db-c", "another_3", "d");
        assertEquals(expected, countParameters.getLast());
        assertEquals(expected, loadParameters.getLast());
    }

    @Test
    public void ambiguousCaseInsensitivePathsFailBeforeOgmCanBindTheWrongRelationship() {
        final Neo4jExecutor target = new Neo4jExecutor(new SessionFactory(driver, CaseNames.class.getName()));
        final Filter direct = nested("children", CaseNames.class, new Filter("item", ComparisonOperator.EQUALS, "a"));
        final Filter path = new Filter("item", ComparisonOperator.EQUALS, "b");
        path.setNestedPath(new Filter.NestedPathSegment("CHILDREN", CaseNames.class));
        assertThrows(UnsupportedOperationException.class, () -> target.count(CaseNames.class, List.of(direct)));
        assertThrows(UnsupportedOperationException.class, () -> target.loadAll(CaseNames.class, path, 0));
        assertThrows(IllegalArgumentException.class, () -> target.count(CaseNames.class, List.of(new Filter("Item", ComparisonOperator.EQUALS, "a"))));
        verifyNoInteractions(request);
    }

    @Test
    public void consecutiveLiteralBackticksInOrdinaryPropertiesAreNotPreEscapedNames() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter filter = new Filter("a``b", ComparisonOperator.EQUALS, "abc");
        countCaptured(pets, Pet.class, List.of(filter));
        pets.loadAll(Pet.class, filter, 0);
        for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
            assertTrue(query.contains("n.`a````b` = $`a````b_0`"), query);
        }
        assertEquals(Map.of("a``b_0", "abc"), countParameters.getLast());
        assertEquals(countParameters.getLast(), loadParameters.getLast());
    }

    @Test
    public void ambiguousIdentifierEscapesFailBeforeDispatch() {
        final Neo4jExecutor pets = petExecutor();
        for (final String name : List.of("pathWithEscape", "pet\\b", "pet\\f", "pet\\n", "pet\\r", "pet\\u0061", "pet\\`", "pet\\\\path")) {
            final Filter filter = new Filter(name, ComparisonOperator.EQUALS, "rex");
            assertThrows(UnsupportedOperationException.class, () -> pets.count(Pet.class, List.of(filter)), name);
            assertThrows(UnsupportedOperationException.class, () -> pets.loadAll(Pet.class, filter, 0), name);
            assertNull(filter.getOwnerEntityType());
        }
        verifyNoInteractions(request);
    }

    @Test
    public void ordinaryBackslashesAndUnicodeInMappedNamesReachCypherAndTheParameterMap() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter filter = nested("pets", Pet.class, new Filter("filePath", ComparisonOperator.EQUALS, "rex"));
        countCaptured(pets, Owner.class, List.of(filter));
        pets.loadAll(Owner.class, filter, 0);
        for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
            assertTrue(query.contains("m0.`票\\路径%🦋` = $`pets_票\\路径%🦋_0`"), query);
        }
        assertEquals(Map.of("pets_票\\路径%🦋_0", "rex"), countParameters.getLast());
        assertEquals(countParameters.getLast(), loadParameters.getLast());
    }

    @Test
    public void mappedPercentSignsAreLiteralInGraphNamesAndParameterNames() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter cost = nested("pets", Pet.class, new Filter("rate", ComparisonOperator.GREATER_THAN, 10));
        final Filters filters = cost.and(nested("pets", Pet.class, new Filter("rate%", ComparisonOperator.LESS_THAN, 20)));
        countCaptured(pets, Owner.class, filters);
        pets.loadAll(Owner.class, filters, 0);
        final Map<String, Integer> expected = Map.of("pets_rate%_0", 10, "pets_rate%_1", 20);
        assertEquals(expected, countParameters.getLast());
        assertEquals(expected, loadParameters.getLast());
        for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
            assertTrue(query.contains("m0.`rate%` > $`pets_rate%_0` AND m0.`rate%` < $`pets_rate%_1`"), query);
        }
        assertEquals("rate", cost.getPropertyName());
    }

    @Test
    public void mappedRootFiltersHonorTheExplicitOwnerAndConverter() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter owner = new Filter("tag", ComparisonOperator.EQUALS, "ready");
        owner.setOwnerEntityType(Pet.class);
        countCaptured(pets, Owner.class, List.of(owner));
        assertEquals(Map.of("stored_tag_0", "db-ready"), countParameters.getLast());
        assertEquals("tag", owner.getPropertyName());

        final Filter status = new Filter("status", ComparisonOperator.EQUALS, "ready");
        status.setPropertyConverter(new PetValueConverter() {
            @Override
            public String toGraphProperty(final String value) {
                return "user-" + value;
            }
        });
        countCaptured(pets, Pet.class, List.of(status));
        assertEquals(Map.of("status_0", "user-ready"), countParameters.getLast());
    }

    public enum PetState {
        AVAILABLE, ADOPTED
    }

    public static class TagConverter implements AttributeConverter<List<String>, String> {
        @Override
        public String toGraphProperty(final List<String> value) {
            return String.join("+", value);
        }

        @Override
        public List<String> toEntityAttribute(final String value) {
            return Arrays.asList(value.split("\\+"));
        }
    }

    @Test
    public void nestedPropertyNamesComeFromTheFilteredNodeForBothCountAndLoad() {
        captureCountQueries();
        captureRelationshipLoads();
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(invocation -> {
            loadStatements.add(invocation.<GraphModelRequest> getArgument(0).getStatement());
            throw new StopException("captured");
        });
        final Neo4jExecutor pets = petExecutor();

        for (final Class<?> root : List.of(Owner.class, Adoption.class)) {
            final String field = root == Owner.class ? "pets" : "pet";
            final int depth = root == Owner.class ? 0 : 1;
            final Filter direct = nested(field, Pet.class, new Filter("title", ComparisonOperator.EQUALS, "rex"));
            final Filter path = new Filter("title", ComparisonOperator.EQUALS, "rex");
            path.setNestedPath(new Filter.NestedPathSegment(field, Pet.class));
            final Filter deeper = new Filter("title", ComparisonOperator.EQUALS, "rex");
            deeper.setNestedPath(new Filter.NestedPathSegment(field, Pet.class), new Filter.NestedPathSegment("vet", Vet.class));

            for (final Filter filter : List.of(direct, path, deeper)) {
                countCaptured(pets, root, List.of(filter));
                assertThrows(StopException.class, () -> pets.loadAll(root, filter, depth));
                final String column = filter == deeper ? "vet_title" : "pet_title";
                for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
                    assertTrue(query.contains(".`" + column + "` = $"), query);
                }
                final String parameter = (filter == direct && root == Owner.class ? field + "_" : "") + column + "_0";
                assertEquals(Map.of(parameter, "rex"), countParameters.getLast());
                assertEquals("title", filter.getPropertyName());
                assertNull(filter.getOwnerEntityType());
            }
        }
    }

    @Test
    public void nestedPropertyConvertersSurviveRootFieldsWithTheSameName() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        for (final Class<?> root : List.of(Owner.class, Adoption.class)) {
            final String field = root == Owner.class ? "pets" : "pet";
            for (final String property : List.of("status", "tag", "stored_tag")) {
                final Filter filter = nested(field, Pet.class, new Filter(property, ComparisonOperator.EQUALS, "ready"));
                countCaptured(pets, root, List.of(filter));

                final String column = "status".equals(property) ? property : "stored_tag";
                final String parameter = (root == Owner.class ? field + "_" : "") + column + "_0";
                assertTrue(countStatements.getLast().contains(".`" + column + "` = $`" + parameter + "`"), countStatements::getLast);
                assertEquals(Map.of(parameter, "db-ready"), countParameters.getLast());
                assertNull(filter.getPropertyConverter());
            }
        }
    }

    @Test
    public void explicitNestedConvertersOverrideMappingsAndLeaveGraphOnlyFieldsAlone() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter tag = nested("pets", Pet.class, new Filter("tag", ComparisonOperator.EQUALS, "ready"));
        final PetValueConverter custom = new PetValueConverter() {
            @Override
            public String toGraphProperty(final String value) {
                return "user-" + value;
            }
        };
        tag.setPropertyConverter(custom);
        final Filter extra = nested("pets", Pet.class, new Filter("extra_field", ComparisonOperator.EQUALS, "extra"));
        countCaptured(pets, Owner.class, new Filters().add(tag).and(extra));

        assertEquals(Map.of("pets_stored_tag_0", "user-ready", "pets_extra_field_1", "extra"), countParameters.getFirst());
        assertSame(custom, tag.getPropertyConverter());
        assertEquals("tag", tag.getPropertyName());
        assertEquals("extra_field", extra.getPropertyName());
    }

    @Test
    public void allNestedStepsAreValidatedAgainstTheirOwnClassBeforeDispatch() {
        final Neo4jExecutor pets = petExecutor();
        final Filter missing = new Filter("title", ComparisonOperator.EQUALS, "test");
        missing.setNestedPath(new Filter.NestedPathSegment("pets", Pet.class), new Filter.NestedPathSegment("typo", Vet.class));
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> pets.loadAll(Owner.class, missing));
        assertTrue(failure.getMessage().contains("typo") && failure.getMessage().contains("Pet"), failure::getMessage);

        final Filter unknown = nested("typo", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        assertThrows(IllegalArgumentException.class, () -> pets.count(Owner.class, List.of(unknown)));
        final Filter broken = new Filter("age", ComparisonOperator.EQUALS, 3);
        broken.setNestedPath(new Filter.NestedPathSegment("pet", null), new Filter.NestedPathSegment("vet", Vet.class));
        assertThrows(IllegalArgumentException.class, () -> pets.count(Adoption.class, List.of(broken)));
        final Filter unmapped = nested("pet", String.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        assertThrows(IllegalArgumentException.class, () -> pets.loadAll(Adoption.class, unmapped));
        assertEquals("pets", missing.getNestedPath().getFirst().getPropertyName());
        assertNull(missing.getNestedPath().getFirst().getNestedEntityTypeLabel());
        verifyNoInteractions(request);
    }

    public static class PetValueConverter implements AttributeConverter<String, String> {
        @Override
        public String toGraphProperty(final String value) {
            return value == null ? null : "db-" + value;
        }

        @Override
        public String toEntityAttribute(final String value) {
            return value == null ? null : value.substring(3);
        }
    }

    @Test
    public void explicitFilterOwnerSuppliesTheEndpointMetadataForCountsAndLoads() {
        captureCountQueries();
        captureRelationshipLoads();
        final String prefix = Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$";
        final Neo4jExecutor pets = new Neo4jExecutor(
                new SessionFactory(driver, prefix + "Owner", prefix + "Pet", prefix + "Vet", prefix + "Adoption", prefix + "MixedAdoption"));

        // OGM looks up the field on the explicit owner. Only MixedAdoption declares referrer.
        final Filter owner = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Filter referrer = nested("referrer", Vet.class, new Filter("age", ComparisonOperator.EQUALS, 50));
        final Filter pet = nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        for (final Filter filter : List.of(owner, referrer, pet)) {
            filter.setOwnerEntityType(MixedAdoption.class);
        }

        final Filters start = new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1)).and(owner).and(referrer);
        countCaptured(pets, Adoption.class, start);
        assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, start, 1));
        countCaptured(pets, Adoption.class, List.of(pet));
        assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, pet, 1));

        for (final String query : List.of(countStatements.getFirst(), loadStatements.getFirst())) {
            assertTrue(query.contains("WHERE ( n.`name` = $`owner_name_1` AND n.`age` = $`referrer_age_2` ) AND r0.`years` > $`years_0`"), query);
        }
        for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
            assertTrue(query.contains("$Pet`) WHERE n.`name` = $`name_0` WITH n MATCH (n)<-[r0:`ADOPTED`]-(m)"), query);
        }
        assertEquals(Map.of("years_0", 1, "owner_name_1", "bob", "referrer_age_2", 50), countParameters.getFirst());
        assertEquals(Map.of("name_0", "rex"), countParameters.getLast());
        assertEquals(MixedAdoption.class, owner.getOwnerEntityType());
        assertEquals(BooleanOperator.AND, owner.getBooleanOperator());
        assertNull(pet.getNestedPath());
    }

    @Test
    public void invalidRelationshipEndpointsFailBeforeSendingAQuery() {
        final Neo4jExecutor pets = petExecutor();
        final Filter unknown = nested("unknown", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        final Filter foreign = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        foreign.setOwnerEntityType(String.class);
        final Filters filters = new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1)).and(unknown);
        assertTrue(assertThrows(IllegalArgumentException.class, () -> pets.count(Adoption.class, filters)).getMessage().contains("unknown"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> pets.loadAll(Adoption.class, unknown, 1)).getMessage().contains("unknown"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> pets.loadAll(Adoption.class, foreign, 1)).getMessage().contains("java.lang.String"));

        final Filter missingType = nested("owner", null, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        assertThrows(IllegalArgumentException.class, () -> pets.count(Adoption.class, List.of(missingType)));

        final Filter path = vetAge();
        path.setNestedPropertyName("pet");
        path.setNestedPropertyType(Pet.class);
        assertThrows(IllegalArgumentException.class, () -> pets.count(Adoption.class, List.of(path)));
        assertThrows(IllegalArgumentException.class, () -> pets.loadAll(Adoption.class, path));
        verifyNoInteractions(request);
    }

    @Test
    public void relationshipFiltersMatchTheStoredDirectionRegardlessOfWhichEndpointComesFirst() {
        captureRelationshipLoads();
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        final Filter pet = nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        final Filter owner = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Filters endFirst = new Filters().add(pet).and(owner);

        countCaptured(pets, Adoption.class, List.of(pet));
        countCaptured(pets, Adoption.class, endFirst);
        countCaptured(pets, Adoption.class, new Filters().add(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))
                .and(nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"))));
        assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, pet, 1));
        assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, endFirst, 1));

        // An incoming match is correct only when n has already been bound to the end node.
        for (final String query : List.of(countStatements.get(0), loadStatements.get(0))) {
            assertTrue(query.contains("$Pet`) WHERE n.`name` = $`name_0`") && query.contains("WITH n MATCH (n)<-[r0:`ADOPTED`]-(m)"), query);
        }
        for (final String query : List.of(countStatements.get(1), countStatements.get(2), loadStatements.get(1))) {
            assertTrue(query.contains("$Owner`)-[r0:`ADOPTED`]->(m:") && query.contains("$Pet`) WHERE"), query);
        }
        assertEquals(Map.of("name_0", "rex"), countParameters.get(0));
        assertEquals(Map.of("owner_name_0", "bob", "pet_name_1", "rex"), countParameters.get(1));
        assertEquals(countParameters.get(1), countParameters.get(2));
        assertSame(pet, endFirst.iterator().next());
        assertEquals("pet", pet.getNestedPropertyName());
        assertNull(pet.getNestedPath());
        assertEquals(BooleanOperator.AND, owner.getBooleanOperator());
        assertNull(owner.getOwnerEntityType());
    }

    @Test
    public void reversedOrBetweenTwoEndpointsKeepsTheOperatorAndTheValues() {
        captureCountQueries();
        captureRelationshipLoads();
        final String prefix = Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$";
        final Neo4jExecutor knows = new Neo4jExecutor(new SessionFactory(driver, prefix + "KnowsPerson", prefix + "Knows"));
        final Filter to = nested("to", KnowsPerson.class, new Filter("name", ComparisonOperator.EQUALS, "ann"));
        final Filter from = nested("from", KnowsPerson.class, new Filter("name", ComparisonOperator.EQUALS, "ben"));
        final Filters either = new Filters().add(to).or(from);

        countCaptured(knows, Knows.class, either);
        assertThrows(StopException.class, () -> knows.loadAll(Knows.class, either, 1));
        for (final String query : List.of(countStatements.getFirst(), loadStatements.getFirst())) {
            assertTrue(query.contains("-[r0:`KNOWS`]->(m:") && query.contains("WHERE ( n.`name` = $`from_name_0` OR m.`name` = $`to_name_1` )"), query);
        }
        assertEquals(Map.of("from_name_0", "ben", "to_name_1", "ann"), countParameters.getFirst());
        assertSame(to, either.iterator().next());
        assertEquals(BooleanOperator.NONE, to.getBooleanOperator());
        assertEquals(BooleanOperator.OR, from.getBooleanOperator());
        assertNull(from.getOwnerEntityType());

        // OGM tests for unsupported OR across different labels after normalizing the order.
        final Filters differentLabels = new Filters().add(nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex")))
                .or(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")));
        assertThrows(UnsupportedOperationException.class, () -> petExecutor().count(Adoption.class, differentLabels));
    }

    @Test
    public void endpointAlternativesKeepEachConjunctionTogether() {
        captureCountQueries();
        captureRelationshipLoads();
        final String prefix = Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$";
        final Neo4jExecutor knows = new Neo4jExecutor(new SessionFactory(driver, prefix + "KnowsPerson", prefix + "Knows"));

        for (final boolean paths : List.of(false, true)) {
            final Filter toA = personName("to", "a", paths);
            final Filter fromB = personName("from", "b", !paths);
            final Filter fromC = personName("from", "c", paths);
            final Filter toD = personName("to", "d", !paths);

            // Reordering individual filters here would change which two predicates are joined by AND.
            final Filters alternatives = new Filters().add(toA).or(fromB).and(toD).or(fromC);
            countCaptured(knows, Knows.class, alternatives);
            assertThrows(StopException.class, () -> knows.loadAll(Knows.class, alternatives, 1));

            for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
                assertTrue(
                        query.contains("-[r0:`KNOWS`]->(m:") && query.contains(
                                "WHERE ( n.`name` = $`from_name_0` OR n.`name` = $`from_name_1`" + " AND m.`name` = $`to_name_2` OR m.`name` = $`to_name_3` )"),
                        query);
            }
            assertEquals(Map.of("from_name_0", "c", "from_name_1", "b", "to_name_2", "d", "to_name_3", "a"), countParameters.getLast());
            assertSame(toA, alternatives.iterator().next());
            assertEquals(paths, toA.isDeepNested());
            assertEquals(BooleanOperator.OR, fromB.getBooleanOperator());
            assertEquals(BooleanOperator.AND, toD.getBooleanOperator());
            assertNull(fromC.getOwnerEntityType());
        }
    }

    @Test
    public void endpointDisjunctionsWorkInEitherOrderAndWithRepeatedEndpoints() {
        captureCountQueries();
        final String prefix = Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$";
        final Neo4jExecutor knows = new Neo4jExecutor(new SessionFactory(driver, prefix + "KnowsPerson", prefix + "Knows"));

        final Filters either = new Filters().add(personName("to", "a", true)).or(personName("to", "b", false));
        countCaptured(knows, Knows.class, either);
        assertTrue(countStatements.getLast().contains("WHERE n.`name` = $`name_0` OR n.`name` = $`name_1` WITH n MATCH (n)<-[r0:`KNOWS`]-(m)"),
                countStatements::getLast);
        assertEquals(Map.of("name_0", "a", "name_1", "b"), countParameters.getLast());

        final Filters reversed = new Filters().add(personName("to", "a", false)).or(personName("from", "b", false)).or(personName("from", "c", false));
        countCaptured(knows, Knows.class, reversed);
        assertTrue(countStatements.getLast().contains("WHERE ( n.`name` = $`from_name_0` OR n.`name` = $`from_name_1` OR m.`name` = $`to_name_2` )"),
                countStatements::getLast);
        assertEquals(Map.of("from_name_0", "b", "from_name_1", "c", "to_name_2", "a"), countParameters.getLast());

        final Filters implicit = new Filters(personName("to", "a", true), personName("from", "b", false)).or(personName("from", "c", false));
        countCaptured(knows, Knows.class, implicit);
        assertTrue(countStatements.getLast().contains("WHERE ( n.`name` = $`from_name_0` OR n.`name` = $`from_name_1` AND m.`name` = $`to_name_2` )"),
                countStatements::getLast);
        assertEquals(Map.of("from_name_0", "c", "from_name_1", "b", "to_name_2", "a"), countParameters.getLast());
    }

    @Test
    public void unsupportedRelationshipDisjunctionsFailBeforeDispatch() {
        final String prefix = Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$";
        final Neo4jExecutor knows = new Neo4jExecutor(new SessionFactory(driver, prefix + "KnowsPerson", prefix + "Knows"));

        // A single WHERE with all start-node predicates before all end-node predicates cannot express both pairs.
        final Filters pairs = new Filters().add(personName("from", "a", false))
                .and(personName("to", "b", false))
                .or(personName("from", "c", false))
                .and(personName("to", "d", false));
        assertThrows(UnsupportedOperationException.class, () -> knows.count(Knows.class, pairs));
        assertThrows(UnsupportedOperationException.class, () -> knows.loadAll(Knows.class, pairs));

        final Filters missing = new Filters(personName("to", "a", false), personName("to", "b", false)).or(personName("from", "c", false));
        assertThrows(MissingOperatorException.class, () -> knows.count(Knows.class, missing));

        final Filters mixed = new Filters().add(personName("from", "a", false)).or(new Filter("since", ComparisonOperator.GREATER_THAN, 2));
        assertThrows(UnsupportedOperationException.class, () -> knows.count(Knows.class, mixed));

        final Filters interleaved = new Filters().add(personName("to", "a", false))
                .and(new Filter("since", ComparisonOperator.GREATER_THAN, 2))
                .or(personName("from", "b", false));
        assertThrows(UnsupportedOperationException.class, () -> knows.count(Knows.class, interleaved));

        final Filters path = new Filters().add(vetAge()).or(nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex")));
        assertThrows(UnsupportedOperationException.class, () -> petExecutor().count(Adoption.class, path));
        verifyNoInteractions(request);
    }

    private static Filter personName(final String endpoint, final String name, final boolean path) {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, name);
        if (path) {
            filter.setNestedPath(new Filter.NestedPathSegment(endpoint, KnowsPerson.class));
            return filter;
        }

        return nested(endpoint, KnowsPerson.class, filter);
    }

    @Test
    public void endNodeAndItsDeeperPathUseTheSameAliasInEitherOrder() {
        captureCountQueries();
        captureRelationshipLoads();
        final Neo4jExecutor pets = petExecutor();

        for (final boolean pathFirst : List.of(false, true)) {
            final Filter pet = nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
            final Filter vet = vetAge();
            final Filters filters = pathFirst ? new Filters().add(vet).and(pet) : new Filters().add(pet).and(vet);
            countCaptured(pets, Adoption.class, filters);
            assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, filters, 1));

            for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
                assertTrue(query.contains("$Pet`) WHERE n.`name` = ") && query.contains("MATCH (n)-[:`TREATED_BY`]->(m0)")
                        && query.contains("WITH DISTINCT n MATCH (n)<-[r0:`ADOPTED`]-(m)"), query);
            }
            assertEquals(Map.of(pathFirst ? "name_1" : "name_0", "rex", pathFirst ? "age_0" : "age_1", 3), countParameters.getLast());
            assertNull(pet.getNestedPath());
            assertEquals("pet", pet.getNestedPropertyName());
            assertEquals(2, vet.getNestedPath().size());
            assertNull(vet.getNestedPath().getFirst().getNestedEntityTypeLabel());
        }
    }

    @Test
    public void aDirectEndpointAndAnExplicitPathKeepTheirImplicitConjunction() {
        captureCountQueries();
        captureRelationshipLoads();
        final Neo4jExecutor pets = petExecutor();
        for (final boolean pathFirst : List.of(false, true)) {
            final Filter pet = nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
            final Filter vet = vetAge();
            final Filter owner = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "sara"));
            final Filter age = new Filter("age", ComparisonOperator.GREATER_THAN, 21);
            age.setNestedPath(new Filter.NestedPathSegment("owner", Owner.class));
            // Each of these filters leads a different OGM group, so none requires an operator.
            final Filters filters = pathFirst ? new Filters(vet, age, pet, owner) : new Filters(pet, owner, vet, age);
            countCaptured(pets, Adoption.class, filters);
            assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, filters, 1));

            for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
                assertTrue(query.contains("$Owner`) WHERE") && query.contains("n.`age` > ") && query.contains("n.`name` = "), query);
                assertTrue(query.contains("$Pet`) WHERE m.`name` = ") && query.contains("MATCH (m)-[:`TREATED_BY`]->(m0)"), query);
                assertTrue(query.contains("MATCH (n)-[r0:`ADOPTED`]->(m)"), query);
            }
            assertEquals(4, countParameters.getLast().size());
            filters.forEach(filter -> assertEquals(BooleanOperator.NONE, filter.getBooleanOperator()));

            // The second filter in the same group still needs its own operator.
            final Filter another = nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "max"));
            assertThrows(MissingOperatorException.class, () -> pets.count(Adoption.class, new Filters(vet, pet, another)));
            assertThrows(MissingOperatorException.class, () -> pets.count(Adoption.class, new Filters(pet, vet, vetAge())));
        }
    }

    @Test
    public void anEndNodePathDoesNotRebindTheOwnerPredicateToThePet() {
        captureCountQueries();
        captureRelationshipLoads();
        final Neo4jExecutor pets = petExecutor();
        for (final boolean pathFirst : List.of(false, true)) {
            final Filter owner = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "sara"));
            final Filter vet = vetAge();
            final Filters filters = pathFirst ? new Filters().add(vet).and(owner) : new Filters().add(owner).and(vet);
            countCaptured(pets, Adoption.class, filters);
            assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, filters, 1));

            for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
                assertTrue(query.contains("$Owner`) WHERE n.`name` = ") && query.contains("MATCH (m)-[:`TREATED_BY`]->(m0)")
                        && query.contains("MATCH (n)-[r0:`ADOPTED`]->(m)"), query);
            }
            assertEquals(Map.of("name_0", "sara", "age_1", 3), countParameters.getLast());
            assertNull(owner.getNestedPath());
            assertNull(owner.getOwnerEntityType());
            assertEquals(2, vet.getNestedPath().size());
        }
    }

    private static Filter vetAge() {
        final Filter vet = new Filter("age", ComparisonOperator.EQUALS, 3);
        vet.setNestedPath(new Filter.NestedPathSegment("pet", Pet.class), new Filter.NestedPathSegment("vet", Vet.class));
        return vet;
    }

    private void captureRelationshipLoads() {
        when(request.execute(any(GraphRowListModelRequest.class))).thenAnswer(invocation -> {
            loadStatements.add(invocation.<GraphRowListModelRequest> getArgument(0).getStatement());
            throw new StopException("captured");
        });
    }

    @Test
    public void testDeletePrimitiveArrayThrowsClassCastExceptionBeforeAnyQuery() {
        final Neo4jExecutor executor = nativeExecutor();
        assertAll(() -> assertThrows(ClassCastException.class, () -> executor.delete(new long[] { 1L, 2L })), () -> verifyNoInteractions(request));
    }

    // ---- 2026-12-20 deep review fixes (F2, F4, F5, F6) and guards (F1, F3) ----

    @Test
    public void conflictingEndpointLabelsWithMultiHopOrOneStepPathsOnSameEndpointFailBeforeDispatch() {
        final Neo4jExecutor mixed = new Neo4jExecutor(
                new SessionFactory(driver, Owner.class.getName(), Pet.class.getName(), Vet.class.getName(), MixedAdoption.class.getName()));

        final Supplier<Filter> ownerPets = () -> {
            final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "rex");
            filter.setNestedPath(new Filter.NestedPathSegment("owner", Owner.class), new Filter.NestedPathSegment("pets", Pet.class));
            return filter;
        };
        final Supplier<Filter> ownerPath = () -> {
            final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "bob");
            filter.setNestedPath(new Filter.NestedPathSegment("owner", Owner.class));
            return filter;
        };
        final Supplier<Filter> ownerDirect = () -> nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Supplier<Filter> referrerDirect = () -> nested("referrer", Vet.class, new Filter("age", ComparisonOperator.EQUALS, 50));
        final Supplier<Filter> referrerPath = () -> {
            final Filter filter = new Filter("age", ComparisonOperator.EQUALS, 50);
            filter.setNestedPath(new Filter.NestedPathSegment("referrer", Vet.class));
            return filter;
        };

        final List<Filters> conflicting = List.of(
                // 2-hop start path (endpointLabel=Owner) + direct start filter (endpointLabel=Vet)
                new Filters().add(ownerPets.get()).and(referrerDirect.get()),
                // 2-hop start path (endpointLabel=Owner) + 1-step start path (endpointLabel=Vet)
                new Filters().add(ownerPets.get()).and(referrerPath.get()),
                // direct start filter (Owner) + 1-step start path (Vet) before makeDirect demotion
                new Filters().add(ownerDirect.get()).and(referrerPath.get()),
                // two 1-step start paths with different labels (Owner vs Vet) before makeDirect demotion
                new Filters().add(ownerPath.get()).and(referrerPath.get()));

        for (final Filters filters : conflicting) {
            assertThrows(UnsupportedOperationException.class, () -> mixed.count(MixedAdoption.class, filters));
            assertThrows(UnsupportedOperationException.class, () -> mixed.loadAll(MixedAdoption.class, filters, 1));
        }
        verifyNoInteractions(request);

        // Positive case: 2-hop start path and direct start filter sharing the same endpoint label (Owner) succeed.
        captureCountQueries();
        captureRelationshipLoads();
        final Filters sameEndpoint = new Filters().add(ownerPets.get()).and(ownerDirect.get());
        countCaptured(mixed, MixedAdoption.class, sameEndpoint);
        assertThrows(StopException.class, () -> mixed.loadAll(MixedAdoption.class, sameEndpoint, 1));
        for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
            assertTrue(query.contains("$Owner`) WHERE n.`name` = $`name_1`") && query.contains("MATCH (n)-[:`OWNS`]->(m0)")
                    && query.contains("MATCH (n)-[r0:`MIXED`]->(m)"), query);
        }
        assertEquals(Map.of("name_0", "rex", "name_1", "bob"), countParameters.getLast());
    }

    @Test
    public void nullBooleanOperatorInEndpointDisjunctionThrowsMissingOperatorException() {
        final String prefix = Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$";
        final Neo4jExecutor knows = new Neo4jExecutor(new SessionFactory(driver, prefix + "KnowsPerson", prefix + "Knows"));

        // Same endpoint group with null operator followed by OR
        final Filter nullInSameGroup = personName("from", "b", false);
        nullInSameGroup.setBooleanOperator(null);
        final Filters sameGroup = new Filters().add(personName("from", "a", false));
        sameGroup.add(nullInSameGroup);
        sameGroup.or(personName("from", "c", false));
        assertThrows(MissingOperatorException.class, () -> knows.count(Knows.class, sameGroup));
        assertThrows(MissingOperatorException.class, () -> knows.loadAll(Knows.class, sameGroup, 1));

        // Second endpoint group with null operator followed by OR
        final Filter nullInOtherGroup = personName("from", "b", false);
        nullInOtherGroup.setBooleanOperator(null);
        final Filters otherGroup = new Filters().add(personName("to", "a", false));
        otherGroup.add(nullInOtherGroup);
        otherGroup.or(personName("from", "c", false));
        assertThrows(MissingOperatorException.class, () -> knows.count(Knows.class, otherGroup));
        assertThrows(MissingOperatorException.class, () -> knows.loadAll(Knows.class, otherGroup, 1));

        verifyNoInteractions(request);
    }

    @Test
    public void nullCandidatesAndContainsAnyPreserveNullForConvertedProperties() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();

        // Negated IN null on a converted scalar property must keep null (not []), preserving Cypher 3-valued logic.
        final Filter negatedInNull = new Filter("status", new PropertyComparison(ComparisonOperator.IN, null));
        negatedInNull.setNegated(true);
        countCaptured(pets, Pet.class, List.of(negatedInNull));
        pets.loadAll(Pet.class, negatedInNull, 0);
        for (final Map<String, Object> params : List.of(countParameters.getLast(), loadParameters.getLast())) {
            assertEquals(1, params.size());
            assertTrue(params.containsKey("status_0"), params::toString);
            assertNull(params.get("status_0"));
        }

        // ContainsAnyComparison(null) on a converted scalar property also preserves null.
        final Filter scalarContainsNull = new Filter("tag", new ContainsAnyComparison(null));
        countCaptured(pets, Pet.class, List.of(scalarContainsNull));
        pets.loadAll(Pet.class, scalarContainsNull, 0);
        for (final Map<String, Object> params : List.of(countParameters.getLast(), loadParameters.getLast())) {
            assertEquals(1, params.size());
            assertTrue(params.containsKey("stored_tag_0"), params::toString);
            assertNull(params.get("stored_tag_0"));
        }

        // ContainsAnyComparison(null) on converted collection/array properties returns null instead of throwing IAE.
        for (final String property : List.of("states", "history")) {
            final Filter collectionContainsNull = new Filter(property, new ContainsAnyComparison(null));
            countCaptured(pets, Pet.class, List.of(collectionContainsNull));
            pets.loadAll(Pet.class, collectionContainsNull, 0);
            final String key = property + "_0";
            for (final Map<String, Object> params : List.of(countParameters.getLast(), loadParameters.getLast())) {
                assertEquals(1, params.size());
                assertTrue(params.containsKey(key), params::toString);
                assertNull(params.get(key));
            }
        }

        // Single-pass iterable input (non-Collection, non-array) for IN on a converted property still converts every element.
        final Iterable<String> singleUse = () -> List.of("ready", "waiting").iterator();
        final Filter iterableIn = new Filter("status", ComparisonOperator.IN, singleUse);
        countCaptured(pets, Pet.class, List.of(iterableIn));
        assertEquals(Map.of("status_0", List.of("db-ready", "db-waiting")), countParameters.getLast());
    }

    @Test
    public void pathNormalizationAndEndpointConversionsPreserveSegmentMetadata() {
        final SessionFactory factory = mock(SessionFactory.class);
        final Session session = mock(Session.class);
        final var petMetaData = petExecutor().sessionFactory().metaData();
        when(factory.openSession()).thenReturn(session);
        when(factory.metaData()).thenReturn(petMetaData);
        final List<Filter> capturedCount = new ArrayList<>();
        when(session.count(any(), any())).thenAnswer(invocation -> {
            final Iterable<Filter> passed = invocation.getArgument(1);
            capturedCount.clear();
            passed.forEach(capturedCount::add);
            return 0L;
        });
        final List<Filter> capturedLoad = new ArrayList<>();
        when(session.loadAll(eq(Adoption.class), any(Filter.class))).thenAnswer(invocation -> {
            capturedLoad.clear();
            capturedLoad.add(invocation.getArgument(1));
            return List.of();
        });
        final Neo4jExecutor customExecutor = new Neo4jExecutor(factory);

        // 1) Case normalization in MappedFilter.resolve preserves segment metadata.
        final Filter.NestedPathSegment petsSeg = new Filter.NestedPathSegment("PETS", Pet.class);
        petsSeg.setRelationshipType("CUSTOM_OWNS");
        petsSeg.setRelationshipDirection(Relationship.Direction.OUTGOING);
        petsSeg.setNestedEntityTypeLabel("CustomPet");
        final Filter.NestedPathSegment vetSeg = new Filter.NestedPathSegment("VET", Vet.class);
        vetSeg.setRelationshipType("CUSTOM_VET");
        vetSeg.setRelationshipDirection(Relationship.Direction.OUTGOING);
        vetSeg.setNestedEntityTypeLabel("CustomVet");
        final Filter deep = new Filter("age", ComparisonOperator.EQUALS, 5);
        deep.setNestedPath(petsSeg, vetSeg);

        customExecutor.count(Owner.class, List.of(deep));
        assertEquals(1, capturedCount.size());
        final List<Filter.NestedPathSegment> normalized = capturedCount.getFirst().getNestedPath();
        assertAll(() -> assertEquals(2, normalized.size()), () -> assertEquals("pets", normalized.get(0).getPropertyName()),
                () -> assertEquals("CUSTOM_OWNS", normalized.get(0).getRelationshipType()),
                () -> assertEquals(Relationship.Direction.OUTGOING, normalized.get(0).getRelationshipDirection()),
                () -> assertEquals("CustomPet", normalized.get(0).getNestedEntityTypeLabel()), () -> assertEquals("vet", normalized.get(1).getPropertyName()),
                () -> assertEquals("CUSTOM_VET", normalized.get(1).getRelationshipType()),
                () -> assertEquals(Relationship.Direction.OUTGOING, normalized.get(1).getRelationshipDirection()),
                () -> assertEquals("CustomVet", normalized.get(1).getNestedEntityTypeLabel()));

        // 2) makeDirect preserves relationshipType, relationshipDirection, and nestedEntityTypeLabel from the 1-step segment.
        final Filter direct = nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        final Filter.NestedPathSegment oneStepSeg = new Filter.NestedPathSegment("PETS", Pet.class);
        oneStepSeg.setRelationshipType("CUSTOM_OWNS");
        oneStepSeg.setRelationshipDirection(Relationship.Direction.OUTGOING);
        oneStepSeg.setNestedEntityTypeLabel("CustomPet");
        final Filter oneStep = new Filter("age", ComparisonOperator.EQUALS, 2);
        oneStep.setNestedPath(oneStepSeg);

        customExecutor.count(Owner.class, direct.and(oneStep));
        assertEquals(2, capturedCount.size());
        final Filter demoted = capturedCount.get(1);
        assertAll(() -> assertTrue(demoted.isNested()), () -> assertFalse(demoted.isDeepNested()), () -> assertEquals("pets", demoted.getNestedPropertyName()),
                () -> assertEquals(Pet.class, demoted.getNestedPropertyType()), () -> assertEquals("CUSTOM_OWNS", demoted.getRelationshipType()),
                () -> assertEquals(Relationship.Direction.OUTGOING, demoted.getRelationshipDirection()),
                () -> assertEquals("CustomPet", demoted.getNestedEntityTypeLabel()));

        // 3) bindEndpoint copies relationship metadata onto the new NestedPathSegment and clears the moved fields on the Filter.
        final Filter endDirect = nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        endDirect.setRelationshipType("ADOPTED");
        endDirect.setRelationshipDirection(Relationship.Direction.INCOMING);
        endDirect.setNestedEntityTypeLabel("CustomPet");

        customExecutor.loadAll(Adoption.class, endDirect);
        customExecutor.count(Adoption.class, List.of(endDirect));
        for (final Filter bound : List.of(capturedLoad.getFirst(), capturedCount.getFirst())) {
            assertAll(() -> assertFalse(bound.isNested()), () -> assertTrue(bound.isDeepNested()), () -> assertNull(bound.getNestedPropertyName()),
                    () -> assertNull(bound.getNestedPropertyType()), () -> assertNull(bound.getRelationshipType()),
                    () -> assertNull(bound.getRelationshipDirection()), () -> assertNull(bound.getNestedEntityTypeLabel()),
                    () -> assertFalse(bound.isNestedRelationshipEntity()), () -> assertEquals(1, bound.getNestedPath().size()),
                    () -> assertEquals("pet", bound.getNestedPath().getFirst().getPropertyName()),
                    () -> assertEquals(Pet.class, bound.getNestedPath().getFirst().getPropertyType()),
                    () -> assertEquals("ADOPTED", bound.getNestedPath().getFirst().getRelationshipType()),
                    () -> assertEquals(Relationship.Direction.INCOMING, bound.getNestedPath().getFirst().getRelationshipDirection()),
                    () -> assertEquals("CustomPet", bound.getNestedPath().getFirst().getNestedEntityTypeLabel()),
                    () -> assertFalse(bound.getNestedPath().getFirst().isNestedRelationshipEntity()));
        }
        // Original filter stays untouched.
        assertEquals("pet", endDirect.getNestedPropertyName());
        assertEquals("ADOPTED", endDirect.getRelationshipType());
        assertNull(endDirect.getNestedPath());
    }

    @Test
    public void relationshipStartDeepPathFollowedByDirectStartFilterRendersValidCypherAndNodeMissingOperatorFails() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        // Guard for F1: relationship property + 2-hop start path + direct start filter all go through NodeQueryBuilder,
        // where the first 1-hop filter after a 2-hop filter keeps AND and still emits a valid WHERE clause.
        final Filter ownerPets = new Filter("name", ComparisonOperator.EQUALS, "rex");
        ownerPets.setNestedPath(new Filter.NestedPathSegment("owner", Owner.class), new Filter.NestedPathSegment("pets", Pet.class));
        final Filter ownerDirect = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Filters filters = new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1)).and(ownerPets).and(ownerDirect);
        countCaptured(pets, Adoption.class, filters);
        final String query = countStatements.getLast();
        assertTrue(query.contains("$Owner`) WHERE n.`name` = $`name_2`") && query.contains("MATCH (n)-[:`OWNS`]->(m0)")
                && query.contains("WHERE r0.`years` > $`years_0`"), query);

        // Guard for F3: node queries require an operator on every filter after the first, even when mixing direct and 1-step path.
        final Filter directPet = nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        final Filter oneStepPet = new Filter("age", ComparisonOperator.EQUALS, 2);
        oneStepPet.setNestedPath(new Filter.NestedPathSegment("pets", Pet.class));
        assertThrows(MissingOperatorException.class, () -> pets.count(Owner.class, new Filters(directPet, oneStepPet)));
        assertThrows(MissingOperatorException.class, () -> pets.count(Owner.class, new Filters(oneStepPet, directPet)));
    }
}
