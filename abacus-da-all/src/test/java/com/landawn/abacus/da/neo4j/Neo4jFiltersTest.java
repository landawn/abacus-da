package com.landawn.abacus.da.neo4j;

import static com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.joined;
import static com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.labelOf;
import static com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.mockDriver;
import static com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.nested;
import static com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.responseOf;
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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.InputStream;
import java.util.AbstractCollection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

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
import org.neo4j.ogm.exception.core.MissingOperatorException;
import org.neo4j.ogm.metadata.ClassInfo;
import org.neo4j.ogm.metadata.FieldInfo;
import org.neo4j.ogm.metadata.MetaData;
import org.neo4j.ogm.metadata.ObjectAnnotations;
import org.neo4j.ogm.request.GraphModelRequest;
import org.neo4j.ogm.request.GraphRowListModelRequest;
import org.neo4j.ogm.request.Request;
import org.neo4j.ogm.request.RestModelRequest;
import org.neo4j.ogm.session.Session;
import org.neo4j.ogm.session.SessionFactory;
import org.neo4j.ogm.typeconversion.AttributeConverter;
import org.neo4j.ogm.types.spatial.GeographicPoint2d;

import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.Adoption;
import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.NativeIdNode;
import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.Owner;
import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.Pet;
import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.PetState;
import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.PetValueConverter;
import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.StopException;
import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.Vet;

/**
 * Unit tests for {@link Neo4jFilters} and {@link MappedFilter}, exercised through
 * {@link Neo4jExecutor} against a real Neo4j-OGM {@link SessionFactory} with a mocked
 * {@link Driver}: filter copying and single-use iterables, node and relationship filter
 * normalization, endpoint label and narrowed-endpoint validation, distance parameter
 * indexing, path/property/converter resolution, escaping, and {@code ignoreCase}.
 */
public class Neo4jFiltersTest {

    private static final String OWNER_LABEL = "`" + labelOf(Owner.class) + "`";
    private static final String PET_LABEL = "`" + labelOf(Pet.class) + "`";
    private static final String VET_LABEL = "`" + labelOf(Vet.class) + "`";

    private Driver driver;
    private Request request;
    private final List<String> countStatements = new ArrayList<>();
    private final List<Map<String, Object>> countParameters = new ArrayList<>();
    private final List<String> loadStatements = new ArrayList<>();
    private final List<Map<String, Object>> loadParameters = new ArrayList<>();

    @BeforeEach
    public void setUp() {
        driver = mockDriver();
        request = mock(Request.class);
        when(driver.request(any())).thenReturn(request);
    }

    // =========================================================================
    // Part 1: Neo4jFilters - copying, indexing, single-use iterables & fallbacks
    // =========================================================================

    @Test
    public void countFiltersInPlainListGetDistinctParameterNamesLikeFiltersObject() {
        final Neo4jExecutor executor = nativeExecutor();
        captureCountQueries();

        final Filter plainMin = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filter plainMax = joined(BooleanOperator.AND, new Filter("age", ComparisonOperator.LESS_THAN, 65));
        countCaptured(executor, NativeIdNode.class, Arrays.asList(plainMin, plainMax));

        final Filters filters = new Filters().add(new Filter("age", ComparisonOperator.GREATER_THAN, 18))
                .and(new Filter("age", ComparisonOperator.LESS_THAN, 65));
        countCaptured(executor, NativeIdNode.class, filters);

        assertAll(() -> assertEquals(2, countParameters.size()), () -> assertEquals(Map.of("age_0", 18, "age_1", 65), countParameters.get(0)),
                () -> assertEquals(Map.of("age_0", 18, "age_1", 65), countParameters.get(1)));
    }

    @Test
    public void countPlainListLeavesCallerFiltersUnmodified() {
        final Neo4jExecutor executor = nativeExecutor();
        captureCountQueries();

        final Filter min = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filter max = joined(BooleanOperator.AND, new Filter("age", ComparisonOperator.LESS_THAN, 65));

        countCaptured(executor, NativeIdNode.class, Arrays.asList(min, max));

        assertAll(() -> assertEquals(Map.of("age_0", 18, "age_1", 65), countParameters.get(0)), () -> assertEquals(Map.of("age_0", 18), min.parameters()),
                () -> assertEquals(Map.of("age_0", 65), max.parameters()), () -> assertNull(min.getOwnerEntityType()),
                () -> assertNull(max.getOwnerEntityType()), () -> assertEquals(BooleanOperator.NONE, min.getBooleanOperator()),
                () -> assertEquals(BooleanOperator.AND, max.getBooleanOperator()));
    }

    @Test
    public void countPlainListKeepsIndexesGivenByAnotherFiltersObject() {
        final Neo4jExecutor executor = nativeExecutor();
        captureCountQueries();

        final Filter excluded = new Filter("age", ComparisonOperator.EQUALS, 40);
        excluded.setNegated(true);
        final Filter min = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filter max = new Filter("age", ComparisonOperator.LESS_THAN, 65);
        final Filters owning = new Filters().add(excluded).and(min).and(max);

        countCaptured(executor, NativeIdNode.class, Arrays.asList(min, max));
        countCaptured(executor, NativeIdNode.class, owning);

        assertAll(() -> assertEquals(Map.of("age_0", 18, "age_1", 65), countParameters.get(0)), () -> assertEquals(Map.of("age_1", 18), min.parameters()),
                () -> assertEquals(Map.of("age_2", 65), max.parameters()),
                () -> assertEquals(Map.of("age_0", 40, "age_1", 18, "age_2", 65), countParameters.get(1)));
    }

    @Test
    public void countSendsCopiesOfFiltersObjectAndLeavesItUnmodified() {
        final Neo4jExecutor executor = nativeExecutor();
        captureCountQueries();

        final Filter min = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filter max = new Filter("age", ComparisonOperator.LESS_THAN, 65);

        countCaptured(executor, NativeIdNode.class, new Filters().add(min).and(max));

        assertAll(() -> assertEquals(Map.of("age_0", 18, "age_1", 65), countParameters.get(0)), () -> assertNull(min.getOwnerEntityType()),
                () -> assertNull(max.getOwnerEntityType()));
    }

    @Test
    public void supportedSingleUseFiltersAreCopiedAndIndexed() {
        final Filter first = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filter second = new Filter("age", ComparisonOperator.LESS_THAN, 65);

        final List<Filter> actual = passedCountFilters(singleUse(List.of(first, second)));

        assertEquals(2, actual.size());
        assertNotSame(first, actual.get(0));
        assertNotSame(second, actual.get(1));
        assertEquals(Map.of("age_0", 18), actual.get(0).parameters());
        assertEquals(Map.of("age_1", 65), actual.get(1).parameters());
        assertEquals(Map.of("age_0", 65), second.parameters());
    }

    @Test
    public void singleUseIterablePreservesPrefixAndSuffixWhenFilterCannotBeCopied() {
        final Filter first = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final Filter custom = new Filter("age", ComparisonOperator.LESS_THAN, 65) {
        };
        final Filter last = new Filter("active", ComparisonOperator.EQUALS, true);
        final List<Filter> expected = List.of(first, custom, last);

        final List<Filter> actual = passedCountFilters(singleUse(expected));

        assertEquals(3, actual.size());
        for (int i = 0; i < expected.size(); i++) {
            assertSame(expected.get(i), actual.get(i));
        }
    }

    @Test
    public void singleUseIterablePreservesNullForDriverValidation() {
        final Filter first = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        final List<Filter> expected = Arrays.asList(first, null, new Filter("active", ComparisonOperator.EQUALS, true));

        assertEquals(expected, passedCountFilters(singleUse(expected)));
    }

    @Test
    public void emptySingleUseIterableIsNotOpenedAgain() {
        assertTrue(passedCountFilters(singleUse(List.of())).isEmpty());
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void countHandsSessionCopiesAndUncopyableIterablesAsTheyAre() {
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
            assertInstanceOf(Filters.class, passed.get(0));
            assertNotSame(filters, passed.get(0));
            final Filter original = filters.iterator().next();
            final Filter copy = ((Filters) passed.get(0)).iterator().next();
            assertNotSame(original, copy);
            assertEquals(original.parameters(), copy.parameters());
        }, () -> assertSame(empty, passed.get(1)), () -> assertSame(withNull, passed.get(2)), () -> assertSame(withSubclass, passed.get(3)),
                () -> assertSame(withCustomSegment, passed.get(4)), () -> {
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
    public void loadAllLeavesCallersFilterAndFiltersUnmodified() {
        final Neo4jExecutor target = capturingLoadExecutor();

        final Filter byName = new Filter("name", ComparisonOperator.EQUALS, "ann");
        target.loadAll(RenamedNode.class, byName, 0);

        final Filter one = new Filter("age", ComparisonOperator.EQUALS, 1);
        final Filter two = new Filter("age", ComparisonOperator.EQUALS, 2);
        new Filters().add(one).or(two);
        target.loadAll(NativeIdNode.class, two, 0);

        final Filter inFilters = new Filter("name", ComparisonOperator.EQUALS, "bob");
        target.loadAll(RenamedNode.class, new Filters().add(inFilters), 0);

        assertAll(() -> assertEquals(3, loadStatements.size()), () -> assertTrue(loadStatements.get(0).contains("n.`full_name`"), loadStatements.get(0)),
                () -> assertTrue(loadStatements.get(2).contains("n.`full_name`"), loadStatements.get(2)),
                () -> assertEquals(Map.of("age_0", 2), loadParameters.get(1)), () -> assertEquals("name", byName.getPropertyName()),
                () -> assertNull(byName.getOwnerEntityType()), () -> assertEquals(Map.of("age_1", 2), two.parameters()),
                () -> assertNull(two.getOwnerEntityType()), () -> assertEquals("name", inFilters.getPropertyName()),
                () -> assertNull(inFilters.getOwnerEntityType()));
    }

    @Test
    public void filtersObjectReusedAfterSingleFilterLoadAllStillSendsBothParameters() {
        final Neo4jExecutor target = capturingLoadExecutor();
        captureCountQueries();

        final Filter one = new Filter("age", ComparisonOperator.EQUALS, 1);
        final Filter two = new Filter("age", ComparisonOperator.EQUALS, 2);
        final Filters either = new Filters().add(one).or(two);

        target.loadAll(NativeIdNode.class, two, 0);
        target.loadAll(NativeIdNode.class, either, 0);
        countCaptured(target, NativeIdNode.class, either);

        assertAll(() -> assertEquals(Map.of("age_0", 1, "age_1", 2), loadParameters.get(1)),
                () -> assertEquals(Map.of("age_0", 1, "age_1", 2), countParameters.get(0)));
    }

    @Test
    public void filterReusedForSecondClassResolvesAgainstThatClass() {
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
                () -> assertTrue(loadStatements.get(1).contains("n.`name`"), loadStatements.get(1)),
                () -> assertTrue(loadStatements.get(2).contains("n.`full_name`"), loadStatements.get(2)),
                () -> assertTrue(loadStatements.get(3).contains("n.`name`"), loadStatements.get(3)),
                () -> assertTrue(countStatements.get(0).contains("n.`full_name`"), countStatements.get(0)),
                () -> assertTrue(countStatements.get(1).contains("n.`name`"), countStatements.get(1)));
    }

    @Test
    public void everyFilterLoadAllOverloadHandsOgmCopiesAndOtherArgumentsUnchanged() {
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

    @Test
    public void loadAllPassesUncopyableArgumentAsIsSoOgmResolvesItInPlace() {
        final Neo4jExecutor target = capturingLoadExecutor();
        final Neo4jExecutor pets = petExecutor();

        final CustomFilter custom = new CustomFilter("name", ComparisonOperator.EQUALS, "ann");
        target.loadAll(RenamedNode.class, custom, 0);

        final Filter plain = new Filter("name", ComparisonOperator.EQUALS, "bob");
        target.loadAll(RenamedNode.class, new Filters().add(plain).and(new CustomFilter("name", ComparisonOperator.EQUALS, "cy")), 0);

        final Filter.NestedPathSegment customSegment = new Filter.NestedPathSegment("pets", Pet.class) {
        };
        final Filter withCustomSegment = new Filter("age", ComparisonOperator.GREATER_THAN, 1);
        withCustomSegment.setNestedPath(customSegment);
        pets.loadAll(Owner.class, withCustomSegment, 0);

        assertAll(() -> assertEquals(3, loadStatements.size()), () -> assertEquals("full_name", custom.getPropertyName()),
                () -> assertSame(RenamedNode.class, custom.getOwnerEntityType()), () -> assertEquals("full_name", plain.getPropertyName()),
                () -> assertSame(RenamedNode.class, plain.getOwnerEntityType()), () -> assertSame(Owner.class, withCustomSegment.getOwnerEntityType()),
                () -> assertEquals("OWNS", customSegment.getRelationshipType()));
    }

    @Test
    public void loadAllHandsSessionFiltersWithUncopyableNestedPathAsTheyAre() {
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
    public void loadAllCopiesNestedPathsSegmentBySegment() {
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();
        final Neo4jExecutor friends = new Neo4jExecutor(new SessionFactory(driver, FriendNode.class.getName()));

        final Filter.NestedPathSegment petsSegment = new Filter.NestedPathSegment("pets", Pet.class);
        final Filter.NestedPathSegment vetSegment = new Filter.NestedPathSegment("vet", Vet.class);
        final Filter deep = new Filter("age", ComparisonOperator.GREATER_THAN, 30);
        deep.setNestedPath(petsSegment, vetSegment);
        pets.loadAll(Owner.class, new Filters().add(deep), 0);

        final Filter.NestedPathSegment friendsSegment = new Filter.NestedPathSegment("friends", FriendNode.class);
        final Filter repeated = new Filter("age", ComparisonOperator.EQUALS, 7);
        repeated.setNestedPath(friendsSegment, friendsSegment);
        friends.loadAll(FriendNode.class, repeated, 0);

        final Filter distinct = new Filter("age", ComparisonOperator.EQUALS, 7);
        distinct.setNestedPath(new Filter.NestedPathSegment("friends", FriendNode.class), new Filter.NestedPathSegment("friends", FriendNode.class));
        friends.loadAll(FriendNode.class, distinct, 0);

        assertAll(() -> assertEquals(3, loadStatements.size()), () -> assertEquals(List.of(petsSegment, vetSegment), deep.getNestedPath()),
                () -> assertNull(deep.getOwnerEntityType()), () -> assertNull(petsSegment.getRelationshipType()),
                () -> assertNull(vetSegment.getNestedEntityTypeLabel()), () -> assertNull(friendsSegment.getRelationshipType()),
                () -> assertEquals(loadStatements.get(2), loadStatements.get(1)));
    }

    @Test
    public void customFiltersDisableValidationForWholeGroupInEitherOrder() {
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
    public void reusedChainedFilterInLeadingOrStandalonePositionDropsStaleBooleanOperator() {
        captureLoadQueries();
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final Filter otherOwnerFilter0 = new Filter("age", ComparisonOperator.GREATER_THAN, 0);
        final Filter petNameFilter = nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "ann"));
        new Filters().add(otherOwnerFilter0).or(petNameFilter);

        pets.loadAll(Owner.class, petNameFilter, 0);
        countCaptured(pets, Owner.class, List.of(petNameFilter));

        final Filter otherOwnerFilter = new Filter("name", ComparisonOperator.EQUALS, "bob");
        final Filter reusedAgeFilter = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
        new Filters().add(otherOwnerFilter).or(reusedAgeFilter);
        final Filter nestedPetFilter = nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        final Filters conjunctive = new Filters().add(reusedAgeFilter).and(nestedPetFilter);

        pets.loadAll(Owner.class, conjunctive, 0);
        countCaptured(pets, Owner.class,
                List.of(reusedAgeFilter, nested("pets", Pet.class, joined(BooleanOperator.AND, new Filter("name", ComparisonOperator.EQUALS, "rex")))));

        assertAll(() -> assertEquals(BooleanOperator.OR, petNameFilter.getBooleanOperator()),
                () -> assertEquals(BooleanOperator.OR, reusedAgeFilter.getBooleanOperator()),
                () -> assertEquals(BooleanOperator.AND, nestedPetFilter.getBooleanOperator()),
                () -> assertTrue(!loadStatements.get(0).contains("WHERE ( OR ") && !loadStatements.get(0).contains("WHERE ( AND "), loadStatements.get(0)),
                () -> assertTrue(!countStatements.get(0).contains("WHERE ( OR ") && !countStatements.get(0).contains("WHERE ( AND "), countStatements.get(0)),
                () -> assertEquals(2, loadParameters.get(1).size()), () -> assertEquals(2, countParameters.get(1).size()));
    }

    @Test
    public void reusedChainedNestedFilterOnRelationshipEntityRendersValidCypher() {
        captureRelationshipLoads();
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final Filter otherAdoptionFilter = new Filter("years", ComparisonOperator.GREATER_THAN, 1);
        final Filter ownerNameFilter = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        new Filters().add(otherAdoptionFilter).or(ownerNameFilter);

        countCaptured(pets, Adoption.class, List.of(ownerNameFilter));
        assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, ownerNameFilter, 1));

        assertAll(() -> assertEquals(BooleanOperator.OR, ownerNameFilter.getBooleanOperator()), () -> assertEquals(1, countStatements.size()),
                () -> assertEquals(1, loadStatements.size()), () -> assertTrue(countStatements.get(0).contains("WHERE ( n.`name` = "), countStatements.get(0)),
                () -> assertTrue(loadStatements.get(0).contains("WHERE ( n.`name` = "), loadStatements.get(0)),
                () -> assertTrue(!countStatements.get(0).contains(" OR ") && !loadStatements.get(0).contains(" OR "),
                        countStatements.get(0) + " / " + loadStatements.get(0)));
    }

    @Test
    public void directCopyHelpersHandleNullFilterEmptyFiltersDrainedCollectionAndNullFunction() {
        assertNull(Neo4jFilters.copyOf(null, Owner.class, null));

        final Filters empty = new Filters();
        assertSame(empty, Neo4jFilters.copiesOf(empty, Owner.class, null));
        assertSame(empty, Neo4jFilters.indexedCopiesOf(empty, Owner.class, null));

        // Simulates a concurrent collection drained between isEmpty() and iterator().
        final AbstractCollection<Filter> drained = new AbstractCollection<>() {
            @Override
            public boolean isEmpty() {
                return false;
            }

            @Override
            public Iterator<Filter> iterator() {
                return Collections.emptyIterator();
            }

            @Override
            public int size() {
                return 0;
            }
        };
        assertSame(drained, Neo4jFilters.indexedCopiesOf(drained, Owner.class, null));

        final Filter nullFunction = new Filter("name", (FilterFunction<?>) null);
        final Filter copied = Neo4jFilters.copyOf(nullFunction, Owner.class, null);
        assertNotSame(nullFunction, copied);
        assertEquals("name", copied.getPropertyName());
    }

    @Test
    public void instanceFieldNamesSkipsStaticAndSyntheticFields() throws Exception {
        class NonStaticFixture {
            @SuppressWarnings("unused")
            static final String STATIC_FIELD = "s";
            @SuppressWarnings("unused")
            String instanceField;
        }

        final var method = Neo4jFilters.class.getDeclaredMethod("instanceFieldNames", Class.class);
        method.setAccessible(true);
        assertEquals(Set.of("instanceField"), method.invoke(null, NonStaticFixture.class));
    }

    // =========================================================================
    // Part 2: Neo4jFilters - node filter normalization
    // =========================================================================

    @Test
    public void rootOperatorsFormOneCypherExpressionWithAndBindingTighterThanOr() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final String query = countQuery(pets, Owner.class, new Filters().add(eqFilter("name", "a")).or(eqFilter("age", 1)).and(eqFilter("status", "c")));

        assertTrue(query.contains("MATCH (n:" + OWNER_LABEL + ") WHERE n.`name` = $`name_0` OR n.`age` = $`age_1` AND n.`status` = $`status_2` WITH n"), query);
        assertEquals(Map.of("name_0", "a", "age_1", 1, "status_2", "c"), countParameters.getLast());
    }

    @Test
    public void negatedRootFilterKeepsItsOperator() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final String query = countQuery(pets, Owner.class, new Filters().add(negated(eqFilter("name", "a"))).or(eqFilter("age", 1)));

        assertTrue(query.contains("WHERE NOT(n.`name` = $`name_0` ) OR n.`age` = $`age_1` WITH n"), query);
    }

    @Test
    public void countPlainListRendersNestedAndBooleanOperatorFiltersLikeFiltersObject() {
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

    @Test
    public void countPlainListLeavesCallerNestedFiltersUnresolvedAndReusable() {
        captureCountQueries();

        final Neo4jExecutor petExecutor = petExecutor();
        final Filter.NestedPathSegment petsSegment = new Filter.NestedPathSegment("pets", Pet.class);
        final Filter.NestedPathSegment vetSegment = new Filter.NestedPathSegment("vet", Vet.class);
        final Filter deep = new Filter("age", ComparisonOperator.GREATER_THAN, 30);
        deep.setNestedPath(petsSegment, vetSegment);
        final Filter nestedName = nested("pets", Pet.class, joined(BooleanOperator.AND, new Filter("name", ComparisonOperator.EQUALS, "rex")));

        countCaptured(petExecutor, Owner.class, Arrays.asList(deep, nestedName));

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
                () -> assertNull(adoptedPet.getOwnerEntityType()), () -> assertEquals(countStatements.get(1), countStatements.get(2)),
                () -> assertEquals(countParameters.get(1), countParameters.get(2)));
    }

    @Test
    public void nodeFiltersOnSameFieldShareOnePredicateGroup() {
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
    public void alternativesOnOneNestedPathShareOneWhereClause() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final String query = countQuery(pets, Owner.class,
                new Filters().add(nested("pets", Pet.class, new Filter("name", ComparisonOperator.IN, List.of("x", "y"))))
                        .or(nested("PETS", Pet.class, new Filter("title", ComparisonOperator.IS_NULL)))
                        .or(nested("pets", Pet.class, new Filter("age", ComparisonOperator.LESS_THAN, 3))));

        assertTrue(query.contains("MATCH (m0:" + PET_LABEL + ") WHERE m0.`name` IN $`pets_name_0` OR m0.`pet_title` IS NULL OR m0.`age` < $`pets_age_2`"
                + " MATCH (n)-[:`OWNS`]->(m0) WITH DISTINCT n"), query);
        assertEquals(1, query.split("`OWNS`", -1).length - 1, query);
        assertEquals(Map.of("pets_name_0", List.of("x", "y"), "pets_age_2", 3), countParameters.getLast());
    }

    @Test
    public void alternativesOnSameDeepPathShareTerminalWhereClause() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final String query = countQuery(pets, Owner.class, new Filters().add(ownerVetAge(1)).or(ownerVetAge(2)));

        assertTrue(query.contains("MATCH (m0:" + VET_LABEL + ") WHERE m0.`age` = $`age_0` OR m0.`age` = $`age_1` MATCH (n)-[:`OWNS`]->(:" + PET_LABEL
                + ")-[:`TREATED_BY`]->(m0)"), query);
        assertEquals(Map.of("age_0", 1, "age_1", 2), countParameters.getLast());
    }

    @Test
    public void nodePathsOfDifferentLengthsKeepOwnTerminalPredicates() {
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
    public void disjunctionAcrossPathsIsRejectedWhereverOrAppears() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        final List<Filters> rejected = List.of(
                new Filters().add(nested("pets", Pet.class, eqFilter("name", "x")))
                        .and(eqFilter("age", 1))
                        .and(eqFilter("name", "y"))
                        .or(eqFilter("status", "z")),
                new Filters().add(eqFilter("age", 1))
                        .or(eqFilter("name", "y"))
                        .and(eqFilter("status", "z"))
                        .and(nested("pets", Pet.class, eqFilter("name", "x"))),
                new Filters().add(nested("pets", Pet.class, eqFilter("name", "x"))).or(nested("pets", Pet.class, eqFilter("age", 2))).and(ownerVetAge(3)));

        for (final Filters filters : rejected) {
            assertThrows(UnsupportedOperationException.class, () -> pets.count(Owner.class, filters));
            assertThrows(UnsupportedOperationException.class, () -> pets.loadAll(Owner.class, filters));
        }
        assertTrue(countStatements.isEmpty(), countStatements::toString);
    }

    @Test
    public void conflictingDeepPathsAreRejectedBeforeMapperCanJoinLeaves() {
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
    public void differentHopCountsCannotBindSameTerminalAlias() {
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
    public void nodeSamePathDistinguishesDifferentOwnersAndDifferentNestedTargetTypes() {
        final Neo4jExecutor pets = petExecutor();
        final Filter ownerPet = nested("pets", Pet.class, eqFilter("name", "rex"));
        final Filter petVet = nested("vet", Vet.class, eqFilter("age", 30));
        petVet.setOwnerEntityType(Pet.class);
        assertThrows(UnsupportedOperationException.class, () -> pets.count(Owner.class, ownerPet.or(petVet)));

        final Neo4jExecutor narrowed = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Firm.class, NarrowedDomain.Person.class);
        final Filter asCompany = nested("owned", NarrowedDomain.Company.class, eqFilter("name", "a"));
        final Filter asFirm = nested("owned", NarrowedDomain.Firm.class, eqFilter("name", "b"));
        assertThrows(UnsupportedOperationException.class, () -> narrowed.count(NarrowedDomain.Person.class, asCompany.or(asFirm)));
        verifyNoInteractions(request);
    }

    // =========================================================================
    // Part 3: Neo4jFilters - relationship normalization, endpoints & disjunctions
    // =========================================================================

    @Test
    public void chainedStartAndEndNodeFiltersOnRelationshipEntityRenderValidCypher() {
        captureRelationshipLoads();
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final Filter years = new Filter("years", ComparisonOperator.GREATER_THAN, 1);
        final Filter ownerName = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Filters callers = new Filters().add(years).and(ownerName);

        countCaptured(pets, Adoption.class, callers);
        assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, callers, 1));
        assertThrows(StopException.class, () -> pets.loadAll(Adoption.class, callers, new SortOrder("years"), new Pagination(0, 5), 1));
        countCaptured(pets, Adoption.class, List.of(new Filter("years", ComparisonOperator.GREATER_THAN, 1),
                joined(BooleanOperator.AND, nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))));
        countCaptured(pets, Adoption.class,
                new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                        .and(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))
                        .and(nested("owner", Owner.class, new Filter("age", ComparisonOperator.EQUALS, 3))));
        countCaptured(pets, Adoption.class, new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                .and(nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"))));
        countCaptured(pets, Adoption.class,
                new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1))
                        .and(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")))
                        .and(nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"))));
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
                () -> assertEquals(BooleanOperator.NONE, years.getBooleanOperator()), () -> assertEquals(BooleanOperator.AND, ownerName.getBooleanOperator()),
                () -> assertNull(ownerName.getOwnerEntityType()));
    }

    @Test
    public void firstNodeFilterResetGroupsNestedPropertyNamesIgnoringCase() {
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

    @Test
    public void firstNodeFilterResetGroupsByResolvedDirection() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        final Neo4jExecutor mixed = mixedAdoptionExecutor();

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
    public void relationshipPropertyAlternativesKeepOrderAndPrecedence() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final String query = countQuery(pets, Adoption.class, new Filters().add(eqFilter("years", 1)).or(eqFilter("years", 2)).and(eqFilter("title", "x")));

        assertTrue(query.contains("WHERE r0.`years` = $`years_0` OR r0.`years` = $`years_1` AND r0.`adoption_title` = $`adoption_title_2`"), query);
    }

    @Test
    public void relationshipPropertyConjoinedWithBothEndpoints() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final String query = countQuery(pets, Adoption.class,
                new Filters().add(nested("pet", Pet.class, eqFilter("name", "b")))
                        .and(eqFilter("years", 2))
                        .and(nested("owner", Owner.class, eqFilter("age", 3))));

        assertTrue(query.contains("WHERE ( n.`age` = $`owner_age_0` AND m.`name` = $`pet_name_1` ) AND r0.`years` = $`years_2`"), query);
    }

    @Test
    public void relationshipFiltersMatchStoredDirectionRegardlessOfWhichEndpointComesFirst() {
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
    public void endNodeAndItsDeeperPathUseSameAliasInEitherOrder() {
        captureCountQueries();
        captureRelationshipLoads();
        final Neo4jExecutor pets = petExecutor();

        for (final boolean pathFirst : List.of(false, true)) {
            final Filter pet = nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
            final Filter vet = adoptionVetAge();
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
    public void directEndpointAndExplicitPathKeepImplicitConjunction() {
        captureCountQueries();
        captureRelationshipLoads();
        final Neo4jExecutor pets = petExecutor();
        for (final boolean pathFirst : List.of(false, true)) {
            final Filter pet = nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
            final Filter vet = adoptionVetAge();
            final Filter owner = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "sara"));
            final Filter age = new Filter("age", ComparisonOperator.GREATER_THAN, 21);
            age.setNestedPath(new Filter.NestedPathSegment("owner", Owner.class));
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

            final Filter another = nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "max"));
            assertThrows(MissingOperatorException.class, () -> pets.count(Adoption.class, new Filters(vet, pet, another)));
            assertThrows(MissingOperatorException.class, () -> pets.count(Adoption.class, new Filters(pet, vet, adoptionVetAge())));
        }
    }

    @Test
    public void endNodePathDoesNotRebindOwnerPredicateToPet() {
        captureCountQueries();
        captureRelationshipLoads();
        final Neo4jExecutor pets = petExecutor();
        for (final boolean pathFirst : List.of(false, true)) {
            final Filter owner = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "sara"));
            final Filter vet = adoptionVetAge();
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

    @Test
    public void relationshipStartDeepPathFollowedByDirectStartFilterRendersValidCypherAndNodeMissingOperatorFails() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final Filter ownerPets = new Filter("name", ComparisonOperator.EQUALS, "rex");
        ownerPets.setNestedPath(new Filter.NestedPathSegment("owner", Owner.class), new Filter.NestedPathSegment("pets", Pet.class));
        final Filter ownerDirect = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Filters filters = new Filters().add(new Filter("years", ComparisonOperator.GREATER_THAN, 1)).and(ownerPets).and(ownerDirect);
        countCaptured(pets, Adoption.class, filters);
        final String query = countStatements.getLast();
        assertTrue(query.contains("$Owner`) WHERE n.`name` = $`name_2`") && query.contains("MATCH (n)-[:`OWNS`]->(m0)")
                && query.contains("WHERE r0.`years` > $`years_0`"), query);

        final Filter directPet = nested("pets", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        final Filter oneStepPet = new Filter("age", ComparisonOperator.EQUALS, 2);
        oneStepPet.setNestedPath(new Filter.NestedPathSegment("pets", Pet.class));
        assertThrows(MissingOperatorException.class, () -> pets.count(Owner.class, new Filters(directPet, oneStepPet)));
        assertThrows(MissingOperatorException.class, () -> pets.count(Owner.class, new Filters(oneStepPet, directPet)));
    }

    @Test
    public void oneStepEndFilterDoesNotChangeLabelChosenForDirectStartFilters() {
        captureCountQueries();
        captureRelationshipLoads();
        final Neo4jExecutor mixed = mixedAdoptionExecutor();
        final Filter owner = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Filter referrer = nested("referrer", Vet.class, new Filter("age", ComparisonOperator.EQUALS, 50));
        final Filter incoming = new Filter("name", ComparisonOperator.EQUALS, "rex");
        incoming.setNestedPath(new Filter.NestedPathSegment("pet", Pet.class));
        final Filters filters = new Filters().add(owner).and(referrer).and(incoming);
        countCaptured(mixed, MixedAdoption.class, filters);
        assertThrows(StopException.class, () -> mixed.loadAll(MixedAdoption.class, filters, 1));
        for (final String query : List.of(countStatements.getFirst(), loadStatements.getFirst())) {
            assertTrue(query.contains("$Owner`)-[r0:`MIXED`]->(m:") && query.contains("$Pet`) WHERE"), query);
        }
        assertEquals(Map.of("owner_name_0", "bob", "referrer_age_1", 50, "pet_name_2", "rex"), countParameters.getFirst());
        assertNull(incoming.getNestedPropertyName());
    }

    @Test
    public void relationshipNormalizationHandlesMixedDepthsRepeatedStartJoinAndStartOnlyPathCheck() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        // 1) deepCount > 1 alongside direct and 1-step filters on the two endpoints.
        final Filter ownerPetsVet = new Filter("age", ComparisonOperator.EQUALS, 30);
        ownerPetsVet.setNestedPath(new Filter.NestedPathSegment("owner", Owner.class), new Filter.NestedPathSegment("pets", Pet.class),
                new Filter.NestedPathSegment("vet", Vet.class));
        final Filter petVet = adoptionVetAge();
        final Filter ownerDirect = nested("owner", Owner.class, eqFilter("name", "bob"));
        final Filter petOneStep = eqFilter("name", "rex");
        petOneStep.setNestedPath(new Filter.NestedPathSegment("pet", Pet.class));
        countCaptured(pets, Adoption.class, new Filters().add(ownerPetsVet).and(petVet).and(ownerDirect).and(petOneStep));
        assertTrue(countStatements.getLast().contains("MATCH (n)-[r0:`ADOPTED`]->(m)"), countStatements::getLast);

        // 2) Third start filter after startJoin is already recorded.
        final Filter startDirect1 = nested("owner", Owner.class, eqFilter("name", "bob"));
        final Filter startPath1 = eqFilter("age", 30);
        startPath1.setNestedPath(new Filter.NestedPathSegment("owner", Owner.class));
        final Filter startDirect2 = nested("owner", Owner.class, eqFilter("title", "vip"));
        countCaptured(pets, Adoption.class, new Filters().add(startDirect1).and(startPath1).and(startDirect2));
        assertEquals(3, countParameters.getLast().size());

        // 3) hasStartPath=true, hasEndPath=false with a direct end filter skips end-label check.
        final Filter startOnlyPath = eqFilter("name", "bob");
        startOnlyPath.setNestedPath(new Filter.NestedPathSegment("owner", Owner.class));
        final Filter endDirect = nested("pet", Pet.class, eqFilter("name", "rex"));
        countCaptured(pets, Adoption.class, new Filters().add(startOnlyPath).and(endDirect));
        assertTrue(countStatements.getLast().contains("WHERE ( n.`name` = $`owner_name_0` AND m.`name` = $`pet_name_1` )"), countStatements::getLast);
    }

    @Test
    public void unrepresentableEndpointLabelsFailBeforeUnrelatedPathCanReplaceThem() {
        captureCountQueries();
        final Neo4jExecutor mixed = mixedAdoptionExecutor();
        final Filter owner = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Filter referrer = nested("referrer", Vet.class, new Filter("age", ComparisonOperator.EQUALS, 50));
        final Filters filters = new Filters().add(owner).and(referrer).and(adoptionVetAge());
        assertThrows(UnsupportedOperationException.class, () -> mixed.count(MixedAdoption.class, filters));
        assertThrows(UnsupportedOperationException.class, () -> mixed.loadAll(MixedAdoption.class, filters, 1));
        final Filters alternatives = new Filters().add(owner).and(referrer).or(nested("owner", Owner.class, new Filter("age", ComparisonOperator.EQUALS, 24)));
        assertThrows(UnsupportedOperationException.class, () -> mixed.count(MixedAdoption.class, alternatives));
        verifyNoInteractions(request);
    }

    @Test
    public void conflictingEndpointLabelsWithMultiHopOrOneStepPathsOnSameEndpointFailBeforeDispatch() {
        final Neo4jExecutor mixed = mixedAdoptionExecutor();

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

        final List<Filters> conflicting = List.of(new Filters().add(ownerPets.get()).and(referrerDirect.get()),
                new Filters().add(ownerPets.get()).and(referrerPath.get()), new Filters().add(ownerDirect.get()).and(referrerPath.get()),
                new Filters().add(ownerPath.get()).and(referrerPath.get()));

        for (final Filters filters : conflicting) {
            assertThrows(UnsupportedOperationException.class, () -> mixed.count(MixedAdoption.class, filters));
            assertThrows(UnsupportedOperationException.class, () -> mixed.loadAll(MixedAdoption.class, filters, 1));
        }
        verifyNoInteractions(request);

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
    public void reversedOrBetweenTwoEndpointsKeepsOperatorAndValues() {
        captureCountQueries();
        captureRelationshipLoads();
        final Neo4jExecutor knows = knowsExecutor();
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

        final Filters differentLabels = new Filters().add(nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex")))
                .or(nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob")));
        assertThrows(UnsupportedOperationException.class, () -> petExecutor().count(Adoption.class, differentLabels));
    }

    @Test
    public void endpointAlternativesKeepEachConjunctionTogether() {
        captureCountQueries();
        captureRelationshipLoads();
        final Neo4jExecutor knows = knowsExecutor();

        for (final boolean paths : List.of(false, true)) {
            final Filter toA = personName("to", "a", paths);
            final Filter fromB = personName("from", "b", !paths);
            final Filter fromC = personName("from", "c", paths);
            final Filter toD = personName("to", "d", !paths);

            final Filters alternatives = new Filters().add(toA).or(fromB).and(toD).or(fromC);
            countCaptured(knows, Knows.class, alternatives);
            assertThrows(StopException.class, () -> knows.loadAll(Knows.class, alternatives, 1));

            for (final String query : List.of(countStatements.getLast(), loadStatements.getLast())) {
                assertTrue(
                        query.contains("-[r0:`KNOWS`]->(m:") && query.contains(
                                "WHERE ( n.`name` = $`from_name_0` OR n.`name` = $`from_name_1` AND m.`name` = $`to_name_2` OR m.`name` = $`to_name_3` )"),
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
    public void negatedEndpointAlternativeKeepsOtherConjunctionTogether() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final String query = countQuery(pets, Adoption.class,
                new Filters().add(negated(nested("pet", Pet.class, eqFilter("name", "rex"))))
                        .or(nested("owner", Owner.class, eqFilter("name", "bob")))
                        .and(nested("pet", Pet.class, eqFilter("age", 2))));

        assertTrue(query.contains("MATCH (n:" + OWNER_LABEL + ")-[r0:`ADOPTED`]->(m:" + PET_LABEL
                + ") WHERE ( n.`name` = $`owner_name_0` AND m.`age` = $`pet_age_1` OR NOT(m.`name` = $`pet_name_2` ) )"), query);
        assertEquals(Map.of("owner_name_0", "bob", "pet_age_1", 2, "pet_name_2", "rex"), countParameters.getLast());
    }

    @Test
    public void startOnlyAlternativeMovesBeforeMixedConjunction() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final String query = countQuery(pets, Adoption.class,
                new Filters().add(nested("owner", Owner.class, eqFilter("name", "a")))
                        .and(nested("pet", Pet.class, eqFilter("name", "b")))
                        .or(nested("owner", Owner.class, eqFilter("age", 3))));

        assertTrue(query.contains("WHERE ( n.`age` = $`owner_age_0` OR n.`name` = $`owner_name_1` AND m.`name` = $`pet_name_2` )"), query);
        assertEquals(Map.of("owner_age_0", 3, "owner_name_1", "a", "pet_name_2", "b"), countParameters.getLast());
    }

    @Test
    public void endpointDisjunctionsWorkInEitherOrderAndWithRepeatedEndpoints() {
        captureCountQueries();
        final Neo4jExecutor knows = knowsExecutor();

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
    public void relationshipConditionsCannotMoveAcrossEndpointAlternatives() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();
        final Neo4jExecutor knows = knowsExecutor();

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

    @Test
    public void unsupportedRelationshipDisjunctionsFailBeforeDispatch() {
        final Neo4jExecutor knows = knowsExecutor();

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

        final Filters path = new Filters().add(adoptionVetAge()).or(nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex")));
        assertThrows(UnsupportedOperationException.class, () -> petExecutor().count(Adoption.class, path));
        verifyNoInteractions(request);
    }

    @Test
    public void nullBooleanOperatorInEndpointDisjunctionThrowsMissingOperatorException() {
        final Neo4jExecutor knows = knowsExecutor();

        final Filter nullInSameGroup = personName("from", "b", false);
        nullInSameGroup.setBooleanOperator(null);
        final Filters sameGroup = new Filters().add(personName("from", "a", false));
        sameGroup.add(nullInSameGroup);
        sameGroup.or(personName("from", "c", false));
        assertThrows(MissingOperatorException.class, () -> knows.count(Knows.class, sameGroup));
        assertThrows(MissingOperatorException.class, () -> knows.loadAll(Knows.class, sameGroup, 1));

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

        // 2) makeDirect preserves relationship metadata from the 1-step segment.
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

        // 3) bindEndpoint copies relationship metadata onto the new NestedPathSegment and clears moved fields.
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
        assertEquals("pet", endDirect.getNestedPropertyName());
        assertEquals("ADOPTED", endDirect.getRelationshipType());
        assertNull(endDirect.getNestedPath());
    }

    // ---- Narrowed endpoint validation in multi-hop relationship paths ----

    @Test
    public void narrowerEndpointTypeOfMultiHopPathIsNotDroppedSilently() {
        final Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Employee.class,
                NarrowedDomain.Contractor.class, NarrowedDomain.Knows.class);

        for (final String endpoint : List.of("from", "to")) {
            final String other = endpoint.equals("from") ? "to" : "from";
            final Filter single = narrowedPath(endpoint, NarrowedDomain.Employee.class, "company");
            assertThrows(UnsupportedOperationException.class, () -> executor.loadAll(NarrowedDomain.Knows.class, single));
            assertThrows(UnsupportedOperationException.class, () -> executor.loadAll(NarrowedDomain.Knows.class, new Filters(single)));
            assertThrows(UnsupportedOperationException.class, () -> executor.count(NarrowedDomain.Knows.class, List.of(single)));
            assertThrows(UnsupportedOperationException.class, () -> executor.count(NarrowedDomain.Knows.class,
                    new Filters(narrowedPath(endpoint, NarrowedDomain.Employee.class, "company")).and(narrowedDirect(other, NarrowedDomain.Person.class))));
        }
        assertTrue(countStatements.isEmpty() && loadStatements.isEmpty());
    }

    @Test
    public void filterOnEndpointItselfSuppliesLabel() {
        final Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Employee.class,
                NarrowedDomain.Contractor.class, NarrowedDomain.Knows.class);

        for (final String endpoint : List.of("from", "to")) {
            assertThrows(StopException.class,
                    () -> executor.count(NarrowedDomain.Knows.class, new Filters(narrowedPath(endpoint, NarrowedDomain.Employee.class, "company"))
                            .and(narrowedDirect(endpoint, NarrowedDomain.Employee.class))));
            assertTrue(countStatements.getLast().contains("MATCH (n:`Employee`) WHERE n.`name` = $`name_1`"), countStatements::toString);
            assertTrue(countStatements.getLast().contains("MATCH (n)-[:`WORKS_FOR`]->(m0)"), countStatements::toString);
        }
    }

    @Test
    public void declaredEndpointTypeOfMultiHopPathIsAccepted() {
        final Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Employee.class,
                NarrowedDomain.Contractor.class, NarrowedDomain.Knows.class);

        for (final String endpoint : List.of("from", "to")) {
            assertThrows(StopException.class,
                    () -> executor.count(NarrowedDomain.Knows.class, List.of(narrowedPath(endpoint, NarrowedDomain.Person.class, "owned"))));
            assertTrue(countStatements.getLast().contains("MATCH (n)-[:`OWNS`]->(m0)"), countStatements::toString);
        }
    }

    @Test
    public void relationshipOnlySubclassCanHaveIsAccepted() {
        Neo4jExecutor executor = null;
        for (final Class<?> other : List.of(NarrowedDomain.Company.class, NarrowedDomain.Shop.class, NarrowedDomain.Vip.class)) {
            executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Employee.class, NarrowedDomain.Knows.class,
                    other);
            for (final String endpoint : List.of("from", "to")) {
                final Neo4jExecutor current = executor;
                assertThrows(StopException.class,
                        () -> current.count(NarrowedDomain.Knows.class, List.of(narrowedPath(endpoint, NarrowedDomain.Employee.class, "company"))));
                assertTrue(countStatements.getLast().contains("MATCH (n)-[:`WORKS_FOR`]->(m0)"), countStatements::toString);
                assertThrows(StopException.class,
                        () -> current.loadAll(NarrowedDomain.Knows.class, narrowedPath(endpoint, NarrowedDomain.Employee.class, "company")));
            }
        }

        final Neo4jExecutor finalExecutor = executor;
        assertThrows(UnsupportedOperationException.class,
                () -> finalExecutor.count(NarrowedDomain.Knows.class, List.of(narrowedPath("from", NarrowedDomain.Employee.class, "owned"))));
    }

    @Test
    public void relationshipDeclaredAtOtherEndOrAsEntityIsConsidered() {
        for (final Class<?> other : List.of(NarrowedDomain.Firm.class, NarrowedDomain.Job.class)) {
            final Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Employee.class,
                    NarrowedDomain.Knows.class, other);
            assertThrows(UnsupportedOperationException.class,
                    () -> executor.count(NarrowedDomain.Knows.class, List.of(narrowedPath("from", NarrowedDomain.Employee.class, "company"))));
        }
        assertTrue(countStatements.isEmpty(), countStatements::toString);
    }

    @Test
    public void directionAndTargetOfSecondStepAreConsidered() {
        Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Client.class,
                NarrowedDomain.Advisor.class, NarrowedDomain.Tool.class, NarrowedDomain.Knows.class);
        final Filter[] accepted = { narrowedPath("from", NarrowedDomain.Client.class, "advisor", NarrowedDomain.Advisor.class),
                narrowedPath("from", NarrowedDomain.Advisor.class, "clients", NarrowedDomain.Client.class),
                narrowedPath("from", NarrowedDomain.Client.class, "supplier", NarrowedDomain.Company.class),
                narrowedPath("from", NarrowedDomain.Advisor.class, "tool", NarrowedDomain.Tool.class) };
        final String[] steps = { "(n)-[:`ADVISED_BY`]->(m0)", "(n)<-[:`ADVISED_BY`]-(m0)", "(n)-[:`USES`]->(m0)", "(n)-[:`USES`]->(m0)" };
        for (int i = 0; i < accepted.length; i++) {
            final Filter filter = accepted[i];
            final Neo4jExecutor current = executor;
            assertThrows(StopException.class, () -> current.count(NarrowedDomain.Knows.class, List.of(filter)));
            assertTrue(countStatements.getLast().contains("MATCH " + steps[i]), countStatements::toString);
        }
        assertTrue(countStatements.get(2).startsWith("MATCH (m0:`Company`)"), countStatements::toString);

        final Neo4jExecutor undirectedCheck = executor;
        assertThrows(StopException.class, () -> undirectedCheck.count(NarrowedDomain.Knows.class,
                List.of(narrowedPath("from", NarrowedDomain.Client.class, "contact", NarrowedDomain.Advisor.class))));

        countStatements.clear();
        executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Client.class, NarrowedDomain.Advisor.class,
                NarrowedDomain.Tool.class, NarrowedDomain.Boss.class, NarrowedDomain.Knows.class);
        final Neo4jExecutor withBoss = executor;
        for (final Filter filter : List.of(narrowedPath("from", NarrowedDomain.Client.class, "advisor", NarrowedDomain.Advisor.class),
                narrowedPath("from", NarrowedDomain.Client.class, "contact", NarrowedDomain.Advisor.class),
                narrowedPath("from", NarrowedDomain.Client.class, "supplier", NarrowedDomain.Company.class))) {
            assertThrows(UnsupportedOperationException.class, () -> withBoss.count(NarrowedDomain.Knows.class, List.of(filter)));
        }
        assertTrue(countStatements.isEmpty(), countStatements::toString);
    }

    @Test
    public void anotherLongPathCanSupplyEndpointLabel() {
        final Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Client.class,
                NarrowedDomain.Advisor.class, NarrowedDomain.Tool.class, NarrowedDomain.Boss.class, NarrowedDomain.Knows.class);
        final Filter shared = narrowedPath("to", NarrowedDomain.Client.class, "supplier");
        assertThrows(UnsupportedOperationException.class, () -> executor.count(NarrowedDomain.Knows.class, List.of(shared)));
        assertThrows(StopException.class,
                () -> executor.count(NarrowedDomain.Knows.class, new Filters(shared).and(narrowedPath("to", NarrowedDomain.Client.class, "creditor"))));
        assertTrue(countStatements.getLast().contains("MATCH (n)-[:`USES`]->(m0) MATCH (n)-[:`PAYS`]->(m1)"), countStatements::toString);

        assertThrows(UnsupportedOperationException.class,
                () -> executor.count(NarrowedDomain.Knows.class, new Filters(shared).and(narrowedPath("from", NarrowedDomain.Client.class, "creditor"))));
    }

    @Test
    public void unlabelledAbstractStepIsAcceptedOnlyWithoutOtherTypes() {
        Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Party.class, NarrowedDomain.Society.class,
                NarrowedDomain.Guild.class, NarrowedDomain.Club.class, NarrowedDomain.Invites.class);
        final Neo4jExecutor withoutUnion = executor;
        assertThrows(StopException.class,
                () -> withoutUnion.count(NarrowedDomain.Invites.class, List.of(narrowedPath("from", NarrowedDomain.Society.class, "founder"))));
        assertTrue(countStatements.getLast().contains("MATCH (n)-[:`FOUNDED_IN`]->(m0)"), countStatements::toString);

        executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Party.class, NarrowedDomain.Society.class, NarrowedDomain.Guild.class,
                NarrowedDomain.Union.class, NarrowedDomain.Invites.class);
        final Neo4jExecutor withUnion = executor;
        final UnsupportedOperationException e = assertThrows(UnsupportedOperationException.class,
                () -> withUnion.count(NarrowedDomain.Invites.class, List.of(narrowedPath("from", NarrowedDomain.Society.class, "founder"))));
        assertTrue(e.getMessage().contains("an unlabelled type"), e::getMessage);
        assertThrows(UnsupportedOperationException.class, () -> withUnion.count(NarrowedDomain.Invites.class,
                new Filters(narrowedPath("from", NarrowedDomain.Society.class, "founder")).and(narrowedDirect("from", NarrowedDomain.Party.class))));

        // Another path cannot supply a label for either endpoint if its type has none, even if only that type has the relationship.
        final Neo4jExecutor withOrder = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Party.class, NarrowedDomain.Society.class,
                NarrowedDomain.Guild.class, NarrowedDomain.Union.class, NarrowedDomain.Order.class, NarrowedDomain.Lodge.class, NarrowedDomain.Invites.class);
        for (final String endpoint : List.of("from", "to")) {
            countCaptured(withOrder, NarrowedDomain.Invites.class, List.of(narrowedPath(endpoint, NarrowedDomain.Order.class, "patron")));
            final UnsupportedOperationException bothUnlabelled = assertThrows(UnsupportedOperationException.class,
                    () -> withOrder.count(NarrowedDomain.Invites.class, new Filters(narrowedPath(endpoint, NarrowedDomain.Society.class, "founder"))
                            .and(narrowedPath(endpoint, NarrowedDomain.Order.class, "patron"))));
            assertTrue(bothUnlabelled.getMessage().contains("an unlabelled type"), bothUnlabelled::getMessage);
        }
    }

    @Test
    public void narrowedEndpointChecksRelEntityTargetNonMatchingRelEntityAndUndirectedMapped() {
        // 1) Relationship entity with same relationship type (WORKS_FOR) but non-matching endpoints (Tool -> Tool) does not join.
        final Neo4jExecutor toolJobExec = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Employee.class,
                NarrowedDomain.Tool.class, NarrowedDomain.ToolJob.class, NarrowedDomain.Knows.class);
        assertThrows(StopException.class,
                () -> toolJobExec.count(NarrowedDomain.Knows.class, List.of(narrowedPath("from", NarrowedDomain.Employee.class, "company"))));

        // 2) Multi-hop path whose 2nd step targets a @RelationshipEntity (target.isRelationshipEntity() == true).
        final Neo4jExecutor workerExec = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Worker.class,
                NarrowedDomain.Contractor.class, NarrowedDomain.Job.class, NarrowedDomain.Knows.class);
        assertThrows(UnsupportedOperationException.class, () -> workerExec.count(NarrowedDomain.Knows.class,
                List.of(narrowedPath("from", NarrowedDomain.Worker.class, "job", NarrowedDomain.Job.class))));

        // 3) Outgoing step (Boss.contacts) matched against an UNDIRECTED mapped relationship (Client.contact).
        final Neo4jExecutor undirectedMappedExec = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Client.class,
                NarrowedDomain.Advisor.class, NarrowedDomain.Tool.class, NarrowedDomain.Boss.class, NarrowedDomain.Knows.class);
        assertThrows(UnsupportedOperationException.class, () -> undirectedMappedExec.count(NarrowedDomain.Knows.class,
                List.of(narrowedPath("from", NarrowedDomain.Boss.class, "contacts", NarrowedDomain.Advisor.class))));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void narrowedEndpointMetadataEdgeCasesCoverNullAndObjectDescriptorsMissingRelEndpointsAndNullAnnotations() {
        // 1) FieldInfo with getAnnotations() == null defaults direction to UNDIRECTED (atStart == false).
        final MetaData nullAnnMeta = mock(MetaData.class);
        final ClassInfo ownerInfo = mock(ClassInfo.class);
        final ClassInfo targetInfo = mock(ClassInfo.class);
        final FieldInfo unannotatedField = mock(FieldInfo.class);
        when(ownerInfo.name()).thenReturn("Owner");
        when(ownerInfo.relationshipFields()).thenReturn(List.of(unannotatedField));
        when(unannotatedField.getName()).thenReturn("rel");
        when(unannotatedField.getAnnotations()).thenReturn(null);
        when(targetInfo.neo4jName()).thenReturn("Target");
        when(targetInfo.propertyFields()).thenReturn(List.of());
        when(nullAnnMeta.classInfo(Owner.class.getName())).thenReturn(ownerInfo);
        when(nullAnnMeta.classInfo(Pet.class.getName())).thenReturn(targetInfo);

        final Filter unannotatedFilter = nested("rel", Pet.class, eqFilter("name", "x"));
        final Filter copiedUnannotated = Neo4jFilters.copyOf(unannotatedFilter, Owner.class, nullAnnMeta);
        assertInstanceOf(MappedFilter.class, copiedUnannotated);
        assertFalse(((MappedFilter) copiedUnannotated).atStart());

        // 2) Step-0 FieldInfo with unresolvable descriptor (declared == null) and Object descriptor (declared == Object.class).
        final MetaData nullDeclMeta = mock(MetaData.class);
        final ClassInfo relTarget = mock(ClassInfo.class);
        final ClassInfo step1Info = mock(ClassInfo.class);
        final ClassInfo leafInfo = mock(ClassInfo.class);
        final FieldInfo step0Field = mock(FieldInfo.class);
        final FieldInfo step1Field = mock(FieldInfo.class);
        final ObjectAnnotations startAnns = mock(ObjectAnnotations.class);
        when(startAnns.get(StartNode.class)).thenReturn(mock(org.neo4j.ogm.metadata.AnnotationInfo.class));
        when(relTarget.isRelationshipEntity()).thenReturn(true);
        when(relTarget.name()).thenReturn("Rel");
        when(relTarget.relationshipFields()).thenReturn(List.of(step0Field));
        when(step0Field.getName()).thenReturn("from");
        when(step0Field.getAnnotations()).thenReturn(startAnns);
        when(step1Info.name()).thenReturn("Step1");
        when(step1Info.neo4jName()).thenReturn("Step1");
        when(step1Info.getUnderlyingClass()).thenReturn((Class) NarrowedDomain.Employee.class);
        when(step1Info.relationshipFields()).thenReturn(List.of(step1Field));
        when(step1Field.getName()).thenReturn("company");
        when(step1Field.getAnnotations()).thenReturn(null);
        when(leafInfo.name()).thenReturn("Leaf");
        when(leafInfo.neo4jName()).thenReturn("Leaf");
        when(leafInfo.propertyFields()).thenReturn(List.of());
        when(nullDeclMeta.classInfo(Adoption.class.getName())).thenReturn(relTarget);
        when(nullDeclMeta.classInfo(NarrowedDomain.Employee.class.getName())).thenReturn(step1Info);
        when(nullDeclMeta.classInfo(NarrowedDomain.Company.class.getName())).thenReturn(leafInfo);

        for (final String descriptor : List.of("com.example.MissingType", Object.class.getName())) {
            when(step0Field.getTypeDescriptor()).thenReturn(descriptor);
            final Filter copied = Neo4jFilters.copyOf(narrowedPath("from", NarrowedDomain.Employee.class, "company"), Adoption.class, nullDeclMeta);
            assertInstanceOf(MappedFilter.class, copied);
            assertFalse(((MappedFilter) copied).narrowsEndpoint());
        }

        // 3) canJoin skips rel entities with null start/end readers and hasSubtype returns true when declared == null.
        final MetaData joinMeta = mock(MetaData.class);
        final ClassInfo personInfo = mock(ClassInfo.class);
        final ClassInfo relNoStart = mock(ClassInfo.class);
        final ClassInfo relNoEnd = mock(ClassInfo.class);
        final ClassInfo contractorInfo = mock(ClassInfo.class);
        final FieldInfo contractorRelField = mock(FieldInfo.class);
        when(personInfo.getUnderlyingClass()).thenReturn((Class) NarrowedDomain.Person.class);
        when(relNoStart.isRelationshipEntity()).thenReturn(true);
        when(relNoStart.getStartNodeReader()).thenReturn(null);
        when(relNoStart.getUnderlyingClass()).thenReturn((Class) NarrowedDomain.Job.class);
        when(relNoEnd.isRelationshipEntity()).thenReturn(true);
        when(relNoEnd.getStartNodeReader()).thenReturn(step0Field);
        when(relNoEnd.getEndNodeReader()).thenReturn(null);
        when(relNoEnd.getUnderlyingClass()).thenReturn((Class) NarrowedDomain.ToolJob.class);
        when(contractorInfo.getUnderlyingClass()).thenReturn((Class) NarrowedDomain.Contractor.class);
        when(contractorInfo.staticLabels()).thenReturn(List.of("Contractor"));
        when(contractorInfo.relationshipFields()).thenReturn(List.of(contractorRelField));
        when(contractorRelField.relationship()).thenReturn("WORKS_FOR");
        when(contractorRelField.getAnnotations()).thenReturn(null);
        when(contractorRelField.getTypeDescriptor()).thenReturn("com.example.UnmappedFarType");
        when(step0Field.getTypeDescriptor()).thenReturn(NarrowedDomain.Person.class.getName());
        when(step1Field.relationship()).thenReturn("WORKS_FOR");
        when(leafInfo.getUnderlyingClass()).thenReturn((Class) NarrowedDomain.Company.class);
        when(leafInfo.staticLabels()).thenReturn(List.of("Leaf"));
        when(joinMeta.classInfo(Adoption.class.getName())).thenReturn(relTarget);
        when(joinMeta.classInfo(NarrowedDomain.Person.class.getName())).thenReturn(personInfo);
        when(joinMeta.classInfo(NarrowedDomain.Employee.class.getName())).thenReturn(step1Info);
        when(joinMeta.classInfo(NarrowedDomain.Company.class.getName())).thenReturn(leafInfo);
        when(joinMeta.persistentEntities()).thenReturn(List.of(relNoStart, relNoEnd, contractorInfo, leafInfo));

        assertThrows(UnsupportedOperationException.class,
                () -> Neo4jFilters.copyOf(narrowedPath("from", NarrowedDomain.Employee.class, "company"), Adoption.class, joinMeta));
    }

    @Test
    public void missingEndpointLabelConflictsWithExplicitLabelInEitherOrder() {
        final Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Party.class, NarrowedDomain.Society.class,
                NarrowedDomain.Guild.class, NarrowedDomain.Union.class, NarrowedDomain.Invites.class);
        for (final String endpoint : List.of("from", "to")) {
            for (final boolean unlabelledFirst : List.of(true, false)) {
                for (final BooleanOperator operator : List.of(BooleanOperator.AND, BooleanOperator.OR)) {
                    final Filter unlabelled = narrowedPath(endpoint, NarrowedDomain.Society.class, "founder");
                    final Filter labelled = narrowedDirect(endpoint, NarrowedDomain.Union.class);
                    final Filter second = unlabelledFirst ? labelled : unlabelled;
                    second.setBooleanOperator(operator);
                    final Filters filters = new Filters(unlabelledFirst ? unlabelled : labelled).add(second);
                    for (final Executable call : List.<Executable> of(() -> executor.count(NarrowedDomain.Invites.class, filters),
                            () -> executor.loadAll(NarrowedDomain.Invites.class, filters))) {
                        final String message = assertThrows(UnsupportedOperationException.class, call).getMessage();
                        assertTrue(message.contains("multiple labels on the same relationship endpoint"), message);
                    }
                }
            }
        }
        assertTrue(countStatements.isEmpty() && loadStatements.isEmpty());
    }

    @Test
    public void filterOnUnlabelledTypeIsRejectedBeforeDispatch() {
        captureLoadQueries();
        final Neo4jExecutor executor = registryExecutor();
        final Class<?> society = NarrowedDomain.Society.class;

        assertUnlabelledTypeRejected(executor, NarrowedDomain.Entry.class, narrowedDirect("to", society), society);
        assertUnlabelledTypeRejected(executor, NarrowedDomain.Entry.class, narrowedPath(step("to", society)), society);
        assertUnlabelledTypeRejected(executor, NarrowedDomain.Registry.class, narrowedDirect("societies", society), society);
        assertUnlabelledTypeRejected(executor, NarrowedDomain.Registry.class, narrowedPath(step("societies", society)), society);
        assertUnlabelledTypeRejected(executor, NarrowedDomain.Audit.class, narrowedDirect("from", NarrowedDomain.Listed.class), NarrowedDomain.Listed.class);
        assertTrue(countStatements.isEmpty() && loadStatements.isEmpty());

        countCaptured(executor, NarrowedDomain.Registry.class, List.of(narrowedDirect("societies", NarrowedDomain.Guild.class)));
    }

    @Test
    public void pathThroughUnlabelledTypeIsRejectedBeforeDispatch() {
        captureLoadQueries();
        final Neo4jExecutor executor = registryExecutor();
        for (final Class<?> target : List.of(NarrowedDomain.Registry.class, NarrowedDomain.Audit.class)) {
            for (final Filter filter : pathsThrough(NarrowedDomain.Society.class, target)) {
                assertUnlabelledTypeRejected(executor, target, filter, NarrowedDomain.Society.class);
            }
        }
        assertTrue(countStatements.isEmpty() && loadStatements.isEmpty());

        for (final Class<?> target : List.of(NarrowedDomain.Registry.class, NarrowedDomain.Audit.class)) {
            for (final Filter filter : pathsThrough(NarrowedDomain.Guild.class, target)) {
                final String statement = countQuery(executor, target, List.of(filter));
                assertTrue(statement.contains("->(:`Guild`)-[:`FOUNDED_IN`]->(m0)"), statement);
            }
        }
        // OGM drops the first step of a path on a relationship entity, so it needs no label.
        assertTrue(countQuery(executor, NarrowedDomain.Entry.class, List.of(narrowedPath("to", NarrowedDomain.Society.class, "founder")))
                .contains("MATCH (n)-[:`FOUNDED_IN`]->(m0)"));
    }

    /** Paths with {@code type} as an inner step, directly and through a relationship entity. */
    private static List<Filter> pathsThrough(final Class<?> type, final Class<?> target) {
        final List<Filter.NestedPathSegment> first = target == NarrowedDomain.Audit.class ? List.of(step("to", NarrowedDomain.Registry.class)) : List.of();
        final List<Filter.NestedPathSegment> last = List.of(step("founder", NarrowedDomain.Company.class));

        return Stream.of(List.of(step("societies", type)), List.of(step("entries", NarrowedDomain.Entry.class), step("to", type)))
                .map(inner -> narrowedPath(Stream.of(first, inner, last).flatMap(List::stream).toArray(Filter.NestedPathSegment[]::new)))
                .toList();
    }

    private Neo4jExecutor registryExecutor() {
        return narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Party.class, NarrowedDomain.Society.class, NarrowedDomain.Guild.class,
                NarrowedDomain.Listed.class, NarrowedDomain.Registry.class, NarrowedDomain.Entry.class, NarrowedDomain.Audit.class);
    }

    private static void assertUnlabelledTypeRejected(final Neo4jExecutor executor, final Class<?> target, final Filter filter, final Class<?> unlabelled) {
        for (final Executable call : List.<Executable> of(() -> executor.count(target, List.of(filter)), () -> executor.loadAll(target, filter),
                () -> executor.loadAll(target, new Filters(filter)))) {
            final String message = assertThrows(UnsupportedOperationException.class, call).getMessage();
            assertTrue(message.endsWith("an unlabelled type: " + unlabelled.getName()), message);
        }
    }

    @Test
    public void disjunctionAcrossEndpointsRejectsNarrowerTypeThatAnAlternativeDoesNotFilter() {
        final Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Employee.class,
                NarrowedDomain.Contractor.class, NarrowedDomain.Knows.class, NarrowedDomain.Mentors.class);
        final Class<?> employee = NarrowedDomain.Employee.class;

        for (final Filters filters : List.of(new Filters(narrowedDirect("from", employee)).or(narrowedDirect("to", employee)),
                new Filters(narrowedDirect("from", employee)).or(narrowedPath(step("to", employee))),
                new Filters(narrowedDirect("to", employee)).or(narrowedDirect("from", employee)),
                new Filters(narrowedDirect("from", employee)).and(narrowedDirect("to", employee)).or(narrowedDirect("from", employee)),
                new Filters(narrowedDirect("to", employee)).or(narrowedDirect("from", employee)).and(narrowedDirect("to", employee)))) {
            assertThrows(UnsupportedOperationException.class, () -> executor.count(NarrowedDomain.Knows.class, filters));
            assertThrows(UnsupportedOperationException.class, () -> executor.loadAll(NarrowedDomain.Knows.class, filters));
        }
        // The type is narrower at the start only, which the second alternative does not filter.
        assertThrows(UnsupportedOperationException.class,
                () -> executor.count(NarrowedDomain.Mentors.class, new Filters(narrowedDirect("from", employee)).or(narrowedDirect("to", employee))));
        assertTrue(countStatements.isEmpty() && loadStatements.isEmpty());
    }

    @Test
    public void disjunctionAcrossEndpointsIsSentWhenLabelsExcludeNoAlternative() {
        final Class<?> person = NarrowedDomain.Person.class;
        final Class<?> employee = NarrowedDomain.Employee.class;
        final Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, person, employee, NarrowedDomain.Contractor.class,
                NarrowedDomain.Knows.class, NarrowedDomain.Mentors.class);

        // The declared types.
        assertTrue(countQuery(executor, NarrowedDomain.Knows.class, new Filters(narrowedDirect("from", person)).or(narrowedDirect("to", person)))
                .startsWith("MATCH (n:`Person`)-[r0:`KNOWS`]->(m:`Person`) WHERE ( n.`name` = $`from_name_0` OR m.`name` = $`to_name_1` )"));
        // One endpoint only.
        assertTrue(countQuery(executor, NarrowedDomain.Knows.class, new Filters(narrowedDirect("from", employee)).or(narrowedDirect("from", employee)))
                .startsWith("MATCH (n:`Employee`)-[r0:`KNOWS`]->(m) WHERE ( n.`name` = $`from_name_0` OR n.`name` = $`from_name_1` )"));
        // Every alternative filters the endpoint with the narrower type.
        assertTrue(countQuery(executor, NarrowedDomain.Mentors.class,
                new Filters(narrowedDirect("from", employee)).and(narrowedDirect("to", employee)).or(narrowedDirect("from", employee)))
                        .startsWith("MATCH (n:`Employee`)-[r0:`MENTORS`]->(m:`Employee`) WHERE ( n.`name` = $`from_name_0` OR n.`name` ="));

        // A subclass that has just the label of its superclass, and the only class that implements the declared interface.
        final Class<?> vip = NarrowedDomain.Vip.class;
        final Neo4jExecutor sharedLabel = narrowedExecutor(NarrowedDomain.Company.class, person, employee, vip, NarrowedDomain.Knows.class);
        countCaptured(sharedLabel, NarrowedDomain.Knows.class, new Filters(narrowedDirect("from", vip)).or(narrowedDirect("to", vip)));
        final Class<?> club = NarrowedDomain.Club.class;
        final Neo4jExecutor soleClub = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Party.class, club, NarrowedDomain.Invites.class);
        countCaptured(soleClub, NarrowedDomain.Invites.class, new Filters(narrowedDirect("from", club)).or(narrowedDirect("to", club)));
    }

    @Test
    public void subclassSharingSuperclassLabelIsAccepted() {
        Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Vip.class,
                NarrowedDomain.Knows.class);
        final Neo4jExecutor first = executor;
        assertThrows(StopException.class, () -> first.count(NarrowedDomain.Knows.class, List.of(narrowedPath("from", NarrowedDomain.Vip.class, "sponsored"))));
        assertTrue(countStatements.getLast().contains("MATCH (n)-[:`SPONSORS`]->(m0)"), countStatements::toString);

        executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Employee.class, NarrowedDomain.Vip.class,
                NarrowedDomain.Knows.class);
        final Neo4jExecutor second = executor;
        assertThrows(StopException.class, () -> second.count(NarrowedDomain.Knows.class, List.of(narrowedPath("to", NarrowedDomain.Vip.class, "sponsored"))));
        assertTrue(countStatements.getLast().contains("MATCH (n)-[:`SPONSORS`]->(m0)"), countStatements::toString);
    }

    @Test
    public void soleImplementationOfEndpointInterfaceIsAccepted() {
        Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Party.class, NarrowedDomain.Club.class,
                NarrowedDomain.Invites.class);
        final Neo4jExecutor singleImpl = executor;
        assertThrows(StopException.class,
                () -> singleImpl.count(NarrowedDomain.Invites.class, List.of(narrowedPath("from", NarrowedDomain.Club.class, "venue"))));
        assertTrue(countStatements.getLast().contains("MATCH (n)-[:`MEETS_AT`]->(m0)"), countStatements::toString);

        executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Party.class, NarrowedDomain.Club.class, NarrowedDomain.Team.class,
                NarrowedDomain.Invites.class);
        final Neo4jExecutor twoImpls = executor;
        assertThrows(UnsupportedOperationException.class,
                () -> twoImpls.count(NarrowedDomain.Invites.class, List.of(narrowedPath("from", NarrowedDomain.Club.class, "venue"))));
    }

    @Test
    public void stepTypeFromAnotherClassLoaderIsComparedByMapping() throws Exception {
        final Neo4jExecutor executor = narrowedExecutor(NarrowedDomain.Company.class, NarrowedDomain.Person.class, NarrowedDomain.Employee.class,
                NarrowedDomain.Contractor.class, NarrowedDomain.Knows.class);
        final ClassLoader copies = new ClassLoader(getClass().getClassLoader()) {
            @Override
            protected Class<?> loadClass(final String name, final boolean resolve) throws ClassNotFoundException {
                if (!name.equals(NarrowedDomain.Person.class.getName())) {
                    return super.loadClass(name, resolve);
                }
                try (InputStream in = getResourceAsStream(name.replace('.', '/') + ".class")) {
                    final byte[] bytes = in.readAllBytes();
                    return defineClass(name, bytes, 0, bytes.length);
                } catch (final IOException e) {
                    throw new ClassNotFoundException(name, e);
                }
            }
        };
        final Class<?> person = copies.loadClass(NarrowedDomain.Person.class.getName());
        assertNotSame(NarrowedDomain.Person.class, person);

        assertThrows(StopException.class, () -> executor.count(NarrowedDomain.Knows.class, List.of(narrowedPath("from", person, "owned"))));
        assertTrue(countStatements.getLast().contains("MATCH (n)-[:`OWNS`]->(m0)"), countStatements::toString);
    }

    // =========================================================================
    // Part 4: Neo4jFilters - distance comparison parameter indexing
    // =========================================================================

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

        countCaptured(pets, Pet.class, List.of(there));
        assertEquals(Map.of("lat", 4d, "lon", 5d, "distance", 6d), countParameters.getLast());
        assertNull(there.getOwnerEntityType());
    }

    @Test
    public void indexingDistanceParametersPreservesComparisonValueForCustomSessions() throws Exception {
        final DistanceFromPoint first = new DistanceFromPoint(1d, 2d, 3d);
        final DistanceFromPoint second = new DistanceFromPoint(4d, 5d, 6d);
        final List<Filter> copied = passedCountFilters(List.of(new Filter(new DistanceComparison(first)), new Filter(new DistanceComparison(second))));

        final var field = Filter.class.getDeclaredField("function");
        field.setAccessible(true);
        final FilterFunction<?> indexed = (FilterFunction<?>) field.get(copied.get(1));
        assertSame(second, indexed.getValue());
        assertEquals(Map.of("d1_lat", 4d, "d1_lon", 5d, "d1_distance", 6d), copied.get(1).parameters());
        assertEquals(Map.of("lat", 1d, "lon", 2d, "distance", 3d), copied.get(0).parameters());
    }

    @Test
    public void nativeDistanceFiltersDoNotRewriteStoredProperty() {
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
    public void mixedDistanceFiltersKeepQuotedNodeIdentifiersInCustomSessions() {
        final GeographicPoint2d point = new GeographicPoint2d(4, 5);
        final Filter nativePoint = new Filter("alternatePoint", NativeDistanceComparison.distanceComparisonFor(new DistanceFromNativePoint(point, 6)));
        final Filter geographic = new Filter(new DistanceComparison(new DistanceFromPoint(1d, 2d, 3d)));
        final Filter tag = new Filter("tag", ComparisonOperator.EQUALS, "available");
        final Filters mixed = geographic.and(nativePoint).and(tag).and(geographic).and(nativePoint);
        final List<Filter> copies = customSessionFilters(mixed);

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
    public void indexedNativeDistanceHandlesQuotedPointPropertyFromNewerOgmVersions() throws Exception {
        final NativeDistanceComparison quotedTemplate = mock(NativeDistanceComparison.class);
        when(quotedTemplate.expression(eq("node"), eq("point"), any())).thenReturn("point.distance($ogmPoint,node.`point`) < $distanceValue");
        final Class<?> indexedClass = Class.forName(Neo4jFilters.class.getName() + "$IndexedDistance");
        final var ctor = indexedClass.getDeclaredConstructor(FilterFunction.class, String.class);
        ctor.setAccessible(true);
        final FilterFunction<?> indexed = (FilterFunction<?>) ctor.newInstance(quotedTemplate, "d1_");

        assertEquals("point.distance($d1_ogmPoint,n.`my``loc`) < $d1_distanceValue", indexed.expression("n", "my`loc", name -> name));
    }

    // =========================================================================
    // Part 5: MappedFilter - paths, aliases, ignoreCase, names & converters
    // =========================================================================

    @Test
    public void nestedRelationshipPropertiesRespectSelectedDirection() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor knows = knowsExecutor();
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

    @Test
    public void deepNodeAndRelationshipPredicatesCannotShareAlias() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor networks = new Neo4jExecutor(
                new SessionFactory(driver, Network.class.getName(), KnowsPerson.class.getName(), Knows.class.getName()));
        final Filter edge = new Filter("since", ComparisonOperator.EQUALS, 2010);
        edge.setNestedPath(new Filter.NestedPathSegment("contacts", KnowsPerson.class), new Filter.NestedPathSegment("following", Knows.class));
        final Filter node = new Filter("since", ComparisonOperator.EQUALS, 2012);
        final Filter.NestedPathSegment branch = new Filter.NestedPathSegment("branches", Network.class);
        node.setNestedPath(branch, new Filter.NestedPathSegment("following", Network.class));

        for (final Filters filters : List.of(node.and(edge), edge.and(node))) {
            assertThrows(UnsupportedOperationException.class, () -> networks.count(Network.class, filters));
            assertThrows(UnsupportedOperationException.class, () -> networks.loadAll(Network.class, filters, 0));
        }
        node.setNestedPath(branch, branch);
        assertThrows(UnsupportedOperationException.class, () -> networks.count(Network.class, node.and(edge)));
        verifyNoInteractions(request);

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
    public void pathThroughRelationshipMustContinueToOtherEndpoint() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor people = knowsExecutor();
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
    public void undirectedPathThroughRelationshipEntityIsRejected() {
        final Neo4jExecutor people = new Neo4jExecutor(
                new SessionFactory(driver, UndirectedKnowsPerson.class.getName(), KnowsPerson.class.getName(), Knows.class.getName()));
        final Filter throughUndirected = new Filter("name", ComparisonOperator.EQUALS, "Ann");
        throughUndirected.setNestedPath(new Filter.NestedPathSegment("connections", Knows.class), new Filter.NestedPathSegment("to", KnowsPerson.class));

        assertThrows(UnsupportedOperationException.class, () -> people.count(UndirectedKnowsPerson.class, List.of(throughUndirected)));
        assertThrows(UnsupportedOperationException.class, () -> people.loadAll(UndirectedKnowsPerson.class, throughUndirected, 0));
        verifyNoInteractions(request);
    }

    @Test
    public void relationshipPathCannotRequireTwoTypesForSameEdge() {
        final Neo4jExecutor networks = new Neo4jExecutor(
                new SessionFactory(driver, Network.class.getName(), KnowsPerson.class.getName(), Knows.class.getName()));
        final Filter edge = new Filter("since", ComparisonOperator.EQUALS, 2010);
        edge.setNestedPath(new Filter.NestedPathSegment("branches", Network.class), new Filter.NestedPathSegment("mismatched", Knows.class));
        assertThrows(IllegalArgumentException.class, () -> networks.count(Network.class, List.of(edge)));
        assertThrows(IllegalArgumentException.class, () -> networks.loadAll(Network.class, edge, 0));
        verifyNoInteractions(request);
    }

    @Test
    public void explicitFilterOwnerSuppliesEndpointMetadataForCountsAndLoads() {
        captureCountQueries();
        captureRelationshipLoads();
        final Neo4jExecutor pets = new Neo4jExecutor(new SessionFactory(driver, Owner.class.getName(), Pet.class.getName(), Vet.class.getName(),
                Adoption.class.getName(), MixedAdoption.class.getName()));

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
    public void invalidRelationshipEndpointsFailBeforeSendingQuery() {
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

        final Filter path = adoptionVetAge();
        path.setNestedPropertyName("pet");
        path.setNestedPropertyType(Pet.class);
        assertThrows(IllegalArgumentException.class, () -> pets.count(Adoption.class, List.of(path)));
        assertThrows(IllegalArgumentException.class, () -> pets.loadAll(Adoption.class, path));
        verifyNoInteractions(request);
    }

    @Test
    public void allNestedStepsAreValidatedAgainstOwnClassBeforeDispatch() {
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
    public void storedPropertyNamesComeFromOwnerOfEachField() {
        captureCountQueries();
        final Neo4jExecutor pets = petExecutor();

        final String query = countQuery(pets, Owner.class, new Filters().add(eqFilter("title", "t")).and(nested("pets", Pet.class, eqFilter("title", "p"))));

        assertTrue(query.contains("MATCH (n:" + OWNER_LABEL + ") WHERE n.`owner_title` = $`owner_title_0` MATCH (m0:" + PET_LABEL
                + ") WHERE m0.`pet_title` = $`pets_pet_title_1`"), query);
        assertEquals(Map.of("owner_title_0", "t", "pets_pet_title_1", "p"), countParameters.getLast());
    }

    @Test
    public void nestedPropertyNamesComeFromFilteredNodeForBothCountAndLoad() {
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
    public void ambiguousCaseInsensitivePathsFailBeforeOgmCanBindWrongRelationship() {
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
    public void ordinaryBackslashesAndUnicodeInMappedNamesReachCypherAndParameterMap() {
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

        // Trailing backslash has no following escape character and stays literal.
        final Filter trailing = new Filter("trailing\\", ComparisonOperator.EQUALS, "ok");
        countCaptured(pets, Pet.class, List.of(trailing));
        assertTrue(countStatements.getLast().contains("n.`trailing\\` = $`trailing\\_0`"), countStatements::getLast);
        assertEquals(Map.of("trailing\\_0", "ok"), countParameters.getLast());

        // Custom FilterFunction on a backtick-containing graph property delegates directly to the function.
        final Filter customOnBacktick = new Filter("nickname", new TrimmedIn<>(List.of("rex")));
        countCaptured(pets, Pet.class, List.of(customOnBacktick));
        assertTrue(countStatements.getLast().contains("trim(n.`pet`name`) IN $`pet`name_0`"), countStatements::getLast);
        assertEquals(Map.of("pet`name_0", List.of("db-rex")), countParameters.getLast());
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
    public void mappedRootFiltersHonorExplicitOwnerAndConverter() {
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

    @Test
    public void nestedPropertyConvertersSurviveRootFieldsWithSameName() {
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
    public void mappedArrayAndCollectionEqualityUsesWholeProperty() {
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

    @Test
    public void convertedMembershipValuesKeepOuterList() {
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
    public void containsAnyRequiresCollectionOnGraphSideOfCollectionConverter() {
        final Neo4jExecutor pets = petExecutor();
        for (final String property : List.of("tags", "photo")) {
            final Object value = property.equals("tags") ? List.of("a", "b") : new byte[] { 1, 2 };
            final Filter filter = new Filter(property, new ContainsAnyComparison(value));
            assertThrows(IllegalArgumentException.class, () -> pets.count(Pet.class, List.of(filter)));
            assertThrows(IllegalArgumentException.class, () -> pets.loadAll(Pet.class, filter, 0));
        }

        // Converter returning null is rejected just like a scalar graph value.
        final Filter nullReturningConverter = new Filter("states", new ContainsAnyComparison(List.of(PetState.AVAILABLE)));
        nullReturningConverter.setPropertyConverter(new AttributeConverter<List<PetState>, Object>() {
            @Override
            public Object toGraphProperty(final List<PetState> value) {
                return null;
            }

            @Override
            public List<PetState> toEntityAttribute(final Object value) {
                return null;
            }
        });
        assertThrows(IllegalArgumentException.class, () -> pets.count(Pet.class, List.of(nullReturningConverter)));
        verifyNoInteractions(request);

        // Converter returning an Iterable<?> is accepted for ContainsAny.
        captureCountQueries();
        final Filter iterableReturningConverter = new Filter("states", new ContainsAnyComparison(List.of(PetState.AVAILABLE)));
        iterableReturningConverter.setPropertyConverter(new AttributeConverter<List<PetState>, List<String>>() {
            @Override
            public List<String> toGraphProperty(final List<PetState> value) {
                return value.stream().map(s -> "ENUM-" + s.name()).toList();
            }

            @Override
            public List<PetState> toEntityAttribute(final List<String> value) {
                return List.of();
            }
        });
        countCaptured(pets, Pet.class, List.of(iterableReturningConverter));
        assertEquals(Map.of("states_0", List.of("ENUM-AVAILABLE")), countParameters.getLast());
    }

    @Test
    public void nullCandidatesAndContainsAnyPreserveNullForConvertedProperties() {
        captureCountQueries();
        captureLoadQueries();
        final Neo4jExecutor pets = petExecutor();

        final Filter negatedInNull = new Filter("status", new PropertyComparison(ComparisonOperator.IN, null));
        negatedInNull.setNegated(true);
        countCaptured(pets, Pet.class, List.of(negatedInNull));
        pets.loadAll(Pet.class, negatedInNull, 0);
        for (final Map<String, Object> params : List.of(countParameters.getLast(), loadParameters.getLast())) {
            assertEquals(1, params.size());
            assertTrue(params.containsKey("status_0"), params::toString);
            assertNull(params.get("status_0"));
        }

        final Filter scalarContainsNull = new Filter("tag", new ContainsAnyComparison(null));
        countCaptured(pets, Pet.class, List.of(scalarContainsNull));
        pets.loadAll(Pet.class, scalarContainsNull, 0);
        for (final Map<String, Object> params : List.of(countParameters.getLast(), loadParameters.getLast())) {
            assertEquals(1, params.size());
            assertTrue(params.containsKey("stored_tag_0"), params::toString);
            assertNull(params.get("stored_tag_0"));
        }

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

        final Iterable<String> singleUse = () -> List.of("ready", "waiting").iterator();
        final Filter iterableIn = new Filter("status", ComparisonOperator.IN, singleUse);
        countCaptured(pets, Pet.class, List.of(iterableIn));
        assertEquals(Map.of("status_0", List.of("db-ready", "db-waiting")), countParameters.getLast());
    }

    @Test
    public void customFunctionsUseMappedPropertyAndConverterForEachNestedFilter() {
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

        // Non-collection arguments passed to the transformer fall back to OGM's default transformer.
        final Filter mixedArgs = new Filter("photo", new TrimmedIn<>(Arrays.asList(new byte[] { 1, 2 }, null)));
        countCaptured(pets, Pet.class, List.of(mixedArgs));
        assertEquals(Map.of("photo_0", List.of("AQI=", List.of())), countParameters.getLast());
    }

    // =========================================================================
    // Helpers and local fixtures
    // =========================================================================

    private Neo4jExecutor nativeExecutor() {
        return new Neo4jExecutor(new SessionFactory(driver, NativeIdNode.class.getName()));
    }

    private Neo4jExecutor petExecutor() {
        return new Neo4jExecutor(new SessionFactory(driver, Owner.class.getName(), Pet.class.getName(), Vet.class.getName(), Adoption.class.getName()));
    }

    private Neo4jExecutor mixedAdoptionExecutor() {
        return new Neo4jExecutor(new SessionFactory(driver, Owner.class.getName(), Pet.class.getName(), Vet.class.getName(), MixedAdoption.class.getName()));
    }

    private Neo4jExecutor knowsExecutor() {
        return new Neo4jExecutor(new SessionFactory(driver, KnowsPerson.class.getName(), Knows.class.getName()));
    }

    private Neo4jExecutor capturingLoadExecutor() {
        captureLoadQueries();
        return new Neo4jExecutor(new SessionFactory(driver, RenamedNode.class.getName(), PlainNameNode.class.getName(), NativeIdNode.class.getName()));
    }

    private Neo4jExecutor narrowedExecutor(final Class<?>... domain) {
        captureCountQueries();
        captureRelationshipLoads();
        return new Neo4jExecutor(new SessionFactory(driver, Stream.of(domain).map(Class::getName).toArray(String[]::new)));
    }

    private void captureCountQueries() {
        when(request.execute(any(RestModelRequest.class))).thenAnswer(invocation -> {
            final RestModelRequest countRequest = invocation.getArgument(0);
            countStatements.add(countRequest.getStatement());
            countParameters.add(new LinkedHashMap<>(countRequest.getParameters()));
            throw new StopException("captured");
        });
    }

    private void captureLoadQueries() {
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(invocation -> {
            final GraphModelRequest graphRequest = invocation.getArgument(0);
            loadStatements.add(graphRequest.getStatement());
            loadParameters.add(new LinkedHashMap<>(graphRequest.getParameters()));
            return responseOf();
        });
    }

    private void captureRelationshipLoads() {
        when(request.execute(any(GraphRowListModelRequest.class))).thenAnswer(invocation -> {
            loadStatements.add(invocation.<GraphRowListModelRequest> getArgument(0).getStatement());
            throw new StopException("captured");
        });
    }

    private static void countCaptured(final Neo4jExecutor target, final Class<?> targetClass, final Iterable<Filter> filters) {
        assertThrows(StopException.class, () -> target.count(targetClass, filters));
    }

    private String countQuery(final Neo4jExecutor target, final Class<?> targetClass, final Iterable<Filter> filters) {
        countCaptured(target, targetClass, filters);
        return countStatements.getLast();
    }

    private void assertRendersLikeFiltersObject(final Neo4jExecutor target, final Class<?> targetClass, final String name,
            final Supplier<List<Filter>> filters) {
        final int first = countStatements.size();
        final List<Filter> plain = filters.get();

        countCaptured(target, targetClass, plain);
        countCaptured(target, targetClass, new Filters(filters.get()));

        assertEquals(countStatements.get(first + 1), countStatements.get(first), name);
        assertEquals(countParameters.get(first + 1), countParameters.get(first), name);
        assertEquals(plain.size(), countParameters.get(first + 1).size(), name + ": " + countParameters.get(first + 1));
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

    private static List<Filter> passedCountFilters(final Iterable<Filter> filters) {
        final SessionFactory factory = mock(SessionFactory.class);
        final Session session = mock(Session.class);
        when(factory.openSession()).thenReturn(session);
        final List<Filter> passed = new ArrayList<>();
        when(session.count(eq(Object.class), any())).thenAnswer(invocation -> {
            final Iterable<Filter> argument = invocation.getArgument(1);
            argument.forEach(passed::add);
            return 7L;
        });
        assertEquals(7L, new Neo4jExecutor(factory).count(Object.class, filters));
        return passed;
    }

    private static Iterable<Filter> singleUse(final List<Filter> filters) {
        final AtomicBoolean opened = new AtomicBoolean();
        final Iterator<Filter> iterator = filters.iterator();
        return () -> {
            assertTrue(opened.compareAndSet(false, true), "The input iterable must only be opened once");
            return iterator;
        };
    }

    private static Filter eqFilter(final String property, final Object value) {
        return new Filter(property, ComparisonOperator.EQUALS, value);
    }

    private static Filter negated(final Filter filter) {
        filter.setNegated(true);
        return filter;
    }

    private static Filter deepNested(final Filter filter) {
        filter.setNestedPath(new Filter.NestedPathSegment("pets", Pet.class), new Filter.NestedPathSegment("vet", Vet.class));
        return filter;
    }

    private static Filter ownerVetAge(final int age) {
        return deepNested(eqFilter("age", age));
    }

    private static Filter adoptionVetAge() {
        final Filter vet = new Filter("age", ComparisonOperator.EQUALS, 3);
        vet.setNestedPath(new Filter.NestedPathSegment("pet", Pet.class), new Filter.NestedPathSegment("vet", Vet.class));
        return vet;
    }

    private static Filter personName(final String endpoint, final String name, final boolean path) {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, name);
        if (path) {
            filter.setNestedPath(new Filter.NestedPathSegment(endpoint, KnowsPerson.class));
            return filter;
        }
        return nested(endpoint, KnowsPerson.class, filter);
    }

    private static Filter narrowedPath(final String endpoint, final Class<?> type, final String field) {
        return narrowedPath(endpoint, type, field, NarrowedDomain.Company.class);
    }

    private static Filter narrowedPath(final String endpoint, final Class<?> type, final String field, final Class<?> target) {
        return narrowedPath(step(endpoint, type), step(field, target));
    }

    private static Filter narrowedPath(final Filter.NestedPathSegment... steps) {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "x");
        filter.setNestedPath(steps);
        return filter;
    }

    private static Filter.NestedPathSegment step(final String field, final Class<?> type) {
        return new Filter.NestedPathSegment(field, type);
    }

    private static Filter narrowedDirect(final String endpoint, final Class<?> type) {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "y");
        filter.setNestedPropertyName(endpoint);
        filter.setNestedPropertyType(type);
        return filter;
    }

    private static Object graphValue(final Object value) {
        return value instanceof final Object[] array ? Arrays.asList(array) : value;
    }

    private static final class CustomFilter extends Filter {
        CustomFilter(final String propertyName, final ComparisonOperator operator, final Object value) {
            super(propertyName, operator, value);
        }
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

    @NodeEntity
    public static class FriendNode {
        @Id
        @GeneratedValue
        Long id;
        Integer age;
        @Relationship(type = "KNOWS")
        List<FriendNode> friends;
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

    @NodeEntity
    public static class UndirectedKnowsPerson {
        @Id
        @GeneratedValue
        Long id;
        String name;
        @Relationship(type = "KNOWS", direction = Relationship.Direction.UNDIRECTED)
        List<Knows> connections;
    }

    /**
     * Relationship entity whose start/end fields carry contrary {@code @Relationship} directions
     * (OGM gives {@code @StartNode}/{@code @EndNode} precedence), plus an extra {@code OUTGOING}
     * relationship field that joins the start-node group.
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

    /** Domain hierarchy used for narrowed-endpoint multi-hop validation tests. */
    public static final class NarrowedDomain {
        private NarrowedDomain() {
        }

        @NodeEntity(label = "Company")
        public static class Company {
            @Id
            @GeneratedValue
            Long id;
            String name;
        }

        @NodeEntity(label = "Person")
        public static class Person {
            @Id
            @GeneratedValue
            Long id;
            String name;
            @Relationship(type = "OWNS")
            Company owned;
        }

        @NodeEntity(label = "Employee")
        public static class Employee extends Person {
            @Relationship(type = "WORKS_FOR")
            Company company;
        }

        @NodeEntity(label = "Contractor")
        public static class Contractor extends Person {
            @Relationship(type = "WORKS_FOR")
            Company client;
        }

        @NodeEntity(label = "Firm")
        public static class Firm extends Company {
            @Relationship(type = "WORKS_FOR", direction = Relationship.Direction.INCOMING)
            List<Person> staff;
        }

        @NodeEntity(label = "Shop")
        public static class Shop extends Company {
            @Relationship(type = "WORKS_FOR", direction = Relationship.Direction.INCOMING)
            List<Employee> staff;
            @Relationship(type = "VISITS", direction = Relationship.Direction.INCOMING)
            List<Person> visitors;
        }

        @RelationshipEntity(type = "WORKS_FOR")
        public static class Job {
            @Id
            @GeneratedValue
            Long id;
            @StartNode
            Person worker;
            @EndNode
            Company employer;
        }

        @NodeEntity(label = "Person")
        public static class Vip extends Person {
            @Relationship(type = "SPONSORS")
            Company sponsored;
        }

        @NodeEntity(label = "Party")
        public interface Party {
        }

        @NodeEntity(label = "Club")
        public static class Club implements Party {
            @Id
            @GeneratedValue
            Long id;
            String name;
            @Relationship(type = "MEETS_AT")
            Company venue;
        }

        @NodeEntity(label = "Team")
        public static class Team implements Party {
            @Id
            @GeneratedValue
            Long id;
            String name;
            @Relationship(type = "MEETS_AT")
            Company office;
        }

        public abstract static class Society implements Party {
            @Id
            @GeneratedValue
            Long id;
            String name;
            @Relationship(type = "FOUNDED_IN")
            Company founder;
        }

        @NodeEntity(label = "Guild")
        public static class Guild extends Society {
        }

        @NodeEntity(label = "Union")
        public static class Union implements Party {
            @Id
            @GeneratedValue
            Long id;
            String name;
            @Relationship(type = "FOUNDED_IN")
            Company founder;
        }

        @NodeEntity(label = "Client")
        public static class Client extends Person {
            @Relationship(type = "ADVISED_BY")
            Advisor advisor;
            @Relationship(type = "TALKS_TO", direction = Relationship.Direction.UNDIRECTED)
            Advisor contact;
            @Relationship(type = "USES")
            Company supplier;
            @Relationship(type = "PAYS")
            Company creditor;
        }

        @NodeEntity(label = "Advisor")
        public static class Advisor extends Person {
            @Relationship(type = "ADVISED_BY", direction = Relationship.Direction.INCOMING)
            List<Client> clients;
            @Relationship(type = "USES")
            Tool tool;
        }

        @NodeEntity(label = "Boss")
        public static class Boss extends Person {
            @Relationship(type = "ADVISED_BY")
            Advisor advisor;
            @Relationship(type = "TALKS_TO")
            List<Advisor> contacts;
            @Relationship(type = "USES")
            Company supplier;
        }

        @NodeEntity(label = "Tool")
        public static class Tool {
            @Id
            @GeneratedValue
            Long id;
            String name;
        }

        @RelationshipEntity(type = "INVITES")
        public static class Invites {
            @Id
            @GeneratedValue
            Long id;
            @StartNode
            Party from;
            @EndNode
            Party to;
        }

        @RelationshipEntity(type = "KNOWS")
        public static class Knows {
            @Id
            @GeneratedValue
            Long id;
            @StartNode
            Person from;
            @EndNode
            Person to;
        }

        @RelationshipEntity(type = "MENTORS")
        public static class Mentors {
            @Id
            @GeneratedValue
            Long id;
            @StartNode
            Person from;
            @EndNode
            Employee to;
        }

        public abstract static class Order implements Party {
            @Id
            @GeneratedValue
            Long id;
            @Relationship(type = "FUNDED_BY")
            Company patron;
        }

        @NodeEntity(label = "Lodge")
        public static class Lodge extends Order {
        }

        public interface Listed {
        }

        @NodeEntity(label = "Registry")
        public static class Registry implements Listed {
            @Id
            @GeneratedValue
            Long id;
            String name;
            @Relationship(type = "LISTS")
            List<Society> societies;
            @Relationship(type = "ENTERED")
            List<Entry> entries;
        }

        @RelationshipEntity(type = "ENTERED")
        public static class Entry {
            @Id
            @GeneratedValue
            Long id;
            @StartNode
            Registry from;
            @EndNode
            Society to;
        }

        @RelationshipEntity(type = "AUDITED")
        public static class Audit {
            @Id
            @GeneratedValue
            Long id;
            @StartNode
            Listed from;
            @EndNode
            Registry to;
        }

        @NodeEntity(label = "Worker")
        public static class Worker extends Person {
            @Relationship(type = "WORKS_FOR")
            Job job;
        }

        @RelationshipEntity(type = "WORKS_FOR")
        public static class ToolJob {
            @Id
            @GeneratedValue
            Long id;
            @StartNode
            Tool worker;
            @EndNode
            Tool employer;
        }
    }
}
