package com.landawn.abacus.da.neo4j;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.ogm.cypher.ComparisonOperator;
import org.neo4j.ogm.cypher.Filter;
import org.neo4j.ogm.cypher.Filters;
import org.neo4j.ogm.driver.Driver;
import org.neo4j.ogm.request.Request;
import org.neo4j.ogm.request.RestModelRequest;
import org.neo4j.ogm.session.SessionFactory;
import org.neo4j.ogm.transaction.AbstractTransaction;

import com.landawn.abacus.da.neo4j.Neo4jExecutorDeepReview2026OgmContractTest.Adoption;
import com.landawn.abacus.da.neo4j.Neo4jExecutorDeepReview2026OgmContractTest.Owner;
import com.landawn.abacus.da.neo4j.Neo4jExecutorDeepReview2026OgmContractTest.Pet;
import com.landawn.abacus.da.neo4j.Neo4jExecutorDeepReview2026OgmContractTest.Vet;

/**
 * Pins how {@link Neo4jExecutor#count(Class, Iterable)} renders Boolean operators for the copies that {@link Neo4jFilters}
 * prepares (2026-12-16b review): the operators form one Cypher expression in which {@code AND} binds more tightly than
 * {@code OR} (as the {@code loadAll(Class, Filters)} Javadoc now states), negation, {@code IN}/{@code IS NULL}/{@code LIKE}
 * alternatives on one path, deep paths with the same route, endpoint alternatives of a relationship entity, and stored
 * {@code @Property} names on the root and on a nested node. Runs against a real OGM {@code SessionFactory} with a mocked
 * {@link Driver}; each count query is captured and aborted before a result is read.
 */
public class Neo4jFiltersDeepReview1216bTest {

    private static final String OWNER = "`Neo4jExecutorDeepReview2026OgmContractTest$Owner`";
    private static final String PET = "`Neo4jExecutorDeepReview2026OgmContractTest$Pet`";
    private static final String VET = "`Neo4jExecutorDeepReview2026OgmContractTest$Vet`";

    private static final class Captured extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    private Request request;
    private final List<String> statements = new ArrayList<>();
    private final List<Map<String, Object>> parameters = new ArrayList<>();
    private Neo4jExecutor executor;

    @BeforeEach
    public void setUp() {
        final Driver driver = mock(Driver.class);
        when(driver.getTypeSystem()).thenCallRealMethod();
        when(driver.requiresTransaction()).thenReturn(true);
        when(driver.getTransactionFactorySupplier()).thenReturn(manager -> (type, bookmarks) -> new AbstractTransaction(manager) {
            @Override
            protected void rollback0() {
            }

            @Override
            protected void commit0() {
            }
        });
        when(driver.getExceptionTranslator()).thenReturn(e -> e instanceof RuntimeException ? (RuntimeException) e : new RuntimeException(e));
        request = mock(Request.class);
        when(driver.request(any())).thenReturn(request);
        when(request.execute(any(RestModelRequest.class))).thenAnswer(invocation -> {
            final RestModelRequest countRequest = invocation.getArgument(0);
            statements.add(countRequest.getStatement());
            parameters.add(new LinkedHashMap<>(countRequest.getParameters()));
            throw new Captured();
        });

        executor = new Neo4jExecutor(new SessionFactory(driver, Owner.class.getName(), Pet.class.getName(), Vet.class.getName(), Adoption.class.getName()));
    }

    private String count(final Class<?> targetClass, final Iterable<Filter> filters) {
        assertThrows(Captured.class, () -> executor.count(targetClass, filters));
        return statements.getLast();
    }

    private static Filter nested(final String name, final Class<?> type, final Filter filter) {
        filter.setNestedPropertyName(name);
        filter.setNestedPropertyType(type);
        return filter;
    }

    private static Filter eq(final String property, final Object value) {
        return new Filter(property, ComparisonOperator.EQUALS, value);
    }

    private static Filter negated(final Filter filter) {
        filter.setNegated(true);
        return filter;
    }

    private static Filter vetAge(final int age) {
        final Filter filter = eq("age", age);
        filter.setNestedPath(new Filter.NestedPathSegment("pets", Pet.class), new Filter.NestedPathSegment("vet", Vet.class));
        return filter;
    }

    /** a.or(b).and(c) is a OR (b AND c): the operators are not applied left to right. */
    @Test
    public void rootOperatorsFormOneCypherExpressionWithAndBindingTighterThanOr() {
        final String query = count(Owner.class, new Filters().add(eq("name", "a")).or(eq("age", 1)).and(eq("status", "c")));

        assertTrue(query.contains("MATCH (n:" + OWNER + ") WHERE n.`name` = $`name_0` OR n.`age` = $`age_1` AND n.`status` = $`status_2` WITH n"), query);
        assertEquals(Map.of("name_0", "a", "age_1", 1, "status_2", "c"), parameters.getLast());
    }

    @Test
    public void negatedRootFilterKeepsItsOperator() {
        final String query = count(Owner.class, new Filters().add(negated(eq("name", "a"))).or(eq("age", 1)));

        assertTrue(query.contains("WHERE NOT(n.`name` = $`name_0` ) OR n.`age` = $`age_1` WITH n"), query);
    }

    /** IN keeps its candidate list, IS NULL binds no parameter, LIKE is converted, all in the one WHERE of their path. */
    @Test
    public void alternativesOnOneNestedPathShareOneWhereClause() {
        final String query = count(Owner.class,
                new Filters().add(nested("pets", Pet.class, new Filter("name", ComparisonOperator.IN, List.of("x", "y"))))
                        .or(nested("PETS", Pet.class, new Filter("title", ComparisonOperator.IS_NULL)))
                        .or(nested("pets", Pet.class, new Filter("age", ComparisonOperator.LESS_THAN, 3))));

        assertTrue(query.contains("MATCH (m0:" + PET + ") WHERE m0.`name` IN $`pets_name_0` OR m0.`pet_title` IS NULL OR m0.`age` < $`pets_age_2`"
                + " MATCH (n)-[:`OWNS`]->(m0) WITH DISTINCT n"), query);
        assertEquals(1, query.split("`OWNS`", -1).length - 1, query);
        assertEquals(Map.of("pets_name_0", List.of("x", "y"), "pets_age_2", 3), parameters.getLast());
    }

    @Test
    public void alternativesOnTheSameDeepPathShareTheTerminalWhereClause() {
        final String query = count(Owner.class, new Filters().add(vetAge(1)).or(vetAge(2)));

        assertTrue(
                query.contains(
                        "MATCH (m0:" + VET + ") WHERE m0.`age` = $`age_0` OR m0.`age` = $`age_1` MATCH (n)-[:`OWNS`]->(:" + PET + ")-[:`TREATED_BY`]->(m0)"),
                query);
        assertEquals(Map.of("age_0", 1, "age_1", 2), parameters.getLast());
    }

    /** OR across the root and a nested path, or across two paths, cannot be expressed by OGM's conjoined MATCH clauses. */
    @Test
    public void disjunctionAcrossPathsIsRejectedWhereverTheOrAppears() {
        final List<Filters> rejected = List.of(
                new Filters().add(nested("pets", Pet.class, eq("name", "x"))).and(eq("age", 1)).and(eq("name", "y")).or(eq("status", "z")),
                new Filters().add(eq("age", 1)).or(eq("name", "y")).and(eq("status", "z")).and(nested("pets", Pet.class, eq("name", "x"))),
                new Filters().add(nested("pets", Pet.class, eq("name", "x"))).or(nested("pets", Pet.class, eq("age", 2))).and(vetAge(3)));

        for (final Filters filters : rejected) {
            assertThrows(UnsupportedOperationException.class, () -> executor.count(Owner.class, filters));
            assertThrows(UnsupportedOperationException.class, () -> executor.loadAll(Owner.class, filters));
        }
        assertTrue(statements.isEmpty(), statements::toString);
    }

    /** NOT(pet) OR (owner AND pet): the conjunction stays together when the start-node alternative moves first. */
    @Test
    public void negatedEndpointAlternativeKeepsTheOtherConjunctionTogether() {
        final String query = count(Adoption.class,
                new Filters().add(negated(nested("pet", Pet.class, eq("name", "rex"))))
                        .or(nested("owner", Owner.class, eq("name", "bob")))
                        .and(nested("pet", Pet.class, eq("age", 2))));

        assertTrue(query.contains("MATCH (n:" + OWNER + ")-[r0:`ADOPTED`]->(m:" + PET
                + ") WHERE ( n.`name` = $`owner_name_0` AND m.`age` = $`pet_age_1` OR NOT(m.`name` = $`pet_name_2` ) )"), query);
        assertEquals(Map.of("owner_name_0", "bob", "pet_age_1", 2, "pet_name_2", "rex"), parameters.getLast());
    }

    /** (owner.name AND pet.name) OR owner.age: a start-only alternative is moved before the mixed conjunction. */
    @Test
    public void startOnlyAlternativeMovesBeforeTheMixedConjunction() {
        final String query = count(Adoption.class,
                new Filters().add(nested("owner", Owner.class, eq("name", "a")))
                        .and(nested("pet", Pet.class, eq("name", "b")))
                        .or(nested("owner", Owner.class, eq("age", 3))));

        assertTrue(query.contains("WHERE ( n.`age` = $`owner_age_0` OR n.`name` = $`owner_name_1` AND m.`name` = $`pet_name_2` )"), query);
        assertEquals(Map.of("owner_age_0", 3, "owner_name_1", "a", "pet_name_2", "b"), parameters.getLast());
    }

    @Test
    public void relationshipPropertyAlternativesKeepTheirOrderAndPrecedence() {
        final String query = count(Adoption.class, new Filters().add(eq("years", 1)).or(eq("years", 2)).and(eq("title", "x")));

        assertTrue(query.contains("WHERE r0.`years` = $`years_0` OR r0.`years` = $`years_1` AND r0.`adoption_title` = $`adoption_title_2`"), query);
    }

    @Test
    public void relationshipPropertyConjoinedWithBothEndpoints() {
        final String query = count(Adoption.class,
                new Filters().add(nested("pet", Pet.class, eq("name", "b"))).and(eq("years", 2)).and(nested("owner", Owner.class, eq("age", 3))));

        assertTrue(query.contains("WHERE ( n.`age` = $`owner_age_0` AND m.`name` = $`pet_name_1` ) AND r0.`years` = $`years_2`"), query);
    }

    /** Each @Property name comes from the class that owns the compared field: the root's or the nested node's. */
    @Test
    public void storedPropertyNamesComeFromTheOwnerOfEachField() {
        final String query = count(Owner.class, new Filters().add(eq("title", "t")).and(nested("pets", Pet.class, eq("title", "p"))));

        assertTrue(
                query.contains(
                        "MATCH (n:" + OWNER + ") WHERE n.`owner_title` = $`owner_title_0` MATCH (m0:" + PET + ") WHERE m0.`pet_title` = $`pets_pet_title_1`"),
                query);
        assertEquals(Map.of("owner_title_0", "t", "pets_pet_title_1", "p"), parameters.getLast());
    }
}
