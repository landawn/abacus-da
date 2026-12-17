package com.landawn.abacus.da.neo4j;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.ogm.cypher.BooleanOperator;
import org.neo4j.ogm.cypher.ComparisonOperator;
import org.neo4j.ogm.cypher.Filter;
import org.neo4j.ogm.cypher.Filters;
import org.neo4j.ogm.driver.Driver;
import org.neo4j.ogm.metadata.MetaData;
import org.neo4j.ogm.request.GraphRowListModelRequest;
import org.neo4j.ogm.request.Request;
import org.neo4j.ogm.request.RestModelRequest;
import org.neo4j.ogm.session.Session;
import org.neo4j.ogm.session.SessionFactory;
import org.neo4j.ogm.transaction.AbstractTransaction;

import com.landawn.abacus.da.neo4j.Neo4jExecutorDeepReview2026OgmContractTest.Adoption;
import com.landawn.abacus.da.neo4j.Neo4jExecutorDeepReview2026OgmContractTest.Owner;
import com.landawn.abacus.da.neo4j.Neo4jExecutorDeepReview2026OgmContractTest.Pet;

/** Checks that relationship filters use the mapping of the session that generates the Cypher. */
public class Neo4jExecutorFix11Test {

    private static final String PREFIX = Neo4jExecutorDeepReview2026OgmContractTest.class.getName() + "$";

    private static final class StopException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        StopException(final String message) {
            super(message);
        }
    }

    private final List<String> countStatements = new ArrayList<>();
    private final List<String> loadStatements = new ArrayList<>();
    private Driver driver;

    @BeforeEach
    public void setUp() {
        driver = mock(Driver.class);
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

        final Request request = mock(Request.class);
        when(driver.request(any())).thenReturn(request);
        // Capture the statement of every count and load query, then abort it before a result is read.
        when(request.execute(any(RestModelRequest.class))).thenAnswer(invocation -> {
            countStatements.add(((RestModelRequest) invocation.getArgument(0)).getStatement());

            throw new StopException("captured");
        });
        when(request.execute(any(GraphRowListModelRequest.class))).thenAnswer(invocation -> {
            loadStatements.add(((GraphRowListModelRequest) invocation.getArgument(0)).getStatement());

            throw new StopException("captured");
        });
    }

    private SessionFactory petFactory() {
        return new SessionFactory(driver, PREFIX + "Owner", PREFIX + "Pet", PREFIX + "Vet", PREFIX + "Adoption");
    }

    private static Filter nested(final String nestedPropertyName, final Class<?> nestedPropertyType, final Filter filter) {
        filter.setNestedPropertyName(nestedPropertyName);
        filter.setNestedPropertyType(nestedPropertyType);

        return filter;
    }

    /**
     * Counts and loads {@link Adoption} with the ordinary chain {@code [years > 1, AND owner.name = 'bob']} and checks that
     * the caller's filters are left as they were (copies were sent).
     */
    private void countAndLoad(final Neo4jExecutor executor) {
        final Filter years = new Filter("years", ComparisonOperator.GREATER_THAN, 1);
        final Filter ownerName = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Filters callers = new Filters().add(years).and(ownerName);

        assertThrows(StopException.class, () -> executor.count(Adoption.class, callers));
        assertThrows(StopException.class, () -> executor.loadAll(Adoption.class, callers, 1));
        // a plain list, and an end-node filter
        final Filter petName = nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        petName.setBooleanOperator(BooleanOperator.AND);
        assertThrows(StopException.class, () -> executor.count(Adoption.class, List.of(new Filter("years", ComparisonOperator.GREATER_THAN, 1), petName)));

        assertAll(() -> assertEquals(BooleanOperator.NONE, years.getBooleanOperator()), () -> assertEquals(BooleanOperator.AND, ownerName.getBooleanOperator()),
                () -> assertNull(ownerName.getOwnerEntityType()), () -> assertNull(years.getOwnerEntityType()));
    }

    private void assertNormalized() {
        assertAll(() -> assertEquals(2, countStatements.size()), () -> assertEquals(1, loadStatements.size()),
                () -> assertTrue(countStatements.get(0).contains("WHERE ( n.`name` = $`owner_name_1` ) AND r0.`years` > $`years_0`"), countStatements.get(0)),
                () -> assertTrue(loadStatements.get(0).contains("WHERE ( n.`name` = $`owner_name_1` ) AND r0.`years` > $`years_0`"), loadStatements.get(0)),
                () -> assertTrue(
                        countStatements.get(1).contains("$Pet`) WHERE n.`name` = $`name_1` WITH n MATCH (n)<-[r0:`ADOPTED`]-(m) WHERE r0.`years` > $`years_0`"),
                        countStatements.get(1)));
    }

    @Test
    public void readableMetadataResetsFirstNodeFilterOperators() {
        countAndLoad(new Neo4jExecutor(petFactory()));
        assertNormalized();
    }

    @Test
    public void activeSessionStillNormalizesWhenFactoryMetadataIsUnavailable() {
        final SessionFactory factory = spy(petFactory());
        doThrow(new IllegalStateException("metadata unavailable")).when(factory).metaData();

        countAndLoad(new Neo4jExecutor(factory));

        verify(factory, never()).metaData();
        assertNormalized();
    }

    @Test
    public void customSessionCanUseTheFactoryMapping() {
        final SessionFactory real = petFactory();
        final SessionFactory factory = mock(SessionFactory.class);
        // A decorator that exposes only Session cannot provide Neo4jSession.metaData().
        final Session decorated = mock(Session.class, delegatesTo(real.openSession()));
        when(factory.openSession()).thenReturn(decorated);
        when(factory.metaData()).thenReturn(real.metaData());

        countAndLoad(new Neo4jExecutor(factory));
        assertNormalized();
    }

    @Test
    public void customSessionCanHandleFiltersWhenItsFactoryCannotClassifyTheTarget() {
        final SessionFactory factory = mock(SessionFactory.class);
        final Session session = mock(Session.class);
        final MetaData metadata = mock(MetaData.class);
        when(factory.openSession()).thenReturn(session);
        when(factory.metaData()).thenReturn(metadata);
        when(metadata.classInfo(Adoption.class.getName())).thenThrow(new IllegalStateException("unsupported metadata lookup"));

        final Filter original = new Filter("years", ComparisonOperator.EQUALS, 7);
        when(session.count(eq(Adoption.class), any())).thenAnswer(call -> {
            assertNotSame(original, call.<Iterable<Filter>> getArgument(1).iterator().next());
            return 1L;
        });
        when(session.loadAll(eq(Adoption.class), any(Filter.class))).thenAnswer(call -> {
            assertNotSame(original, call.getArgument(1));
            return List.of();
        });
        final Neo4jExecutor executor = new Neo4jExecutor(factory);
        assertEquals(1L, executor.count(Adoption.class, List.of(original)));
        assertTrue(executor.loadAll(Adoption.class, original).isEmpty());
        verify(session, times(2)).clear();
        verify(factory).openSession();
    }

    @Test
    public void customSessionWithoutMetadataStillReceivesCopies() {
        final SessionFactory factory = mock(SessionFactory.class);
        final Session session = mock(Session.class);
        when(factory.openSession()).thenReturn(session);
        when(factory.metaData()).thenThrow(new IllegalStateException("custom mapping"));

        final Filter original = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        when(session.count(eq(Adoption.class), any())).thenAnswer(call -> {
            final Filter copy = call.<Iterable<Filter>> getArgument(1).iterator().next();
            assertNotSame(original, copy);
            assertEquals("owner", copy.getNestedPropertyName());
            assertEquals(BooleanOperator.NONE, copy.getBooleanOperator());
            return 1L;
        });

        assertEquals(1L, new Neo4jExecutor(factory).count(Adoption.class, List.of(original)));
        assertNull(original.getOwnerEntityType());
    }
}
