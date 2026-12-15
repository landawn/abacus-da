package com.landawn.abacus.da.neo4j;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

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
import org.neo4j.ogm.session.SessionFactory;
import org.neo4j.ogm.transaction.AbstractTransaction;

import com.landawn.abacus.da.neo4j.Neo4jExecutorDeepReview2026OgmContractTest.Adoption;
import com.landawn.abacus.da.neo4j.Neo4jExecutorDeepReview2026OgmContractTest.Owner;
import com.landawn.abacus.da.neo4j.Neo4jExecutorDeepReview2026OgmContractTest.Pet;

/**
 * When the session factory's metadata cannot tell whether the loaded/counted class is a relationship entity
 * ({@code SessionFactory.metaData()}, {@code MetaData.classInfo} or {@code MetaData.isRelationshipEntity} throws a
 * {@link RuntimeException}), {@link Neo4jExecutor} still sends copies of the caller's filters, but without resetting the
 * first start-node/end-node {@code AND}: the failure is not raised by the executor, and Neo4j-OGM (whose session uses its own
 * metadata) renders the filters exactly as it would without the executor. Driven against a real OGM {@link SessionFactory}
 * whose {@link Driver} is mocked (no database), for {@code count} and a {@code Filters} {@code loadAll} overload.
 */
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

    private void assertNotReset() {
        assertAll(() -> assertEquals(2, countStatements.size()), () -> assertEquals(1, loadStatements.size()),
                () -> assertTrue(countStatements.get(0).contains("WHERE ( AND n.`name` = $`owner_name_1` ) AND r0.`years` > $`years_0`"),
                        countStatements.get(0)),
                () -> assertTrue(loadStatements.get(0).contains("WHERE ( AND n.`name` = $`owner_name_1` ) AND r0.`years` > $`years_0`"), loadStatements.get(0)),
                () -> assertTrue(countStatements.get(1).contains("WHERE ( AND m.`name` = $`pet_name_1` ) AND r0.`years` > $`years_0`"),
                        countStatements.get(1)));
    }

    /**
     * The contrast case: with readable metadata the first start-node and end-node {@code AND} are reset, so the statements
     * are valid Cypher.
     */
    @Test
    public void readableMetadataResetsFirstNodeFilterOperators() {
        countAndLoad(new Neo4jExecutor(petFactory()));

        assertAll(() -> assertEquals(2, countStatements.size()), () -> assertEquals(1, loadStatements.size()),
                () -> assertTrue(countStatements.get(0).contains("WHERE ( n.`name` = $`owner_name_1` ) AND r0.`years` > $`years_0`"), countStatements.get(0)),
                () -> assertTrue(loadStatements.get(0).contains("WHERE ( n.`name` = $`owner_name_1` ) AND r0.`years` > $`years_0`"), loadStatements.get(0)),
                () -> assertTrue(countStatements.get(1).contains("WHERE ( m.`name` = $`pet_name_1` ) AND r0.`years` > $`years_0`"), countStatements.get(1)));
    }

    /**
     * {@code SessionFactory.metaData()} throws: count and loadAll do not fail with that exception; they send the copies
     * without the reset, and Neo4j-OGM renders its own {@code WHERE ( AND ...}.
     */
    @Test
    public void metaDataFailureSendsCopiesWithoutReset() {
        final SessionFactory factory = spy(petFactory());
        doThrow(new IllegalStateException("metadata unavailable")).when(factory).metaData();

        countAndLoad(new Neo4jExecutor(factory));

        verify(factory, atLeastOnce()).metaData();
        assertNotReset();
    }

    /** {@code MetaData.classInfo} or {@code MetaData.isRelationshipEntity} throws: the same fallback as a failing {@code metaData()}. */
    @Test
    public void classInfoOrIsRelationshipEntityFailureSendsCopiesWithoutReset() {
        final List<Consumer<MetaData>> failures = List.of(metaData -> when(metaData.classInfo(anyString())).thenThrow(new IllegalStateException("classInfo")),
                metaData -> {
                    // a real ClassInfo, so the classification is reached
                    final MetaData real = petFactory().metaData();
                    when(metaData.classInfo(anyString())).thenAnswer(invocation -> real.classInfo((String) invocation.getArgument(0)));
                    when(metaData.isRelationshipEntity(anyString())).thenThrow(new IllegalStateException("isRelationshipEntity"));
                });

        for (final Consumer<MetaData> failure : failures) {
            countStatements.clear();
            loadStatements.clear();

            final MetaData metaData = mock(MetaData.class);
            failure.accept(metaData);
            final SessionFactory factory = spy(petFactory());
            doReturn(metaData).when(factory).metaData();

            countAndLoad(new Neo4jExecutor(factory));

            verify(factory, atLeastOnce()).metaData();
            assertNotReset();
        }
    }
}
