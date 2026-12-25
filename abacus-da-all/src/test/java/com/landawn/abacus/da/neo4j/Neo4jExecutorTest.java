package com.landawn.abacus.da.neo4j;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.ogm.cypher.ComparisonOperator;
import org.neo4j.ogm.cypher.Filter;
import org.neo4j.ogm.cypher.Filters;
import org.neo4j.ogm.cypher.query.Pagination;
import org.neo4j.ogm.cypher.query.SortOrder;
import org.neo4j.ogm.model.Result;
import org.neo4j.ogm.session.Session;
import org.neo4j.ogm.session.SessionFactory;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.TestLogging;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u.Optional;

/**
 * Unit tests for {@link Neo4jExecutor} delegating to a mocked Neo4j-OGM {@link SessionFactory}
 * and {@link Session}.
 */
public class Neo4jExecutorTest extends TestBase {

    private static final String CYPHER = "MATCH (p:Person {name: $name}) RETURN p.name AS name";

    private SessionFactory mockSessionFactory;
    private Session mockSession;
    private Neo4jExecutor executor;

    @BeforeEach
    public void setUp() {
        mockSessionFactory = mock(SessionFactory.class);
        mockSession = mock(Session.class);
        when(mockSessionFactory.openSession()).thenReturn(mockSession);
        executor = new Neo4jExecutor(mockSessionFactory);
    }

    // ---- Construction and session access ----

    @Test
    public void constructorRetainsSessionFactory() {
        assertNotNull(executor);
        assertSame(mockSessionFactory, executor.sessionFactory());
    }

    @Test
    public void constructorRejectsNullSessionFactory() {
        assertThrows(IllegalArgumentException.class, () -> new Neo4jExecutor(null));
        assertThrows(IllegalArgumentException.class, () -> new Neo4jExecutor(null, 1));
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, -1 })
    public void constructorRejectsNonPositiveMaxTxUnwindPasses(final int maxTxUnwindPasses) {
        assertThrows(IllegalArgumentException.class, () -> new Neo4jExecutor(mockSessionFactory, maxTxUnwindPasses));
    }

    @Test
    public void constructorAcceptsPositiveMaxTxUnwindPasses() {
        final Neo4jExecutor customLimit = new Neo4jExecutor(mockSessionFactory, 1);
        assertNotNull(customLimit);
        assertSame(mockSessionFactory, customLimit.sessionFactory());
    }

    @Test
    public void openSessionDelegatesToSessionFactory() {
        final Session session = executor.openSession();
        assertSame(mockSession, session);
        verify(mockSessionFactory, times(1)).openSession();
    }

    // ---- run and call ----

    @Test
    public void runInvokesActionWithSessionAndClears() {
        final AtomicInteger seen = new AtomicInteger();
        executor.run(s -> {
            assertSame(mockSession, s);
            seen.incrementAndGet();
        });
        assertEquals(1, seen.get());
        verify(mockSession).clear();
    }

    @Test
    public void runPropagatesExceptionAndClearsSession() {
        assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw new RuntimeException("boom");
        }));
        verify(mockSession).clear();
    }

    @Test
    public void callReturnsActionResultAndClearsSession() {
        final String result = executor.call(s -> {
            assertSame(mockSession, s);
            return "ok";
        });
        assertEquals("ok", result);
        verify(mockSession).clear();
    }

    @Test
    public void callReturnsNullAndClearsSession() {
        final Object result = executor.call(s -> null);
        assertNull(result);
        verify(mockSession).clear();
    }

    @Test
    public void callPropagatesExceptionAndClearsSession() {
        assertThrows(RuntimeException.class, () -> executor.call(s -> {
            throw new RuntimeException("boom");
        }));
        verify(mockSession).clear();
    }

    @Test
    public void runAndCallRejectNullActions() {
        assertThrows(IllegalArgumentException.class, () -> executor.run(null));
        assertThrows(IllegalArgumentException.class, () -> executor.call(null));
        verify(mockSessionFactory, never()).openSession();
    }

    @Test
    public void sessionPoolReusesSessionAcrossOperations() {
        executor.run(s -> {
        });
        executor.run(s -> {
        });
        verify(mockSessionFactory, times(1)).openSession();
        verify(mockSession, times(2)).clear();
    }

    // ---- load ----

    @Test
    public void loadById() {
        final Person p = new Person();
        when(mockSession.load(Person.class, 42L)).thenReturn(p);
        assertSame(p, executor.load(Person.class, 42L));
        verify(mockSession).load(Person.class, 42L);
    }

    @Test
    public void loadByIdWithDepth() {
        final Person p = new Person();
        when(mockSession.load(Person.class, 42L, 2)).thenReturn(p);
        assertSame(p, executor.load(Person.class, 42L, 2));
        verify(mockSession).load(Person.class, 42L, 2);
    }

    @Test
    public void loadByStringId() {
        final StringIdEntity entity = new StringIdEntity();
        when(mockSession.load(StringIdEntity.class, "sku-1")).thenReturn(entity);

        assertSame(entity, executor.load(StringIdEntity.class, "sku-1"));
        verify(mockSession).load(StringIdEntity.class, "sku-1");
    }

    @Test
    public void loadReturnsNullWhenSessionReturnsNull() {
        when(mockSession.load(Person.class, 999L)).thenReturn(null);
        assertNull(executor.load(Person.class, 999L));
    }

    // ---- loadAll by IDs ----

    @Test
    public void loadAllByEmptyIds() {
        final Collection<Long> ids = Collections.emptyList();
        when(mockSession.loadAll(Person.class, ids)).thenReturn(Collections.emptyList());
        final Collection<Person> actual = executor.loadAll(Person.class, ids);
        assertEquals(0, actual.size());
        assertTrue(actual.isEmpty());
    }

    @Test
    public void loadAllByIds() {
        final Collection<Long> ids = Arrays.asList(1L, 2L);
        final Collection<Person> expected = Arrays.asList(new Person(), new Person());
        when(mockSession.loadAll(Person.class, ids)).thenReturn(expected);
        assertEquals(2, executor.loadAll(Person.class, ids).size());
    }

    @Test
    public void loadAllByIdsWithDepth() {
        final Collection<Long> ids = List.of(1L);
        when(mockSession.loadAll(Person.class, ids, 1)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, 1).size());
    }

    @Test
    public void loadAllByIdsWithSortOrder() {
        final Collection<Long> ids = List.of(1L);
        final SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(Person.class, ids, sortOrder)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, sortOrder).size());
    }

    @Test
    public void loadAllByIdsWithSortOrderAndDepth() {
        final Collection<Long> ids = List.of(1L);
        final SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(Person.class, ids, sortOrder, 1)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, sortOrder, 1).size());
    }

    @Test
    public void loadAllByIdsWithPagination() {
        final Collection<Long> ids = List.of(1L);
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, ids, pagination)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, pagination).size());
    }

    @Test
    public void loadAllByIdsWithPaginationAndDepth() {
        final Collection<Long> ids = List.of(1L);
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, ids, pagination, 1)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, pagination, 1).size());
    }

    @Test
    public void loadAllByIdsWithSortOrderAndPagination() {
        final Collection<Long> ids = List.of(1L);
        final SortOrder sortOrder = new SortOrder();
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, ids, sortOrder, pagination)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, sortOrder, pagination).size());
    }

    @Test
    public void loadAllByIdsWithSortOrderPaginationAndDepth() {
        final Collection<Long> ids = List.of(1L);
        final SortOrder sortOrder = new SortOrder();
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, ids, sortOrder, pagination, 2)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, sortOrder, pagination, 2).size());
    }

    @Test
    public void loadAllByStringIds() {
        final Collection<String> ids = Arrays.asList("sku-1", "sku-2");
        final Collection<StringIdEntity> expected = Arrays.asList(new StringIdEntity(), new StringIdEntity());
        when(mockSession.loadAll(StringIdEntity.class, ids)).thenReturn(expected);

        final Collection<StringIdEntity> actual = executor.loadAll(StringIdEntity.class, ids);

        assertEquals(2, actual.size());
        verify(mockSession).loadAll(StringIdEntity.class, ids);
    }

    // ---- loadAll by objects ----

    @Test
    public void loadAllByObjects() {
        final Collection<Person> objs = List.of(new Person());
        when(mockSession.loadAll(objs)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs).size());
    }

    @Test
    public void loadAllByObjectsWithDepth() {
        final Collection<Person> objs = List.of(new Person());
        when(mockSession.loadAll(objs, 1)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, 1).size());
    }

    @Test
    public void loadAllByObjectsWithSortOrder() {
        final Collection<Person> objs = List.of(new Person());
        final SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(objs, sortOrder)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, sortOrder).size());
    }

    @Test
    public void loadAllByObjectsWithSortOrderAndDepth() {
        final Collection<Person> objs = List.of(new Person());
        final SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(objs, sortOrder, 1)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, sortOrder, 1).size());
    }

    @Test
    public void loadAllByObjectsWithPagination() {
        final Collection<Person> objs = List.of(new Person());
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(objs, pagination)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, pagination).size());
    }

    @Test
    public void loadAllByObjectsWithPaginationAndDepth() {
        final Collection<Person> objs = List.of(new Person());
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(objs, pagination, 1)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, pagination, 1).size());
    }

    @Test
    public void loadAllByObjectsWithSortOrderAndPagination() {
        final Collection<Person> objs = List.of(new Person());
        final SortOrder sortOrder = new SortOrder();
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(objs, sortOrder, pagination)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, sortOrder, pagination).size());
    }

    @Test
    public void loadAllByObjectsWithSortOrderPaginationAndDepth() {
        final Collection<Person> objs = List.of(new Person());
        final SortOrder sortOrder = new SortOrder();
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(objs, sortOrder, pagination, 1)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, sortOrder, pagination, 1).size());
    }

    // ---- loadAll by class ----

    @Test
    public void loadAllByClass() {
        when(mockSession.loadAll(Person.class)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class).size());
    }

    @Test
    public void loadAllByClassWithDepth() {
        when(mockSession.loadAll(Person.class, 1)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, 1).size());
    }

    @Test
    public void loadAllByClassWithSortOrder() {
        final SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(Person.class, sortOrder)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, sortOrder).size());
    }

    @Test
    public void loadAllByClassWithSortOrderAndDepth() {
        final SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(Person.class, sortOrder, 1)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, sortOrder, 1).size());
    }

    @Test
    public void loadAllByClassWithPagination() {
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, pagination)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, pagination).size());
    }

    @Test
    public void loadAllByClassWithPaginationAndDepth() {
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, pagination, 1)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, pagination, 1).size());
    }

    @Test
    public void loadAllByClassWithSortOrderAndPagination() {
        final SortOrder sortOrder = new SortOrder();
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, sortOrder, pagination)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, sortOrder, pagination).size());
    }

    @Test
    public void loadAllByClassWithSortOrderPaginationAndDepth() {
        final SortOrder sortOrder = new SortOrder();
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, sortOrder, pagination, 1)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, sortOrder, pagination, 1).size());
    }

    // ---- loadAll by single Filter ----

    @Test
    public void loadAllByClassWithFilter() {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class))).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter).size());
    }

    @Test
    public void loadAllByClassWithFilterAndDepth() {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), eq(1))).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, 1).size());
    }

    @Test
    public void loadAllByClassWithFilterAndSortOrder() {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        final SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), same(sortOrder))).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, sortOrder).size());
    }

    @Test
    public void loadAllByClassWithFilterSortOrderAndDepth() {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        final SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), same(sortOrder), eq(1))).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, sortOrder, 1).size());
    }

    @Test
    public void loadAllByClassWithFilterAndPagination() {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), same(pagination))).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, pagination).size());
    }

    @Test
    public void loadAllByClassWithFilterPaginationAndDepth() {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), same(pagination), eq(1))).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, pagination, 1).size());
    }

    @Test
    public void loadAllByClassWithFilterSortOrderAndPagination() {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        final SortOrder sortOrder = new SortOrder();
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), same(sortOrder), same(pagination))).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, sortOrder, pagination).size());
    }

    @Test
    public void loadAllByClassWithFilterSortOrderPaginationAndDepth() {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        final SortOrder sortOrder = new SortOrder();
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), same(sortOrder), same(pagination), eq(1))).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, sortOrder, pagination, 1).size());
    }

    // ---- loadAll by Filters ----

    @Test
    public void loadAllByClassWithFilters() {
        final Filters filters = new Filters();
        when(mockSession.loadAll(Person.class, filters)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters).size());
    }

    @Test
    public void loadAllByClassWithFiltersAndDepth() {
        final Filters filters = new Filters();
        when(mockSession.loadAll(Person.class, filters, 1)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, 1).size());
    }

    @Test
    public void loadAllByClassWithFiltersAndSortOrder() {
        final Filters filters = new Filters();
        final SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(Person.class, filters, sortOrder)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, sortOrder).size());
    }

    @Test
    public void loadAllByClassWithFiltersSortOrderAndDepth() {
        final Filters filters = new Filters();
        final SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(Person.class, filters, sortOrder, 1)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, sortOrder, 1).size());
    }

    @Test
    public void loadAllByClassWithFiltersAndPagination() {
        final Filters filters = new Filters();
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, filters, pagination)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, pagination).size());
    }

    @Test
    public void loadAllByClassWithFiltersPaginationAndDepth() {
        final Filters filters = new Filters();
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, filters, pagination, 1)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, pagination, 1).size());
    }

    @Test
    public void loadAllByClassWithFiltersSortOrderAndPagination() {
        final Filters filters = new Filters();
        final SortOrder sortOrder = new SortOrder();
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, filters, sortOrder, pagination)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, sortOrder, pagination).size());
    }

    @Test
    public void loadAllByClassWithFiltersSortOrderPaginationAndDepth() {
        final Filters filters = new Filters();
        final SortOrder sortOrder = new SortOrder();
        final Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, filters, sortOrder, pagination, 1)).thenReturn(List.of(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, sortOrder, pagination, 1).size());
    }

    // ---- save, delete, and deleteAll ----

    @Test
    public void saveDelegatesToSessionAndClears() {
        final Person p = new Person();
        executor.save(p);
        verify(mockSession).save(p);
        verify(mockSession).clear();
    }

    @Test
    public void saveWithDepthDelegatesToSessionAndClears() {
        final Person p = new Person();
        executor.save(p, 2);
        verify(mockSession).save(p, 2);
        verify(mockSession).clear();
    }

    @Test
    public void deleteDelegatesToSessionAndClears() {
        final Person p = new Person();
        executor.delete(p);
        verify(mockSession).delete(p);
        verify(mockSession).clear();
    }

    @Test
    public void deleteAllDelegatesToSessionAndClears() {
        executor.deleteAll(Person.class);
        verify(mockSession).deleteAll(Person.class);
        verify(mockSession).clear();
    }

    // ---- findOnly and stream ----

    @Test
    public void findOnlyReturnsPresentOptionalWhenRowFound() {
        final Person p = new Person();
        final Map<String, Object> params = new LinkedHashMap<>();
        params.put("name", "John");
        when(mockSession.queryForObject(Person.class, "MATCH (p:Person {name:$name}) RETURN p", params)).thenReturn(p);

        final Optional<Person> actual = executor.findOnly(Person.class, "MATCH (p:Person {name:$name}) RETURN p", params);
        assertTrue(actual.isPresent());
        assertSame(p, actual.get());
    }

    @Test
    public void findOnlyReturnsEmptyOptionalWhenNoRowFound() {
        when(mockSession.queryForObject(Person.class, "MATCH (p:Person) RETURN p", Collections.emptyMap())).thenReturn(null);

        final Optional<Person> actual = executor.findOnly(Person.class, "MATCH (p:Person) RETURN p", Collections.emptyMap());
        assertNotNull(actual);
        assertTrue(actual.isEmpty());
        verify(mockSession).clear();
    }

    @Test
    public void findOnlyPropagatesFailureAndReleasesSession() {
        final RuntimeException tooMany = new RuntimeException("Result not of expected size");
        when(mockSession.queryForObject(Person.class, "MATCH (p:Person) RETURN p", Collections.emptyMap())).thenThrow(tooMany);

        final RuntimeException thrown = assertThrows(RuntimeException.class,
                () -> executor.findOnly(Person.class, "MATCH (p:Person) RETURN p", Collections.emptyMap()));
        assertSame(tooMany, thrown);
        verify(mockSession).clear();

        executor.run(s -> {
        });
        verify(mockSessionFactory, times(1)).openSession();
    }

    @Test
    public void streamReturnsRowsAndReleasesSessionImmediately() {
        final Result mockResult = mock(Result.class);
        final Map<String, Object> row = Collections.singletonMap("p", "x");
        final Iterator<Map<String, Object>> rowIter = Collections.singletonList(row).iterator();
        when(mockResult.iterator()).thenReturn(rowIter);
        when(mockSession.query("MATCH (n) RETURN n", Collections.emptyMap())).thenReturn(mockResult);

        final Stream<Map<String, Object>> rows = executor.stream("MATCH (n) RETURN n", Collections.emptyMap());

        // OGM materializes query results eagerly, so the session returns to the pool before consumption.
        verify(mockSession).clear();
        executor.run(s -> {
        });
        verify(mockSessionFactory, times(1)).openSession();

        assertEquals(1L, rows.count());
    }

    @Test
    public void streamReleasesSessionOnException() {
        when(mockSession.query(eq("BAD CYPHER"), eq(Collections.emptyMap()))).thenThrow(new RuntimeException("syntax"));

        assertThrows(RuntimeException.class, () -> executor.stream("BAD CYPHER", Collections.emptyMap()));
        verify(mockSession).clear();
    }

    @Test
    public void streamWithReadOnlyDelegatesToSession() {
        final Result mockResult = mock(Result.class);
        when(mockResult.iterator()).thenReturn(Collections.<Map<String, Object>> emptyList().iterator());
        when(mockSession.query("MATCH (n) RETURN n", Collections.emptyMap(), true)).thenReturn(mockResult);

        final Stream<Map<String, Object>> rows = executor.stream("MATCH (n) RETURN n", Collections.emptyMap(), true);
        verify(mockSession).clear();
        assertEquals(0L, rows.count());
    }

    @Test
    public void streamWithTargetClassDelegatesToSession() {
        @SuppressWarnings("unchecked")
        final Iterable<Person> iterable = mock(Iterable.class);
        final List<Person> people = Arrays.asList(new Person(), new Person());
        when(iterable.iterator()).thenReturn(people.iterator());
        when(mockSession.query(Person.class, "MATCH (p:Person) RETURN p", Collections.emptyMap())).thenReturn(iterable);

        final Stream<Person> peopleStream = executor.stream(Person.class, "MATCH (p:Person) RETURN p", Collections.emptyMap());
        verify(mockSession).clear();
        assertEquals(2L, peopleStream.count());
    }

    @Test
    public void queryParametersAreForwardedByIdentity() {
        final Map<String, Object> params = Map.of("name", "John");
        final Result mockResult = mock(Result.class);
        when(mockResult.iterator()).thenReturn(Collections.<Map<String, Object>> emptyList().iterator());
        when(mockSession.query(eq("MATCH (n) RETURN n"), same(params))).thenReturn(mockResult);
        when(mockSession.query(eq("MATCH (n) RETURN n"), same(params), eq(true))).thenReturn(mockResult);
        when(mockSession.query(eq(Person.class), eq("MATCH (n) RETURN n"), same(params))).thenReturn(Collections.emptyList());

        assertEquals(0L, executor.stream("MATCH (n) RETURN n", params).count());
        assertEquals(0L, executor.stream("MATCH (n) RETURN n", params, true).count());
        assertEquals(0L, executor.stream(Person.class, "MATCH (n) RETURN n", params).count());
        executor.findOnly(Person.class, "MATCH (n) RETURN n", params);

        verify(mockSession).query(eq("MATCH (n) RETURN n"), same(params));
        verify(mockSession).query(eq("MATCH (n) RETURN n"), same(params), eq(true));
        verify(mockSession).query(eq(Person.class), eq("MATCH (n) RETURN n"), same(params));
        verify(mockSession).queryForObject(eq(Person.class), eq("MATCH (n) RETURN n"), same(params));
        assertEquals(1, params.size());
    }

    @Test
    public void debugEnabledFindOnlyAndStreamsLogCypher() throws Exception {
        final Map<String, Object> parameters = new LinkedHashMap<>();
        parameters.put("name", "Ada");
        final Map<String, Object> row = Map.of("name", "Ada");
        when(mockSession.query(eq(CYPHER), same(parameters))).thenAnswer(invocation -> resultOf(row));
        when(mockSession.query(eq(CYPHER), same(parameters), eq(true))).thenAnswer(invocation -> resultOf(row));
        when(mockSession.query(eq(String.class), eq(CYPHER), same(parameters))).thenReturn(List.of("Ada"));
        when(mockSession.queryForObject(eq(String.class), eq(CYPHER), same(parameters))).thenReturn("Ada");

        try (AutoCloseable ignored = TestLogging.enableDebug(Neo4jExecutor.class)) {
            assertEquals(List.of(row), executor.stream(CYPHER, parameters).toList());
            assertEquals(List.of(row), executor.stream(CYPHER, parameters, true).toList());
            assertEquals(List.of("Ada"), executor.stream(String.class, CYPHER, parameters).toList());
            assertEquals("Ada", executor.findOnly(String.class, CYPHER, parameters).get());
        }

        assertEquals(Map.of("name", "Ada"), parameters);
        verify(mockSessionFactory, times(1)).openSession();
        verify(mockSession, times(4)).clear();
        verify(mockSession).query(eq(CYPHER), same(parameters));
        verify(mockSession).query(eq(CYPHER), same(parameters), eq(true));
        verify(mockSession).query(eq(String.class), eq(CYPHER), same(parameters));
        verify(mockSession).queryForObject(eq(String.class), eq(CYPHER), same(parameters));
    }

    @Test
    public void streamHandlesQueryResultsCollectionAndNullResult() {
        final Map<String, Object> row = Map.of("name", "Ada");
        final Result collectionBacked = mock(Result.class);
        when(collectionBacked.queryResults()).thenReturn(List.of(row));
        when(mockSession.query(eq(CYPHER), eq(Map.of()))).thenReturn(collectionBacked);
        when(mockSession.query(eq(CYPHER), eq(Map.of()), eq(false))).thenReturn(null);
        when(mockSession.query(eq(String.class), eq(CYPHER), eq(Map.of()))).thenReturn(null);

        assertEquals(List.of(row), executor.stream(CYPHER, Map.of()).toList());
        assertEquals(List.of(), executor.stream(CYPHER, Map.of(), false).toList());
        assertEquals(List.of(), executor.stream(String.class, CYPHER, Map.of()).toList());
    }

    @Test
    public void streamFallsBackToResultIteratorWhenQueryResultsIsNull() {
        final Map<String, Object> first = Map.of("name", "Ada");
        final Map<String, Object> second = Map.of("name", "Bob");
        final Result custom = mock(Result.class);
        when(custom.queryResults()).thenReturn(null);
        when(custom.iterator()).thenAnswer(invocation -> List.of(first, second).iterator());
        when(mockSession.query(eq(CYPHER), eq(Map.of()))).thenReturn(custom);
        when(mockSession.query(eq(CYPHER), eq(Map.of()), eq(true))).thenReturn(custom);

        assertEquals(List.of(first, second), executor.stream(CYPHER, Map.of()).toList());
        assertEquals(List.of(first, second), executor.stream(CYPHER, Map.of(), true).toList());
        verify(custom, times(2)).queryResults();
    }

    // ---- count ----

    @Test
    public void countWithFiltersDelegatesToSession() {
        final List<Filter> filters = List.of(new Filter("name", ComparisonOperator.EQUALS, "John"));
        when(mockSession.count(eq(Person.class), isA(Filters.class))).thenReturn(7L);
        assertEquals(7L, executor.count(Person.class, filters));
    }

    @Test
    public void countEmptyCollectionOrFiltersSkipsMetadataLookup() {
        final List<Filter> emptyList = Collections.emptyList();
        final Filters emptyFilters = new Filters();
        when(mockSession.count(eq(Person.class), same(emptyList))).thenReturn(3L);
        when(mockSession.count(eq(Person.class), same(emptyFilters))).thenReturn(4L);

        assertEquals(3L, executor.count(Person.class, emptyList));
        assertEquals(4L, executor.count(Person.class, emptyFilters));

        verify(mockSession).count(eq(Person.class), same(emptyList));
        verify(mockSession).count(eq(Person.class), same(emptyFilters));
        verify(mockSessionFactory, never()).metaData();
    }

    @Test
    public void countByClassDelegatesToSession() {
        when(mockSession.countEntitiesOfType(Person.class)).thenReturn(123L);
        assertEquals(123L, executor.count(Person.class));
    }

    // ---- getGraphId ----

    @Test
    public void getGraphIdReturnsResolvedId() {
        final Person p = new Person();
        when(mockSession.resolveGraphIdFor(p)).thenReturn(99L);
        assertEquals(Long.valueOf(99L), executor.getGraphId(p));
    }

    @Test
    public void getGraphIdReturnsNullForNonEntity() {
        final Object obj = new Object();
        when(mockSession.resolveGraphIdFor(obj)).thenReturn(null);
        assertNull(executor.getGraphId(obj));
    }

    // ---- Validation and error-path session release ----

    @Test
    public void nullTolerantArgumentsAreForwarded() {
        final Collection<Person> expected = Collections.emptyList();
        final Class<Person> type = Person.class;

        when(mockSession.loadAll(type, (Filters) null)).thenReturn(expected);
        assertSame(expected, executor.loadAll(type, (Filters) null));

        when(mockSession.loadAll(type, (SortOrder) null)).thenReturn(expected);
        assertSame(expected, executor.loadAll(type, (SortOrder) null));

        when(mockSession.loadAll(type, (Pagination) null)).thenReturn(expected);
        assertSame(expected, executor.loadAll(type, (Pagination) null));

        when(mockSession.loadAll(type, (Collection<Long>) null)).thenReturn(expected);
        assertSame(expected, executor.loadAll(type, (Collection<Long>) null));

        executor.loadAll((Collection<Person>) null);
        verify(mockSession).loadAll((Collection<Person>) null);
        executor.loadAll((Collection<Person>) null, (SortOrder) null);
        verify(mockSession).loadAll((Collection<Person>) null, (SortOrder) null);

        executor.getGraphId(null);
        verify(mockSession).resolveGraphIdFor(null);
    }

    @Test
    public void nullRequiredArgumentsRejectedBeforeOpeningSession() {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "x");
        final SortOrder sortOrder = new SortOrder();
        final Pagination pagination = new Pagination(0, 10);
        final List<Long> ids = List.of(1L);
        final Map<String, Object> params = Collections.emptyMap();
        final Class<Person> nullClass = null;

        // load
        assertThrows(IllegalArgumentException.class, () -> executor.load(nullClass, 1L));
        assertThrows(IllegalArgumentException.class, () -> executor.load(nullClass, 1L, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.load(Person.class, null));
        assertThrows(IllegalArgumentException.class, () -> executor.load(Person.class, null, 1));

        // loadAll by ids
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, sortOrder));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, sortOrder, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, pagination));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, pagination, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, sortOrder, pagination));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, sortOrder, pagination, 1));

        // loadAll by class
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, sortOrder));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, sortOrder, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, pagination));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, pagination, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, sortOrder, pagination));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, sortOrder, pagination, 1));

        // loadAll by single Filter
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, filter));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, sortOrder));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, sortOrder, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, pagination));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, pagination, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, sortOrder, pagination));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, sortOrder, pagination, 1));

        // loadAll by Filters
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, new Filters()));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, new Filters(), sortOrder, pagination, 1));

        // save / delete / deleteAll
        assertThrows(IllegalArgumentException.class, () -> executor.save(null));
        assertThrows(IllegalArgumentException.class, () -> executor.save(null, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.delete(null));
        assertThrows(IllegalArgumentException.class, () -> executor.deleteAll(null));

        // findOnly / stream
        assertThrows(IllegalArgumentException.class, () -> executor.findOnly(nullClass, "RETURN 1", params));
        assertThrows(IllegalArgumentException.class, () -> executor.findOnly(Person.class, null, params));
        assertThrows(IllegalArgumentException.class, () -> executor.findOnly(Person.class, "RETURN 1", null));
        assertThrows(IllegalArgumentException.class, () -> executor.stream(null, params));
        assertThrows(IllegalArgumentException.class, () -> executor.stream("RETURN 1", null));
        assertThrows(IllegalArgumentException.class, () -> executor.stream(null, params, true));
        assertThrows(IllegalArgumentException.class, () -> executor.stream("RETURN 1", null, true));
        assertThrows(IllegalArgumentException.class, () -> executor.stream(nullClass, "RETURN 1", params));
        assertThrows(IllegalArgumentException.class, () -> executor.stream(Person.class, null, params));
        assertThrows(IllegalArgumentException.class, () -> executor.stream(Person.class, "RETURN 1", null));

        // count
        assertThrows(IllegalArgumentException.class, () -> executor.count(null));
        assertThrows(IllegalArgumentException.class, () -> executor.count(null, List.of(filter)));
        assertThrows(IllegalArgumentException.class, () -> executor.count(Person.class, null));

        verify(mockSessionFactory, never()).openSession();
    }

    @Test
    public void writeCountAndLoadOperationsReleaseSessionOnException() {
        final Person p = new Person();
        doThrow(new RuntimeException("save failed")).when(mockSession).save(p);
        doThrow(new RuntimeException("save failed")).when(mockSession).save(p, 0);
        doThrow(new RuntimeException("delete failed")).when(mockSession).delete(p);
        doThrow(new RuntimeException("deleteAll failed")).when(mockSession).deleteAll(Person.class);
        when(mockSession.countEntitiesOfType(Person.class)).thenThrow(new RuntimeException("count failed"));
        when(mockSession.count(eq(Person.class), eq(Collections.emptyList()))).thenThrow(new RuntimeException("count failed"));
        when(mockSession.resolveGraphIdFor(p)).thenThrow(new RuntimeException("resolve failed"));
        when(mockSession.load(Person.class, 1L)).thenThrow(new RuntimeException("load failed"));

        assertThrows(RuntimeException.class, () -> executor.save(p));
        assertThrows(RuntimeException.class, () -> executor.save(p, 0));
        assertThrows(RuntimeException.class, () -> executor.delete(p));
        assertThrows(RuntimeException.class, () -> executor.deleteAll(Person.class));
        assertThrows(RuntimeException.class, () -> executor.count(Person.class));
        assertThrows(RuntimeException.class, () -> executor.count(Person.class, Collections.emptyList()));
        assertThrows(RuntimeException.class, () -> executor.getGraphId(p));
        assertThrows(RuntimeException.class, () -> executor.load(Person.class, 1L));

        verify(mockSession, times(8)).clear();
        verify(mockSessionFactory, times(1)).openSession();
    }

    // ---- Helpers and fixtures ----

    private static Result resultOf(final Map<String, Object> row) {
        final Result result = mock(Result.class);
        when(result.iterator()).thenReturn(List.of(row).iterator());
        return result;
    }

    public static class Person {
        private Long id;
        private String name;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class StringIdEntity {
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }
}
