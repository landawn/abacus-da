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
import static org.mockito.Mockito.atLeastOnce;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.ogm.cypher.ComparisonOperator;
import org.neo4j.ogm.cypher.Filter;
import org.neo4j.ogm.cypher.Filters;
import org.neo4j.ogm.cypher.query.Pagination;
import org.neo4j.ogm.cypher.query.SortOrder;
import org.neo4j.ogm.model.Result;
import org.neo4j.ogm.session.Session;
import org.neo4j.ogm.session.SessionFactory;
import org.neo4j.ogm.transaction.Transaction;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.stream.Stream;

/**
 * Unit tests for {@link Neo4jExecutor}. The executor delegates virtually every
 * operation to a Neo4j OGM {@link Session} acquired from a {@link SessionFactory}.
 * Both are mocked here so the tests run without a live Neo4j instance.
 */
public class Neo4jExecutorTest extends TestBase {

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

    // Construction and configuration

    @Test
    public void testConstructor() {
        assertNotNull(executor);
        assertSame(mockSessionFactory, executor.sessionFactory());
    }

    @Test
    public void testConstructor_NullSessionFactory() {
        assertThrows(IllegalArgumentException.class, () -> new Neo4jExecutor(null));
    }

    @Test
    public void testConstructor_InvalidMaxTxUnwindPasses() {
        assertThrows(IllegalArgumentException.class, () -> new Neo4jExecutor(null, 1));
        assertThrows(IllegalArgumentException.class, () -> new Neo4jExecutor(mockSessionFactory, 0));
        assertThrows(IllegalArgumentException.class, () -> new Neo4jExecutor(mockSessionFactory, -1));

        final Neo4jExecutor customLimit = new Neo4jExecutor(mockSessionFactory, 1);
        assertNotNull(customLimit);
        assertSame(mockSessionFactory, customLimit.sessionFactory());
    }

    // Factories and insert operations

    @Test
    public void testSessionFactory() {
        assertSame(mockSessionFactory, executor.sessionFactory());
    }

    // Updates and deletes

    @Test
    public void testDelete() {
        Person p = new Person();
        executor.delete(p);
        verify(mockSession).delete(p);
        verify(mockSession).clear();
    }

    @Test
    public void testDeleteAll() {
        executor.deleteAll(Person.class);
        verify(mockSession).deleteAll(Person.class);
        verify(mockSession).clear();
    }

    // Queries and results

    @Test
    public void testCount() {
        List<Filter> filters = Arrays.asList(new Filter("name", ComparisonOperator.EQUALS, "John"));
        // a plain list reaches the session as a Filters object of copies of its filters (2026-10-24 apply-neo4j)
        when(mockSession.count(eq(Person.class), isA(Filters.class))).thenReturn(7L);
        assertEquals(7L, executor.count(Person.class, filters));
    }

    @Test
    public void testCount_EmptyCollectionOrFiltersSkipsMetadataLookup() {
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
    public void testCount_ByClass() {
        when(mockSession.countEntitiesOfType(Person.class)).thenReturn(123L);
        assertEquals(123L, executor.count(Person.class));
    }

    @Test
    public void testFindOnly() {
        Person p = new Person();
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("name", "John");
        when(mockSession.queryForObject(Person.class, "MATCH (p:Person {name:$name}) RETURN p", params)).thenReturn(p);

        Optional<Person> actual = executor.findOnly(Person.class, "MATCH (p:Person {name:$name}) RETURN p", params);
        assertTrue(actual.isPresent());
        assertSame(p, actual.get());
    }

    @Test
    public void testFindOnly_EmptyWhenNoRow() {
        when(mockSession.queryForObject(Person.class, "MATCH (p:Person) RETURN p", Collections.emptyMap())).thenReturn(null);

        Optional<Person> actual = executor.findOnly(Person.class, "MATCH (p:Person) RETURN p", Collections.emptyMap());
        assertNotNull(actual);
        assertTrue(actual.isEmpty());
        verify(mockSession).clear();
    }

    @Test
    public void testFindOnly_PropagatesFailureAndReleasesSession() {
        // OGM raises a plain RuntimeException when the query returns more than one row; the
        // executor must propagate it unchanged and still return the session to the pool.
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
    public void testGetGraphId() {
        Person p = new Person();
        when(mockSession.resolveGraphIdFor(p)).thenReturn(99L);
        assertEquals(Long.valueOf(99L), executor.getGraphId(p));
    }

    @Test
    public void testGetGraphId_NotEntity() {
        Object obj = new Object();
        when(mockSession.resolveGraphIdFor(obj)).thenReturn(null);
        assertNull(executor.getGraphId(obj));
    }

    @Test
    public void testLoadAll_ClassWithFilter() {
        Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        // the session receives a copy of the filter (2026-10-27 sliceW), so it is matched by type
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class))).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter).size());
    }

    @Test
    public void testLoadAll_ClassWithFilterAndDepth() {
        Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), eq(1))).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, 1).size());
    }

    @Test
    public void testLoadAll_ClassWithFilterAndPagination() {
        Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), same(pagination))).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, pagination).size());
    }

    @Test
    public void testLoadAll_ClassWithFilterAndSortOrder() {
        Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), same(sortOrder))).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, sortOrder).size());
    }

    @Test
    public void testLoadAll_ClassWithFilterPaginationAndDepth() {
        Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), same(pagination), eq(1))).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, pagination, 1).size());
    }

    @Test
    public void testLoadAll_ClassWithFilters() {
        Filters filters = new Filters();
        when(mockSession.loadAll(Person.class, filters)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters).size());
    }

    @Test
    public void testLoadAll_ClassWithFiltersAndDepth() {
        Filters filters = new Filters();
        when(mockSession.loadAll(Person.class, filters, 1)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, 1).size());
    }

    @Test
    public void testLoadAll_ClassWithFiltersAndPagination() {
        Filters filters = new Filters();
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, filters, pagination)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, pagination).size());
    }

    @Test
    public void testLoadAll_ClassWithFiltersAndSortOrder() {
        Filters filters = new Filters();
        SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(Person.class, filters, sortOrder)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, sortOrder).size());
    }

    @Test
    public void testLoadAll_ClassWithFilterSortOrderAndDepth() {
        Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), same(sortOrder), eq(1))).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, sortOrder, 1).size());
    }

    @Test
    public void testLoadAll_ClassWithFilterSortOrderAndPagination() {
        Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        SortOrder sortOrder = new SortOrder();
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), same(sortOrder), same(pagination))).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, sortOrder, pagination).size());
    }

    @Test
    public void testLoadAll_ClassWithFilterSortOrderPaginationAndDepth() {
        Filter filter = new Filter("name", ComparisonOperator.EQUALS, "John");
        SortOrder sortOrder = new SortOrder();
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(eq(Person.class), isA(Filter.class), same(sortOrder), same(pagination), eq(1)))
                .thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filter, sortOrder, pagination, 1).size());
    }

    @Test
    public void testLoadAll_ClassWithFiltersPaginationAndDepth() {
        Filters filters = new Filters();
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, filters, pagination, 1)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, pagination, 1).size());
    }

    @Test
    public void testLoadAll_ClassWithFiltersSortOrderAndDepth() {
        Filters filters = new Filters();
        SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(Person.class, filters, sortOrder, 1)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, sortOrder, 1).size());
    }

    @Test
    public void testLoadAll_ClassWithFiltersSortOrderAndPagination() {
        Filters filters = new Filters();
        SortOrder sortOrder = new SortOrder();
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, filters, sortOrder, pagination)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, sortOrder, pagination).size());
    }

    @Test
    public void testLoadAll_ClassWithFiltersSortOrderPaginationAndDepth() {
        Filters filters = new Filters();
        SortOrder sortOrder = new SortOrder();
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, filters, sortOrder, pagination, 1)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, filters, sortOrder, pagination, 1).size());
    }

    @Test
    public void testQueryParametersAreForwardedByIdentity() {
        // The executor forwards the (possibly immutable) parameter map verbatim; it must not copy or mutate it.
        final Map<String, Object> params = Map.of("name", "John");
        final Result mockResult = mock(Result.class);
        when(mockResult.iterator()).thenReturn(Collections.<Map<String, Object>> emptyList().iterator());
        when(mockSession.query(eq("MATCH (n) RETURN n"), same(params))).thenReturn(mockResult);
        when(mockSession.query(eq("MATCH (n) RETURN n"), same(params), eq(true))).thenReturn(mockResult);
        when(mockSession.query(eq(Person.class), eq("MATCH (n) RETURN n"), same(params))).thenReturn(Collections.<Person> emptyList());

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
    public void testStream() {
        // Build a Result that returns a single-row iterator.
        Result mockResult = mock(Result.class);
        Map<String, Object> row = Collections.singletonMap("p", "x");
        Iterator<Map<String, Object>> rowIter = Collections.singletonList(row).iterator();
        when(mockResult.iterator()).thenReturn(rowIter);
        when(mockSession.query("MATCH (n) RETURN n", Collections.emptyMap())).thenReturn(mockResult);

        Stream<Map<String, Object>> rows = executor.stream("MATCH (n) RETURN n", Collections.emptyMap());

        // OGM materializes query results eagerly, so the executor can return the session before
        // the stream is consumed. A second operation must therefore reuse the same session.
        verify(mockSession).clear();
        executor.run(s -> {
        });
        verify(mockSessionFactory, times(1)).openSession();

        assertEquals(1L, rows.count());
    }

    @Test
    public void testStreamClosesSessionOnException() {
        // When session.query throws, the session must still be returned to the pool.
        when(mockSession.query(eq("BAD CYPHER"), eq(Collections.emptyMap()))).thenThrow(new RuntimeException("syntax"));

        assertThrows(RuntimeException.class, () -> executor.stream("BAD CYPHER", Collections.emptyMap()));
        verify(mockSession).clear();
    }

    @Test
    public void testStreamWithReadOnly() {
        Result mockResult = mock(Result.class);
        Iterator<Map<String, Object>> rowIter = Collections.<Map<String, Object>> emptyList().iterator();
        when(mockResult.iterator()).thenReturn(rowIter);
        when(mockSession.query("MATCH (n) RETURN n", Collections.emptyMap(), true)).thenReturn(mockResult);

        Stream<Map<String, Object>> rows = executor.stream("MATCH (n) RETURN n", Collections.emptyMap(), true);
        verify(mockSession).clear();
        assertEquals(0L, rows.count());
    }

    @Test
    public void testStreamWithType() {
        // session.query(Class, String, Map) returns Iterable<T>.
        @SuppressWarnings("unchecked")
        Iterable<Person> iterable = mock(Iterable.class);
        List<Person> people = Arrays.asList(new Person(), new Person());
        when(iterable.iterator()).thenReturn(people.iterator());
        when(mockSession.query(Person.class, "MATCH (p:Person) RETURN p", Collections.emptyMap())).thenReturn(iterable);

        Stream<Person> peopleStream = executor.stream(Person.class, "MATCH (p:Person) RETURN p", Collections.emptyMap());
        verify(mockSession).clear();
        assertEquals(2L, peopleStream.count());
    }

    @Test
    public void testWriteAndCountOperationsReleaseSessionOnException() {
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

        // Every failed operation cleared its session and returned it to the pool, so the single
        // pooled session was reused throughout and no second session was ever opened.
        verify(mockSession, times(8)).clear();
        verify(mockSessionFactory, times(1)).openSession();
    }

    // Resource lifecycle

    @Test
    public void testCall_PropagatesException() {
        assertThrows(RuntimeException.class, () -> executor.call(s -> {
            throw new RuntimeException("boom");
        }));
        verify(mockSession).clear();
    }

    @Test
    public void testRun_ClearFailureDoesNotMaskActionFailureAndDiscardsSession() {
        final RuntimeException actionFailure = new RuntimeException("action failed");
        doThrow(new RuntimeException("clear failed")).when(mockSession).clear();

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        assertSame(actionFailure, thrown);

        // A session whose mapping context could not be cleared must never be reused.
        executor.run(s -> {
        });
        verify(mockSessionFactory, times(2)).openSession();
    }

    @Test
    public void testRun_LeakedNestedTransactionIsFullyUnwound() {
        // OGM "extended" transaction: beginTransaction() called twice on the same session returns
        // the same underlying transaction with an incremented nesting count. One rollback()/close()
        // pair only pops one level (rollback merely marks ROLLBACK_PENDING), so the transaction is
        // still current after the first pair; only the root-level pair actually rolls back and
        // deregisters it. closeSession must keep unwinding until no live transaction remains.
        Transaction tx = mock(Transaction.class);
        when(mockSession.getTransaction()).thenReturn(tx, tx, (Transaction) null);

        executor.run(s -> {
            s.beginTransaction();
            s.beginTransaction();
        });

        verify(tx, times(2)).rollback();
        verify(tx, times(2)).close();
        // Fully unwound, so the session is safe to pool.
        verify(mockSession).clear();
    }

    @Test
    public void testRun_LeakedTransactionIsRolledBackBeforePooling() {
        Transaction tx = mock(Transaction.class);
        // The transaction is still current after the action returns, and gone once one
        // rollback()/close() pair has run.
        when(mockSession.getTransaction()).thenReturn(tx, (Transaction) null);

        executor.run(s -> s.beginTransaction());

        verify(tx).rollback();
        verify(tx).close();
        verify(mockSession).clear();
    }

    @Test
    public void testRun_PropagatesException() {
        // Session must still be cleared even if the action throws.
        assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw new RuntimeException("boom");
        }));
        verify(mockSession).clear();
    }

    @Test
    public void testRun_TransactionInspectionFailureDoesNotMaskActionFailure() {
        final RuntimeException actionFailure = new RuntimeException("action failed");
        when(mockSession.getTransaction()).thenThrow(new RuntimeException("inspection failed"));

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        assertSame(actionFailure, thrown);
        verify(mockSession, never()).clear();
    }

    @Test
    public void testRun_TransactionRollbackFailure_DiscardsSession() {
        Transaction tx = mock(Transaction.class);
        when(mockSession.getTransaction()).thenReturn(tx);
        doThrow(new RuntimeException("rollback failed")).when(tx).rollback();

        executor.run(s -> s.beginTransaction());

        // A session whose transaction could not be rolled back must not be pooled; it is still
        // cleared before being discarded (releases its mapping context), and the next borrower
        // gets a fresh session instead.
        verify(mockSession).clear();
        executor.run(s -> {
        });
        verify(mockSessionFactory, times(2)).openSession();
    }

    // Additional contracts

    @Test
    public void testNullTolerantArgumentsAreForwarded() {
        final Collection<Person> expected = Collections.emptyList();
        final Class<Person> type = Person.class;

        when(mockSession.loadAll(type, (Filters) null)).thenReturn(expected);
        assertSame(expected, executor.loadAll(type, (Filters) null));

        when(mockSession.loadAll(type, (SortOrder) null)).thenReturn(expected);
        assertSame(expected, executor.loadAll(type, (SortOrder) null));

        when(mockSession.loadAll(type, (Pagination) null)).thenReturn(expected);
        assertSame(expected, executor.loadAll(type, (Pagination) null));

        // ids / sortOrder of the ids overloads are not validated here (OGM tolerates them for unmapped types)
        when(mockSession.loadAll(type, (Collection<Long>) null)).thenReturn(expected);
        assertSame(expected, executor.loadAll(type, (Collection<Long>) null));

        // objects overloads: null is passed through (OGM returns it as-is)
        executor.loadAll((Collection<Person>) null);
        verify(mockSession).loadAll((Collection<Person>) null);
        executor.loadAll((Collection<Person>) null, (SortOrder) null);
        verify(mockSession).loadAll((Collection<Person>) null, (SortOrder) null);

        // getGraphId: null is passed through (OGM returns null for it)
        executor.getGraphId(null);
        verify(mockSession).resolveGraphIdFor(null);
    }

    @Test
    public void testNullRequiredArgumentsRejectedWithIae() {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "x");
        final SortOrder sortOrder = new SortOrder();
        final Pagination pagination = new Pagination(0, 10);
        final List<Long> ids = List.of(1L);
        final Map<String, Object> params = Collections.emptyMap();
        final Class<Person> nullClass = null;

        // load: targetClass and id
        assertThrows(IllegalArgumentException.class, () -> executor.load(nullClass, 1L));
        assertThrows(IllegalArgumentException.class, () -> executor.load(nullClass, 1L, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.load(Person.class, null));
        assertThrows(IllegalArgumentException.class, () -> executor.load(Person.class, null, 1));

        // loadAll by ids: targetClass
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, sortOrder));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, sortOrder, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, pagination));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, pagination, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, sortOrder, pagination));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, ids, sortOrder, pagination, 1));

        // loadAll by class: targetClass
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, sortOrder));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, sortOrder, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, pagination));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, pagination, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, sortOrder, pagination));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, sortOrder, pagination, 1));

        // loadAll by single Filter: targetClass and filter
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, filter));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, sortOrder));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, sortOrder, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, pagination));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, pagination, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, sortOrder, pagination));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Person.class, (Filter) null, sortOrder, pagination, 1));

        // loadAll by Filters: targetClass
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, new Filters()));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(nullClass, new Filters(), sortOrder, pagination, 1));

        // save / delete / deleteAll
        assertThrows(IllegalArgumentException.class, () -> executor.save(null));
        assertThrows(IllegalArgumentException.class, () -> executor.save(null, 1));
        assertThrows(IllegalArgumentException.class, () -> executor.delete(null));
        assertThrows(IllegalArgumentException.class, () -> executor.deleteAll(null));

        // query methods: targetClass, cypher, parameters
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

        // Validation happens before a session is borrowed.
        verify(mockSessionFactory, never()).openSession();
    }

    @Test
    public void testCall() {
        String result = executor.call(s -> {
            assertSame(mockSession, s);
            return "ok";
        });
        assertEquals("ok", result);
        verify(mockSession).clear();
    }

    @Test
    public void testCall_ReturnsNull() {
        // The session-managed call may legitimately return null.
        Object result = executor.call(s -> null);
        assertNull(result);
        verify(mockSession).clear();
    }

    @Test
    public void testLoad_ById() {
        Person p = new Person();
        when(mockSession.load(Person.class, 42L)).thenReturn(p);
        assertSame(p, executor.load(Person.class, 42L));
        verify(mockSession).load(Person.class, 42L);
    }

    @Test
    public void testLoad_ByIdWithDepth() {
        Person p = new Person();
        when(mockSession.load(Person.class, 42L, 2)).thenReturn(p);
        assertSame(p, executor.load(Person.class, 42L, 2));
        verify(mockSession).load(Person.class, 42L, 2);
    }

    @Test
    public void testLoad_ByStringId() {
        StringIdEntity entity = new StringIdEntity();
        when(mockSession.load(StringIdEntity.class, "sku-1")).thenReturn(entity);

        assertSame(entity, executor.load(StringIdEntity.class, "sku-1"));
        verify(mockSession).load(StringIdEntity.class, "sku-1");
    }

    @Test
    public void testLoad_ReturnsNullWhenSessionReturnsNull() {
        when(mockSession.load(Person.class, 999L)).thenReturn(null);
        assertNull(executor.load(Person.class, 999L));
    }

    @Test
    public void testLoadAll_EmptyCollection() {
        Collection<Long> ids = Collections.emptyList();
        when(mockSession.loadAll(Person.class, ids)).thenReturn(Collections.<Person> emptyList());
        Collection<Person> actual = executor.loadAll(Person.class, ids);
        assertEquals(0, actual.size());
        assertTrue(actual.isEmpty());
    }

    @Test
    public void testLoadAll_ByIds() {
        Collection<Long> ids = Arrays.asList(1L, 2L);
        Collection<Person> expected = Arrays.asList(new Person(), new Person());
        when(mockSession.loadAll(Person.class, ids)).thenReturn(expected);
        Collection<Person> actual = executor.loadAll(Person.class, ids);
        assertEquals(2, actual.size());
    }

    @Test
    public void testLoadAll_ByIdsWithDepth() {
        Collection<Long> ids = Arrays.asList(1L);
        when(mockSession.loadAll(Person.class, ids, 1)).thenReturn(Collections.singletonList(new Person()));
        Collection<Person> actual = executor.loadAll(Person.class, ids, 1);
        assertEquals(1, actual.size());
    }

    @Test
    public void testLoadAll_ByIdsWithPagination() {
        Collection<Long> ids = Arrays.asList(1L);
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, ids, pagination)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, pagination).size());
    }

    @Test
    public void testLoadAll_ByIdsWithPaginationAndDepth() {
        Collection<Long> ids = Arrays.asList(1L);
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, ids, pagination, 1)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, pagination, 1).size());
    }

    @Test
    public void testLoadAll_ByIdsWithSortOrder() {
        Collection<Long> ids = Arrays.asList(1L);
        SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(Person.class, ids, sortOrder)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, sortOrder).size());
    }

    @Test
    public void testLoadAll_ByIdsWithSortOrderAndDepth() {
        Collection<Long> ids = Arrays.asList(1L);
        SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(Person.class, ids, sortOrder, 1)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, sortOrder, 1).size());
    }

    @Test
    public void testLoadAll_ByIdsWithSortOrderAndPagination() {
        Collection<Long> ids = Arrays.asList(1L);
        SortOrder sortOrder = new SortOrder();
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, ids, sortOrder, pagination)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, sortOrder, pagination).size());
    }

    @Test
    public void testLoadAll_ByIdsWithSortOrderPaginationAndDepth() {
        Collection<Long> ids = Arrays.asList(1L);
        SortOrder sortOrder = new SortOrder();
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, ids, sortOrder, pagination, 2)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, ids, sortOrder, pagination, 2).size());
    }

    @Test
    public void testLoadAll_ByStringIds() {
        Collection<String> ids = Arrays.asList("sku-1", "sku-2");
        Collection<StringIdEntity> expected = Arrays.asList(new StringIdEntity(), new StringIdEntity());
        when(mockSession.loadAll(StringIdEntity.class, ids)).thenReturn(expected);

        Collection<StringIdEntity> actual = executor.loadAll(StringIdEntity.class, ids);

        assertEquals(2, actual.size());
        verify(mockSession).loadAll(StringIdEntity.class, ids);
    }

    @Test
    public void testLoadAll_Class() {
        when(mockSession.loadAll(Person.class)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class).size());
    }

    @Test
    public void testLoadAll_ClassWithDepth() {
        when(mockSession.loadAll(Person.class, 1)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, 1).size());
    }

    @Test
    public void testLoadAll_ClassWithPagination() {
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, pagination)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, pagination).size());
    }

    @Test
    public void testLoadAll_ClassWithPaginationAndDepth() {
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, pagination, 1)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, pagination, 1).size());
    }

    @Test
    public void testLoadAll_ClassWithSortOrder() {
        SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(Person.class, sortOrder)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, sortOrder).size());
    }

    @Test
    public void testLoadAll_ClassWithSortOrderAndDepth() {
        SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(Person.class, sortOrder, 1)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, sortOrder, 1).size());
    }

    @Test
    public void testLoadAll_ClassWithSortOrderAndPagination() {
        SortOrder sortOrder = new SortOrder();
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, sortOrder, pagination)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, sortOrder, pagination).size());
    }

    @Test
    public void testLoadAll_ClassWithSortOrderPaginationAndDepth() {
        SortOrder sortOrder = new SortOrder();
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(Person.class, sortOrder, pagination, 1)).thenReturn(Collections.singletonList(new Person()));
        assertEquals(1, executor.loadAll(Person.class, sortOrder, pagination, 1).size());
    }

    @Test
    public void testLoadAll_Objects() {
        Collection<Person> objs = Arrays.asList(new Person());
        when(mockSession.loadAll(objs)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs).size());
    }

    @Test
    public void testLoadAll_ObjectsWithDepth() {
        Collection<Person> objs = Arrays.asList(new Person());
        when(mockSession.loadAll(objs, 1)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, 1).size());
    }

    @Test
    public void testLoadAll_ObjectsWithPagination() {
        Collection<Person> objs = Arrays.asList(new Person());
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(objs, pagination)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, pagination).size());
    }

    @Test
    public void testLoadAll_ObjectsWithPaginationAndDepth() {
        Collection<Person> objs = Arrays.asList(new Person());
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(objs, pagination, 1)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, pagination, 1).size());
    }

    @Test
    public void testLoadAll_ObjectsWithSortOrder() {
        Collection<Person> objs = Arrays.asList(new Person());
        SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(objs, sortOrder)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, sortOrder).size());
    }

    @Test
    public void testLoadAll_ObjectsWithSortOrderAndDepth() {
        Collection<Person> objs = Arrays.asList(new Person());
        SortOrder sortOrder = new SortOrder();
        when(mockSession.loadAll(objs, sortOrder, 1)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, sortOrder, 1).size());
    }

    @Test
    public void testLoadAll_ObjectsWithSortOrderAndPagination() {
        Collection<Person> objs = Arrays.asList(new Person());
        SortOrder sortOrder = new SortOrder();
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(objs, sortOrder, pagination)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, sortOrder, pagination).size());
    }

    @Test
    public void testLoadAll_ObjectsWithSortOrderPaginationAndDepth() {
        Collection<Person> objs = Arrays.asList(new Person());
        SortOrder sortOrder = new SortOrder();
        Pagination pagination = new Pagination(0, 10);
        when(mockSession.loadAll(objs, sortOrder, pagination, 1)).thenReturn(objs);
        assertEquals(1, executor.loadAll(objs, sortOrder, pagination, 1).size());
    }

    @Test
    public void testOpenSession() {
        Session session = executor.openSession();
        assertSame(mockSession, session);
        verify(mockSessionFactory, atLeastOnce()).openSession();
    }

    @Test
    public void testRun() {
        AtomicBoolean invoked = new AtomicBoolean(false);
        executor.run(s -> {
            invoked.set(true);
            assertSame(mockSession, s);
        });
        assertTrue(invoked.get());
        // Session is cleared and returned to the pool.
        verify(mockSession).clear();
    }

    @Test
    public void testRun_SessionIsActuallyPassed() {
        AtomicInteger seen = new AtomicInteger();
        executor.run(s -> {
            if (s == mockSession) {
                seen.incrementAndGet();
            }
        });
        assertEquals(1, seen.get());
    }

    @Test
    public void testRunAndCallRejectNullActions() {
        assertThrows(IllegalArgumentException.class, () -> executor.run(null));
        assertThrows(IllegalArgumentException.class, () -> executor.call(null));
    }

    @Test
    public void testSave() {
        Person p = new Person();
        executor.save(p);
        verify(mockSession).save(p);
        verify(mockSession).clear();
    }

    @Test
    public void testSave_WithDepth() {
        Person p = new Person();
        executor.save(p, 2);
        verify(mockSession).save(p, 2);
        verify(mockSession).clear();
    }

    @Test
    public void testSessionPool_ReusesSession() {
        // Two sequential operations should reuse the same pooled session.
        executor.run(s -> {
            /* no-op */ });
        executor.run(s -> {
            /* no-op */ });
        verify(mockSessionFactory, atLeastOnce()).openSession();
        verify(mockSession, atLeastOnce()).clear();
    }

    /** Sample entity class used as the targetClass argument in load/save/delete tests. */
    public static class Person {
        private Long id;
        private String name;

        public Long getId() {
            return id;
        }

        public void setId(Long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }
    }

    public static class StringIdEntity {
        private String id;

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }
    }
}
