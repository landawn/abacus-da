/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.Tuple;

/**
 * Regression tests for a 2026-11-20 review of {@link CassandraExecutorBase} and
 * {@link AsyncCassandraExecutorBase}: the positional-{@code SP} scope no longer covers row mapping, batch-map rows get one
 * canonical SET order, and guards for the two {@code entityToCondition(Class, Collection)} read paths.
 */
public class CassandraExecutorBaseFix10Test extends CassandraExecutorBaseTestSupport {

    @SuppressWarnings("unchecked")
    private static ThreadLocal<Boolean> positionalSpThreadLocal() throws Exception {
        final Field field = CassandraExecutorBase.class.getDeclaredField("POSITIONAL_SP_PARAMETERS");
        field.setAccessible(true);
        return (ThreadLocal<Boolean>) field.get(null);
    }

    /** Records the positional-SP flag while a statement is "bound" (execute) and while its rows are mapped. */
    static final class ScopeProbeExecutor extends TestCassandraExecutor {
        final List<String> events = new ArrayList<>();
        Runnable duringMapping = null;
        RuntimeException mappingFailure = null;

        @Override
        public TestResultSet execute(final String query, final Object... parameters) {
            events.add("bind " + isPositionalSpParameters());
            return new TestResultSet();
        }

        private void mapping() {
            events.add("map " + isPositionalSpParameters());

            if (duringMapping != null) {
                final Runnable r = duringMapping;
                duringMapping = null;
                r.run();
                events.add("map-after-nested " + isPositionalSpParameters());
            }

            if (mappingFailure != null) {
                throw mappingFailure;
            }
        }

        @Override
        protected <T> List<T> toList(final Class<T> targetClass, final TestResultSet resultSet) {
            mapping();
            return new ArrayList<>();
        }

        @Override
        protected Dataset extractData(final Class<?> targetClass, final TestResultSet resultSet) {
            mapping();
            return Dataset.empty();
        }

        @Override
        protected <T> T fetchOnlyOne(final Class<T> targetClass, final TestResultSet resultSet) {
            mapping();
            return null;
        }

        /** Mirrors the shipped executors' gett(Class, Collection, Condition): execute(SP), then fetchOnlyOne. */
        <T> T gettLikeShippedExecutors(final Class<T> targetClass, final Condition whereClause) {
            final SP cp = prepareQuery(targetClass, null, whereClause, 2);
            return fetchOnlyOne(targetClass, execute(cp));
        }
    }

    /**
     * Guard: the get/gett path maps through fetchOnlyOne after execute(SP) has returned,
     * so the positional-SP scope (which execute(SP) opens and closes around the binding) never covers that mapping: sync, as
     * the driver 3 and 4 executors' gett do it, and async, inside get() on the returned future. The pre-fix tree behaved so.
     */
    @Test
    public void testGetAndGettMapThroughFetchOnlyOneOutsideThePositionalSpScope() throws Exception {
        final ScopeProbeExecutor probe = new ScopeProbeExecutor();
        final AsyncCassandraExecutorBase<TestRow, TestResultSet, TestStatement, TestPreparedStatement, TestBatchType> async = new AsyncCassandraExecutorBase<>(
                probe) {
            @Override
            public com.landawn.abacus.util.ContinuableFuture<TestResultSet> execute(final String query) {
                return com.landawn.abacus.util.ContinuableFuture.completed(new TestResultSet());
            }

            @Override
            public com.landawn.abacus.util.ContinuableFuture<TestResultSet> execute(final String query, final Object... parameters) {
                probe.events.add("bind " + CassandraExecutorBase.isPositionalSpParameters());
                return com.landawn.abacus.util.ContinuableFuture.completed(new TestResultSet());
            }

            @Override
            public com.landawn.abacus.util.ContinuableFuture<TestResultSet> execute(final String query, final Map<String, Object> parameters) {
                return com.landawn.abacus.util.ContinuableFuture.completed(new TestResultSet());
            }

            @Override
            public com.landawn.abacus.util.ContinuableFuture<TestResultSet> execute(final TestStatement statement) {
                return com.landawn.abacus.util.ContinuableFuture.completed(new TestResultSet());
            }
        };

        probe.gettLikeShippedExecutors(TestEntity.class, Filters.eq("id", 1L));
        async.gett(TestEntity.class, List.of("name"), Filters.eq("id", 1L)).get();
        async.get(TestEntity.class, List.of("name"), Filters.eq("id", 1L)).get();
        assertEquals(List.of("bind true", "map false", "bind true", "map false", "bind true", "map false"), probe.events);
        assertNull(positionalSpThreadLocal().get());
    }

    /**
     * list(Class, Condition) and query(Class, Condition) bind inside the positional-SP scope but map the rows
     * outside it, so user code run while mapping (a setter, converter or codec calling this executor) sees the flag cleared.
     * The pre-fix tree mapped with the flag set ("map true").
     */
    @Test
    public void testConditionListAndQueryMapRowsOutsideThePositionalSpScope() throws Exception {
        final ScopeProbeExecutor probe = new ScopeProbeExecutor();

        probe.list(TestEntity.class, Filters.eq("id", 1L));
        assertEquals(List.of("bind true", "map false"), probe.events);

        probe.events.clear();
        probe.list(TestEntity.class, List.of("name"), Filters.eq("id", 1L));
        assertEquals(List.of("bind true", "map false"), probe.events);

        probe.events.clear();
        probe.query(TestEntity.class, Filters.eq("id", 1L));
        assertEquals(List.of("bind true", "map false"), probe.events);

        probe.events.clear();
        probe.query(TestEntity.class, List.of("name"), Filters.eq("id", 1L));
        assertEquals(List.of("bind true", "map false"), probe.events);

        // Outside any scope nothing changes, and no thread-local value is left behind.
        probe.events.clear();
        probe.list(TestEntity.class, "SELECT * FROM test_entity WHERE id = ?", List.of(1L));
        probe.query(TestEntity.class, "SELECT * FROM test_entity WHERE id = ?", List.of(1L));
        assertEquals(List.of("bind false", "map false", "bind false", "map false"), probe.events);
        assertNull(positionalSpThreadLocal().get());
    }

    /**
     * A nested SP call made while mapping gets its own scope for its binding, mapping still sees the flag
     * cleared after it returns, and a mapping failure restores the scope state so the outermost scope removes the value.
     */
    @Test
    public void testNestedCallDuringMappingAndMappingFailureKeepTheScopeConsistent() throws Exception {
        final ScopeProbeExecutor probe = new ScopeProbeExecutor();
        probe.duringMapping = () -> probe.list(TestEntity.class, Filters.eq("id", 2L));

        probe.list(TestEntity.class, Filters.eq("id", 1L));
        assertEquals(List.of("bind true", "map false", "bind true", "map false", "map-after-nested false"), probe.events);
        assertNull(positionalSpThreadLocal().get());

        probe.events.clear();
        final IllegalStateException boom = new IllegalStateException("boom");
        probe.mappingFailure = boom;
        assertSame(boom, assertThrows(IllegalStateException.class, () -> probe.list(TestEntity.class, Filters.eq("id", 1L))));
        assertEquals(List.of("bind true", "map false"), probe.events);
        assertNull(positionalSpThreadLocal().get());

        // Inside an enclosing scope, a failing mapping step leaves the enclosing scope set.
        CassandraExecutorBase.withPositionalSpParameters(() -> {
            assertThrows(IllegalStateException.class, () -> CassandraExecutorBase.withoutPositionalSpParameters(() -> {
                assertFalse(CassandraExecutorBase.isPositionalSpParameters());
                throw boom;
            }));
            assertTrue(CassandraExecutorBase.isPositionalSpParameters());
            return null;
        });
        assertNull(positionalSpThreadLocal().get());

        // Outside a scope, withoutPositionalSpParameters creates no thread-local value.
        assertEquals("x", CassandraExecutorBase.withoutPositionalSpParameters(() -> "x"));
        assertNull(positionalSpThreadLocal().get());
    }

    /**
     * Async twin, guard: the asynchronous executors bind inside the scope and map their rows inside
     * {@code get()} on the returned future, after the scope has ended. The pre-fix tree behaved so too.
     */
    @Test
    public void testAsyncConditionListAndQueryMapRowsOutsideThePositionalSpScope() throws Exception {
        final ScopeProbeExecutor probe = new ScopeProbeExecutor();
        final AsyncCassandraExecutorBase<TestRow, TestResultSet, TestStatement, TestPreparedStatement, TestBatchType> async = new AsyncCassandraExecutorBase<>(
                probe) {
            @Override
            public com.landawn.abacus.util.ContinuableFuture<TestResultSet> execute(final String query) {
                return com.landawn.abacus.util.ContinuableFuture.completed(new TestResultSet());
            }

            @Override
            public com.landawn.abacus.util.ContinuableFuture<TestResultSet> execute(final String query, final Object... parameters) {
                probe.events.add("bind " + CassandraExecutorBase.isPositionalSpParameters());
                return com.landawn.abacus.util.ContinuableFuture.completed(new TestResultSet());
            }

            @Override
            public com.landawn.abacus.util.ContinuableFuture<TestResultSet> execute(final String query, final Map<String, Object> parameters) {
                return com.landawn.abacus.util.ContinuableFuture.completed(new TestResultSet());
            }

            @Override
            public com.landawn.abacus.util.ContinuableFuture<TestResultSet> execute(final TestStatement statement) {
                return com.landawn.abacus.util.ContinuableFuture.completed(new TestResultSet());
            }
        };

        async.list(TestEntity.class, Filters.eq("id", 1L)).get();
        async.query(TestEntity.class, Filters.eq("id", 1L)).get();
        assertEquals(List.of("bind true", "map false", "bind true", "map false"), probe.events);
        assertNull(positionalSpThreadLocal().get());
    }

    public static class CanonicalOrderEntity {
        @Id
        private Long id;
        private String zeta;
        private String alpha;
        private String mid;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getZeta() {
            return zeta;
        }

        public void setZeta(final String zeta) {
            this.zeta = zeta;
        }

        public String getAlpha() {
            return alpha;
        }

        public void setAlpha(final String alpha) {
            this.alpha = alpha;
        }

        public String getMid() {
            return mid;
        }

        public void setMid(final String mid) {
            this.mid = mid;
        }
    }

    private static Map<String, Object> row(final Object... keyValues) {
        final Map<String, Object> row = new LinkedHashMap<>();

        for (int i = 0; i < keyValues.length; i += 2) {
            row.put((String) keyValues[i], keyValues[i + 1]);
        }

        return row;
    }

    /**
     * Rows with the same keys in another order render one CQL text, with the SET columns in entity property
     * order and the parameters following them. The pre-fix tree followed each row's insertion order (two CQL texts).
     */
    @Test
    public void testBatchMapRowsWithTheSameKeysShareOneCqlText() {
        final SP first = executor.prepareBatchMapUpdateForTest(CanonicalOrderEntity.class, row("mid", "m1", "id", 1L, "alpha", "a1", "zeta", "z1"));
        final SP second = executor.prepareBatchMapUpdateForTest(CanonicalOrderEntity.class, row("alpha", "a2", "zeta", "z2", "id", 2L, "mid", "m2"));
        final SP third = executor.prepareBatchMapUpdateForTest(CanonicalOrderEntity.class, row("id", 3L, "zeta", "z3", "mid", "m3", "alpha", "a3"));

        assertEquals("UPDATE canonical_order_entity SET zeta = :zeta, alpha = :alpha, mid = :mid WHERE id = :id", first.query());
        assertEquals(first.query(), second.query());
        assertEquals(first.query(), third.query());
        assertEquals(List.of("z1", "a1", "m1", 1L), first.parameters());
        assertEquals(List.of("z2", "a2", "m2", 2L), second.parameters());
        assertEquals(List.of("z3", "a3", "m3", 3L), third.parameters());

        // A subset of the properties keeps the same relative order; a single property is unaffected.
        assertEquals("UPDATE canonical_order_entity SET zeta = :zeta, mid = :mid WHERE id = :id",
                executor.prepareBatchMapUpdateForTest(CanonicalOrderEntity.class, row("mid", "m", "zeta", "z", "id", 4L)).query());
        assertEquals("UPDATE canonical_order_entity SET alpha = :alpha WHERE id = :id",
                executor.prepareBatchMapUpdateForTest(CanonicalOrderEntity.class, row("alpha", "a", "id", 5L)).query());

        // The caller's map is not modified.
        final Map<String, Object> props = row("mid", "m", "id", 6L, "alpha", "a");
        executor.prepareBatchMapUpdateForTest(CanonicalOrderEntity.class, props);
        assertEquals(List.of("mid", "id", "alpha"), new ArrayList<>(props.keySet()));
    }

    public static class FieldKeyParent {
        public String id; //NOSONAR
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class HidingKeyChild extends FieldKeyParent {
        public String id; //NOSONAR hides FieldKeyParent.id
    }

    /**
     * An instance of a subclass is read through its own BeanInfo, the per-entity read that
     * entityToCondition(Object) uses, not through the key property resolved for {@code entityClass}: here the subclass hides
     * the public key field, so the two reads see different fields. An instance of exactly {@code entityClass} reads the
     * resolved property. A guard: the pre-fix tree behaved so too.
     */
    @Test
    public void testEntityToConditionCollectionReadsSubclassInstancesThroughTheirOwnBeanInfo() {
        final FieldKeyParent parent = new FieldKeyParent();
        parent.id = "p";
        final HidingKeyChild child = new HidingKeyChild();
        child.id = "c";
        ((FieldKeyParent) child).id = "hidden";

        final Condition childAlone = CassandraExecutorBase.entityToCondition(child);
        assertEquals(Filters.eq("id", "c"), childAlone);
        assertEquals(Filters.in("id", List.of("p", "c")), CassandraExecutorBase.entityToCondition(FieldKeyParent.class, List.of(parent, child)));
        assertEquals(Filters.in("id", List.of("p")), CassandraExecutorBase.entityToCondition(FieldKeyParent.class, List.of(parent)));
    }

    public static class Home {
        private String code;

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }
    }

    public static class NestedKeyHolder {
        private Home home;
        private String label;

        public Home getHome() {
            return home;
        }

        public void setHome(final Home home) {
            this.home = home;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    /**
     * Guard: a key name the BeanInfo resolves to no property of its own (here a nested path, put straight
     * into the key registry) is read per entity by {@code Beans.getPropValue}, by its own path rules; a missing value
     * is still rejected.
     */
    @Test
    public void testEntityToConditionCollectionReadsAnUnresolvedKeyNamePerEntity() {
        CassandraExecutorBase.entityKeyNamesMap.put(NestedKeyHolder.class, Tuple.of(ImmutableList.of("home.code"), ImmutableSet.of("home.code")));

        try {
            final NestedKeyHolder first = new NestedKeyHolder();
            first.setHome(new Home());
            first.getHome().setCode("h1");
            final NestedKeyHolder second = new NestedKeyHolder();
            second.setHome(new Home());
            second.getHome().setCode("h2");

            assertNull(com.landawn.abacus.parser.ParserUtil.getBeanInfo(NestedKeyHolder.class).getPropInfo("home.code"));
            assertEquals(Filters.in("home.code", List.of("h1", "h2")), CassandraExecutorBase.entityToCondition(NestedKeyHolder.class, List.of(first, second)));

            final NestedKeyHolder noKey = new NestedKeyHolder();
            noKey.setHome(new Home());
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.entityToCondition(NestedKeyHolder.class, List.of(first, noKey)));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(NestedKeyHolder.class);
        }
    }
}
