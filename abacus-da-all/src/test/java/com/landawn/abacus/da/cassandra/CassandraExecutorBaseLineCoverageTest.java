package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.da.cassandra.CassandraExecutorBaseTestSupport.SliceNKeylessEntity;
import com.landawn.abacus.da.cassandra.CassandraExecutorBaseTestSupport.TestCassandraExecutor;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Covers key registration, batch guards, UDT field order and read-only mapping in {@link CassandraExecutorBase}.
 */
class CassandraExecutorBaseLineCoverageTest extends MockitoTestBase {

    @com.landawn.abacus.annotation.Entity
    @com.landawn.abacus.annotation.AccessFieldByMethod
    public static class Projection {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Projection getParent() {
            return null;
        }
    }

    @Test
    void unavailableReadOnlyIntermediateSkipsConversionForBothMappingPaths() {
        final CassandraExecutorBase.PropertyReader<String> reader = (property, value, index) -> {
            if (index != 0) {
                throw new AssertionError("Attempted to decode a value that cannot be assigned");
            }

            return value;
        };

        final List<String> columns = List.of("name", "parent.name");
        final Projection single = CassandraExecutorBase.readEntity("one", Projection.class, 2, columns::get, reader);
        final Projection mapped = CassandraExecutorBase.entityMapper(Projection.class, 2, columns::get, reader).apply("two");
        assertEquals("one", single.getName());
        assertEquals("two", mapped.getName());
    }

    @Test
    void driverDefinitionsWithDifferentFieldOrderKeepIndependentMappings() {
        final Object first = new Object();
        final Object other = new Object();
        final var binding = CassandraExecutorBase.udtBeanBinding(Projection.class, first, ignored -> List.of("name", "unknown"));
        final var reordered = CassandraExecutorBase.udtBeanBinding(Projection.class, other, ignored -> List.of("unknown", "name"));

        assertEquals("name", binding.property(0).name);
        assertNull(reordered.property(0));
        assertSame(binding, CassandraExecutorBase.udtBeanBinding(Projection.class, first, ignored -> {
            throw new AssertionError("A repeated driver definition should reuse its resolved properties");
        }));
    }

    @Test
    void getKeyNamesReturnsTheListPublishedByTheThreadThatWonTheCache() throws Exception {
        final List<String> names = loadKeyNamesConcurrently(RaceKeyNamesEntity.class);

        assertEquals(List.of("id"), names);
    }

    @Test
    void getKeyNameSetReturnsTheSetPublishedByTheThreadThatWonTheCache() throws Exception {
        CassandraExecutorBase.entityKeyNamesMap.remove(RaceKeyNameSetEntity.class);
        final int threads = 8;
        final CyclicBarrier start = new CyclicBarrier(threads);
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            final List<Future<Set<String>>> futures = new ArrayList<>(threads);

            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return CassandraExecutorBase.getKeyNameSet(RaceKeyNameSetEntity.class);
                }));
            }

            final Set<String> winner = futures.get(0).get(30, TimeUnit.SECONDS);

            for (final Future<Set<String>> future : futures) {
                assertSame(winner, future.get(30, TimeUnit.SECONDS));
            }

            assertEquals(Set.of("id"), winner);
            assertNull(CassandraExecutorBase.entityKeyNamesMap.get(RaceKeyNameSetEntity.class),
                    "An inferred key must not retain its class in the process-wide registry");
        } finally {
            pool.shutdownNow();
            CassandraExecutorBase.entityKeyNamesMap.remove(RaceKeyNameSetEntity.class);
        }
    }

    /** Every entry point reports a class without a key alike: which class, and how to declare its key. */
    private static void assertNoKeyNames(final IllegalArgumentException exception) {
        assertEquals("No key names defined for entity class: " + ClassUtil.getCanonicalClassName(SliceNKeylessEntity.class)
                + " (annotate the key properties with @Id or register them via registerKeys)", exception.getMessage());
    }

    @Test
    void idsToConditionRejectsABeanThatDeclaresNoKey() {
        assertNoKeyNames(assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.idsToCondition(SliceNKeylessEntity.class, 1)));
    }

    @Test
    void entityToConditionRejectsABeanThatDeclaresNoKey() {
        final SliceNKeylessEntity entity = new SliceNKeylessEntity();
        entity.setName("ada");

        final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedEntityToCondition(entity));

        assertNoKeyNames(exception);
    }

    @Test
    void entityToConditionRejectsACollectionOfABeanThatDeclaresNoKey() {
        final SliceNKeylessEntity entity = new SliceNKeylessEntity();
        entity.setName("ada");

        final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
                () -> TestCassandraExecutor.exposedEntityToConditionCollection(SliceNKeylessEntity.class, List.of(entity)));

        assertNoKeyNames(exception);
    }

    @Test
    void entityToConditionRejectsABlankOrNullSingleKeyInsideACollection() {
        final BlankCodeEntity blank = new BlankCodeEntity();
        blank.setCode("");
        final BlankCodeEntity missing = new BlankCodeEntity();

        final IllegalArgumentException blankKey = assertThrows(IllegalArgumentException.class,
                () -> TestCassandraExecutor.exposedEntityToConditionCollection(BlankCodeEntity.class, List.of(blank)));
        final IllegalArgumentException nullKey = assertThrows(IllegalArgumentException.class,
                () -> TestCassandraExecutor.exposedEntityToConditionCollection(BlankCodeEntity.class, List.of(missing)));

        assertEquals("No property value specified in entity for key name: code", blankKey.getMessage());
        assertEquals("No property value specified in entity for key name: code", nullKey.getMessage());
    }

    @Test
    void defaultUpdatePropNamesOfRejectsAMapEntityWhoseKeyIsNotAPropertyName() {
        final IntegerKeyedMapEntity entity = new IntegerKeyedMapEntity();
        entity.put(7, "x");

        final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutorBase.defaultUpdatePropNamesOf(entity, NamingPolicy.SNAKE_CASE));

        assertEquals(
                "Map entity keys must be property names, but found: 7 in Map entity of class: " + ClassUtil.getCanonicalClassName(IntegerKeyedMapEntity.class),
                exception.getMessage());
    }

    @Test
    void prepareBatchMapUpdateRejectsAClassThatDeclaresNoKey() {
        final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
                () -> new TestCassandraExecutor().prepareBatchMapUpdateForTest(SliceNKeylessEntity.class, Map.of("name", "ada")));

        assertNoKeyNames(exception);
    }

    @Test
    void prepareBatchMapUpdateRejectsDuplicatePrimaryKeyBeforeChoosingARow() {
        final Map<String, Object> row = new IdentityHashMap<>();
        row.put("id", 41);
        row.put(new String("id"), 42);
        row.put("name", "ada");

        final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
                () -> new TestCassandraExecutor().prepareBatchMapUpdateForTest(BlankIdEntity.class, row));

        assertEquals("Duplicate property name in batch update row", exception.getMessage());
        assertEquals(3, row.size());
    }

    @Test
    void prepareBatchMapUpdateRejectsABlankCharSequenceKey() {
        final Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", "");
        row.put("name", "ada");

        final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
                () -> new TestCassandraExecutor().prepareBatchMapUpdateForTest(BlankIdEntity.class, row));

        assertEquals("No property value specified for key name: id", exception.getMessage());
    }

    private static List<String> loadKeyNamesConcurrently(final Class<?> entityClass) throws Exception {
        CassandraExecutorBase.entityKeyNamesMap.remove(entityClass);
        final int threads = 8;
        final CyclicBarrier start = new CyclicBarrier(threads);
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            final List<Future<List<String>>> futures = new ArrayList<>(threads);

            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return CassandraExecutorBase.getKeyNames(entityClass);
                }));
            }

            final List<String> winner = futures.get(0).get(30, TimeUnit.SECONDS);

            for (final Future<List<String>> future : futures) {
                assertSame(winner, future.get(30, TimeUnit.SECONDS));
            }

            return winner;
        } finally {
            pool.shutdownNow();
            CassandraExecutorBase.entityKeyNamesMap.remove(entityClass);
        }
    }

    /** Cold bean used for concurrent first access to inferred key names. */
    public static class RaceKeyNamesEntity {
        @Id
        private Long id;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }
    }

    public static class RaceKeyNameSetEntity {
        @Id
        private Long id;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }
    }

    public static class BlankCodeEntity {
        @Id
        private String code;

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }
    }

    public static class BlankIdEntity {
        @Id
        private String id;

        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @com.landawn.abacus.annotation.Entity
    public static class IntegerKeyedMapEntity extends LinkedHashMap<Integer, Object> {
        private static final long serialVersionUID = 1L;

        public Long getId() {
            return (Long) get(0);
        }

        public void setId(final Long id) {
            put(0, id);
        }
    }
}
