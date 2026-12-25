package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.cassandra.CassandraExecutorBaseTestSupport.TestCassandraExecutor;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.pool.PoolableAdapter;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.NamingPolicy;

class CassandraSharedContractTest {
    @Table(name = "items")
    public record KeylessItem(String name) {
    }

    @Table(name = "items")
    public record BatchAccount(@Id @Column(name = "user_id") long id, @Column(name = "full_name") String label) {
    }

    @Entity
    public static class RenamedKey extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        @Id
        @Column(name = "item_code")
        private String keyCode;

        public String getKeyCode() {
            return keyCode;
        }

        public void setKeyCode(final String code) {
            keyCode = code;
            put("key_code", code);
        }
    }

    @Test
    void mapKeyPropertyRemainsExcludedWhenItsColumnHasAnotherName() {
        final RenamedKey values = new RenamedKey();
        values.setKeyCode("k");
        values.put("label", "Ada");
        assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNamesOf(values, NamingPolicy.SNAKE_CASE)));
    }

    @Test
    void explicitlyRestrictedUpdateWorksWithoutKeyMetadata() {
        final var executor = new TestCassandraExecutor();
        final var update = executor.prepareUpdate(KeylessItem.class, Map.of("name", "Ada"), Filters.eq("code", 3));
        assertEquals("UPDATE items SET name = :name WHERE code = :code", update.query());
        assertEquals(List.of("Ada", 3), update.parameters());
        assertNull(CassandraExecutorBase.fieldOnlyPropInfoShadowedByGetterAlias(KeylessItem.class, "name", null));
    }

    @Test
    void nullMapKeyCannotSatisfyAMissingBatchKey() {
        final Map<String, Object> row = new LinkedHashMap<>();
        row.put(null, 1);
        row.put("label", "Ada");
        final var executor = new TestCassandraExecutor();
        final var error = assertThrows(IllegalArgumentException.class, () -> executor.prepareBatchMapUpdate(BatchAccount.class, row));
        assertTrue(error.getMessage().contains("Missing required key property: id"), error.getMessage());
        assertEquals(1, row.get(null));
    }

    @Test
    void rawKeyExpressionsAreNotComparedAsColumnNames() {
        final var targetsKey = CqlColumns.targetsKeyColumn(null, null, Set.of("tags['code']"));
        assertFalse(targetsKey.test("tags"));
        assertFalse(targetsKey.test("code"));
    }

    @Test
    void compatibleBlobTargetsReuseTheDriversReadOnlyWindow() {
        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 1, 2, 3 }, 1, 1).asReadOnlyBuffer();
        assertSame(bytes, CassandraValues.convertBlob(bytes, ByteBuffer.class));
        assertSame(bytes, CassandraValues.convertBlob(bytes, Comparable.class));
        assertEquals(1, bytes.position());
        assertEquals(1, bytes.remaining());
    }

    @Test
    void namedMarkersCanBeUsedAsMapKeysAndValuesInOneExpression() {
        final ParsedCql parsed = ParsedCql.parse("UPDATE t SET n=:first, attrs={:key: :value}");
        assertEquals("UPDATE t SET n=?, attrs={?: ?}", parsed.parameterizedCql());
        assertEquals(Map.of(0, "first", 1, "key", 2, "value"), parsed.namedParameters());
    }

    @Test
    @SuppressWarnings("unchecked")
    void statementPreparedDuringShutdownSurvivesARejectedCacheWrite() {
        final KeyedObjectPool<Object, PoolableAdapter<String>> cache = mock(KeyedObjectPool.class);
        final IllegalStateException failure = new IllegalStateException("write rejected");
        doThrow(failure).when(cache).put(eq("select"), any());
        assertSame(failure, assertThrows(IllegalStateException.class, () -> CassandraExecutorBase.cachedStatement(cache, "select", () -> "first")));
        when(cache.isClosed()).thenReturn(false, false, true);
        assertEquals("second", CassandraExecutorBase.cachedStatement(cache, "select", () -> "second"));
    }

    @Test
    void callerWaitingToStartMappingObservesTheResultPublishedWhileItWaited() throws Exception {
        final AtomicInteger calls = new AtomicInteger();
        final var mapping = AsyncCassandraExecutorBase.<String, String> memoize(value -> {
            calls.incrementAndGet();
            return value;
        });
        final FutureTask<String> second = new FutureTask<>(() -> mapping.apply("second"));
        // Hold the mapper's monitor so the other caller passes its fast path before the result is published.
        synchronized (mapping) {
            final Thread blocked = Thread.ofPlatform().daemon().start(second);
            final long start = System.nanoTime();
            while (blocked.getState() != Thread.State.BLOCKED && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5)) {
                Thread.sleep(1);
            }
            assertEquals(Thread.State.BLOCKED, blocked.getState());
            assertEquals("first", mapping.apply("first"));
        }
        assertEquals("first", second.get(5, TimeUnit.SECONDS));
        assertEquals(1, calls.get());
    }
}
