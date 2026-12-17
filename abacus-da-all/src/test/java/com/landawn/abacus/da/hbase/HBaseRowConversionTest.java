/*
 * Copyright (c) 2026, Haiyang Li.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.AbstractCollection;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.stream.Stream;

class HBaseRowConversionTest {

    @Test
    void scalarReadersAcceptPrimitiveClassTokensAndReturnBoxedValues() {
        final Result row = Result.create(List.of(cell("cf", "value", 1, "42")));
        assertEquals(42, HBaseExecutor.toEntity(row, int.class));
        assertEquals(42L, HBaseExecutor.toEntity(row, long.class));
        assertEquals(List.of(42, 42), HBaseExecutor.toList(List.of(row, Result.EMPTY_RESULT, row), int.class));
        assertTrue(HBaseExecutor.toEntity(Result.create(List.of(cell("cf", "flag", 1, "true"))), boolean.class));
    }

    @SuppressWarnings("deprecation")
    @Test
    void explicitRegistrationWinsIfAutomaticDiscoveryWasAlreadyInProgress() throws ReflectiveOperationException {
        try {
            // Publish the explicit key after the cache miss, before discovery returns its suggested default.
            try (var query = mockStatic(QueryUtil.class)) {
                query.when(() -> QueryUtil.idPropNames(RegisteredRow.class)).thenAnswer(call -> {
                    HBaseExecutor.registerRowKeyProperty(RegisteredRow.class, "externalKey");
                    return call.callRealMethod();
                });

                assertEquals("setExternalKey", HBaseExecutor.getRowKeySetMethod(RegisteredRow.class).getName());
                query.verify(() -> QueryUtil.idPropNames(RegisteredRow.class));
            }

            final RegisteredRow row = HBaseExecutor.toEntity(Result.create(List.of(cell("cf", "id", 7, "old-id"))), RegisteredRow.class);
            assertEquals("key", row.getExternalKey());
            assertEquals("old-id", row.getId());
            assertEquals("key", Bytes.toString(AnyPut.create(row).getRow()));

            HBaseExecutor.registerRowKeyProperty(RegisteredRow.class, "id");
            assertEquals("old-id", Bytes.toString(AnyPut.create(row).getRow()));
            final RegisteredRow remapped = HBaseExecutor.toEntity(Result.create(List.of(cell("cf", "externalKey", 7, "external"))), RegisteredRow.class);
            assertEquals("key", remapped.getId());
            assertEquals("external", remapped.getExternalKey());
        } finally {
            // Explicit registrations last for the lifetime of the class. Evict only this fixture so a
            // second run in the same JVM also exercises the initial cache miss.
            final var mappings = HBaseExecutor.class.getDeclaredField("MAPPINGS");
            mappings.setAccessible(true);
            ((ClassValue<?>) mappings.get(null)).remove(RegisteredRow.class);
        }
    }

    @Test
    void concurrentFirstLookupsReturnTheSameMapper() throws Exception {
        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));

        try (var executor = new HBaseExecutor(connection);
             var tasks = Executors.newVirtualThreadPerTaskExecutor()) {
            final CyclicBarrier start = new CyclicBarrier(8);
            final List<Future<HBaseExecutor.HBaseMapper<MapperRow, String>>> results = new ArrayList<>();
            for (int i = 0; i < start.getParties(); i++) {
                results.add(tasks.submit(() -> {
                    start.await(20, TimeUnit.SECONDS);
                    return executor.mapper(MapperRow.class);
                }));
            }

            for (final var result : results) {
                assertSame(result.get(20, TimeUnit.SECONDS), executor.mapper(MapperRow.class));
            }
        }
    }

    @Test
    void closingDuringScannerAcquisitionReleasesBothResources() throws Exception {
        final Connection connection = mock(Connection.class);
        final Table table = mock(Table.class);
        final Scan scan = new Scan();
        final ResultScanner scanner = mock(ResultScanner.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        when(connection.getTable(TableName.valueOf("t"))).thenReturn(table);
        when(scanner.iterator()).thenReturn(List.of(Result.EMPTY_RESULT).iterator());

        try (var executor = new HBaseExecutor(connection);
             Stream<Result> rows = executor.scan("t", scan)) {
            // Close after acquisition starts and before the scanner can be attached to the stream.
            when(table.getScanner(scan)).thenAnswer(call -> {
                rows.close();
                return scanner;
            });
            final Iterator<Result> iterator = rows.iterator();
            assertFalse(iterator.hasNext());
            assertFalse(iterator.hasNext());
        }
        verify(scanner).close();
        verify(table).close();
    }

    @Test
    void interleavedColumnsKeepSeparateTargetsAndOnlyTheNewestScalar() {
        final List<Cell> cells = List.of(cell("cf", "values", 7, "70"), cell("other", "values", 8, "80"), cell("cf", "name", 7, "new"),
                cell("cf", "history", 5, "A"), cell("cf", "history", 3, "B"), cell("unknown", "name", 3, "unknown"), cell("other", "values", 6, "60"),
                cell("cf", "values", 4, "40"), cell("cf", "name", 2, "old"), cell("other", "latest", 6, "C"), cell("other", "latest", 3, "D"));

        final VersionedRow row = HBaseExecutor.toEntity(Result.create(cells), VersionedRow.class);
        assertEquals("key", row.getId());
        assertEquals("new", row.name);
        assertEquals(List.of(HBaseColumn.valueOf(70, 7), HBaseColumn.valueOf(40, 4)), row.values);
        assertEquals(Map.of("5", HBaseColumn.valueOf("A", 5), "3", HBaseColumn.valueOf("B", 3)), row.history);
        assertEquals(List.of(HBaseColumn.valueOf(80, 8), HBaseColumn.valueOf(60, 6)), row.other.values);
        assertEquals(HBaseColumn.valueOf("C", 6), row.other.latest);

        final List<Put> puts = AnyPut.toPut(List.of(row, row));
        assertNotSame(puts.get(0).getFamilyCellMap().firstKey(), puts.get(1).getFamilyCellMap().firstKey());
        final List<Cell> stored = new ArrayList<>();
        puts.get(0).getFamilyCellMap().values().forEach(stored::addAll);
        stored.sort(CellComparator.getInstance());
        final VersionedRow reread = HBaseExecutor.toEntity(Result.create(stored), VersionedRow.class);
        assertEquals(row.values, reread.values);
        assertEquals(row.history, reread.history);
        assertEquals(row.other.values, reread.other.values);
        assertEquals(row.other.latest, reread.other.latest);
    }

    @Test
    void bothBatchConvertersTraverseTheInputOnceAndKeepQualifiersIndependent() {
        final VersionedRow row = new VersionedRow();
        row.setId("key");
        row.name = "Ada";

        final List<Put> puts = AnyPut.toPut(new OnePassBatch(List.of(row, row)));
        final Cell first = puts.get(0).getFamilyCellMap().firstEntry().getValue().get(0);
        first.getQualifierArray()[first.getQualifierOffset()] = 'X';

        assertTrue(puts.get(1).has(Bytes.toBytes("cf"), Bytes.toBytes("name")));
        final List<AnyPut> converted = AnyPut.create(new OnePassBatch(List.of(row, puts.get(1))));
        assertTrue(converted.get(0).has("cf", "name", "Ada"));
        assertTrue(converted.get(1).has("cf", "name", "Ada"));
    }

    private static final class OnePassBatch extends AbstractCollection<Object> {
        private final List<Object> rows;
        private boolean consumed;

        OnePassBatch(final List<Object> rows) {
            this.rows = rows;
        }

        @Override
        public Iterator<Object> iterator() {
            if (consumed) {
                throw new AssertionError("Input was read twice");
            }
            consumed = true;
            return rows.iterator();
        }

        @Override
        public int size() {
            return rows.size();
        }
    }

    @Test
    void scannerIsNotPolledAgainAfterExhaustionInsideOffset() throws Exception {
        final ResultScanner scanner = mock(ResultScanner.class);
        when(scanner.next()).thenReturn(Result.EMPTY_RESULT, Result.create(List.of(cell("cf", "name", 5, "v"))), null)
                .thenThrow(new AssertionError("Scanner already exhausted"));

        assertTrue(HBaseExecutor.toList(scanner, 2, 1, String.class).isEmpty());
        verify(scanner, times(3)).next();
        verify(scanner).close();
    }

    @Test
    void emptyWindowClosesScannerWithoutReadingItsOffset() throws Exception {
        final ResultScanner scanner = mock(ResultScanner.class);
        assertTrue(HBaseExecutor.toList(scanner, Integer.MAX_VALUE, 0, String.class).isEmpty());
        verify(scanner, never()).next();
        verify(scanner).close();
    }

    @Test
    void tryWithResourcesClosesAdminAndConnectionOnFailure() throws Exception {
        final Connection connection = mock(Connection.class);
        final Admin admin = mock(Admin.class);
        when(connection.getAdmin()).thenReturn(admin);

        assertThrows(IllegalStateException.class, () -> {
            try (HBaseExecutor executor = new HBaseExecutor(connection)) {
                assertEquals(admin, executor.admin());
                throw new IllegalStateException("operation failed");
            }
        });

        verify(admin).close();
        verify(connection).close();
    }

    private static Cell cell(final String family, final String qualifier, final long version, final String value) {
        return new KeyValue(Bytes.toBytes("key"), Bytes.toBytes(family), Bytes.toBytes(qualifier), version, Bytes.toBytes(value));
    }

    @ColumnFamily("cf")
    public static class VersionedRow {
        private String id;
        public String name;
        public List<HBaseColumn<Integer>> values;
        public Map<String, HBaseColumn<String>> history;
        @ColumnFamily("other")
        public Nested other;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    @com.landawn.abacus.annotation.Table(name = "rows")
    public static class MapperRow extends VersionedRow {
    }

    public static class Nested {
        public List<HBaseColumn<Integer>> values;
        public HBaseColumn<String> latest;
    }

    @ColumnFamily("cf")
    public static class RegisteredRow {
        private String id;
        private String externalKey;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getExternalKey() {
            return externalKey;
        }

        public void setExternalKey(final String externalKey) {
            this.externalKey = externalKey;
        }
    }
}
