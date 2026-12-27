/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static com.landawn.abacus.da.hbase.HBaseTestFixtures.cell;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.executorFor;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.oneCell;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.resultOf;
import static com.landawn.abacus.da.hbase.HBaseTestFixtures.resultWhoseScannerFails;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalMatchers.aryEq;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Cursor;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.coprocessor.Batch;
import org.apache.hadoop.hbase.client.metrics.ScanMetrics;
import org.apache.hadoop.hbase.ipc.CoprocessorRpcChannel;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Service;
import com.google.protobuf.StringValue;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.TestLogging;
import com.landawn.abacus.da.hbase.HBaseExecutor.HBaseMapper;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Unit tests for {@link HBaseExecutor} instance operations, table delegation, scanning,
 * coprocessors, and lifecycle, ordered to mirror {@link HBaseExecutor}.
 */
public class HBaseExecutorTest extends TestBase {

    private static final byte[] START = Bytes.toBytes("start");
    private static final byte[] END = Bytes.toBytes("end");
    private static final byte[] REGION = Bytes.toBytes("region");

    // --- Construction, admin(), connection(), async() ---

    @Test
    public void testConstructor_initializesAdminConnectionAndAsync() throws Exception {
        final Connection conn = mock(Connection.class);
        final Admin admin = mock(Admin.class);
        when(conn.getAdmin()).thenReturn(admin);

        try (HBaseExecutor executor = new HBaseExecutor(conn)) {
            assertSame(conn, executor.connection());
            assertSame(admin, executor.admin());
            assertNotNull(executor.async());
            assertSame(executor, executor.async().sync());
        }
    }

    @Test
    public void testConstructor_rejectsNullDependencies() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> new HBaseExecutor(null));

        final Connection conn = mock(Connection.class);
        assertThrows(IllegalArgumentException.class, () -> new HBaseExecutor(conn, null));
        verify(conn, never()).getAdmin();
    }

    // --- getTable() ---

    @Test
    public void testGetTable_invokesConnectionGetTable() throws Exception {
        final Connection conn = mock(Connection.class);
        final Table table = mock(Table.class);
        when(conn.getAdmin()).thenReturn(mock(Admin.class));
        when(conn.getTable(any(TableName.class))).thenReturn(table);

        try (HBaseExecutor executor = new HBaseExecutor(conn)) {
            assertSame(table, executor.getTable("some_table"));
            verify(conn).getTable(TableName.valueOf("some_table"));
        }
    }

    @Test
    public void testGetTable_logsWhenDebugIsEnabled() throws Exception {
        final Connection conn = mock(Connection.class);
        final Table table = mock(Table.class);
        when(conn.getAdmin()).thenReturn(mock(Admin.class));
        when(conn.getTable(TableName.valueOf("logged-table"))).thenReturn(table);

        try (AutoCloseable ignored = TestLogging.enableDebug(HBaseExecutor.class);
             HBaseExecutor executor = new HBaseExecutor(conn)) {
            assertTrue(LoggerFactory.getLogger(HBaseExecutor.class).isDebugEnabled());
            assertSame(table, executor.getTable("logged-table"));
        }
    }

    // --- mapper() ---

    @Test
    public void testMapper_byClassCachesAndAcceptsExplicitTableAndNullPolicy() throws Exception {
        final Connection conn = mock(Connection.class);
        when(conn.getAdmin()).thenReturn(mock(Admin.class));

        try (HBaseExecutor executor = new HBaseExecutor(conn)) {
            final HBaseMapper<Bean, String> cached1 = executor.mapper(Bean.class);
            final HBaseMapper<Bean, String> cached2 = executor.mapper(Bean.class);
            assertNotNull(cached1);
            assertSame(cached1, cached2);

            assertNotNull(executor.mapper(Bean.class, "explicit_table", null));
            assertNotNull(executor.mapper(Bean.class, "explicit_table", NamingPolicy.CAMEL_CASE));
        }
    }

    @Test
    public void testMapper_concurrentFirstLookupsReturnSameInstance() throws Exception {
        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));

        try (HBaseExecutor executor = new HBaseExecutor(connection);
             var tasks = Executors.newVirtualThreadPerTaskExecutor()) {
            final CyclicBarrier start = new CyclicBarrier(8);
            final List<Future<HBaseMapper<ConcurrentMapperRow, String>>> results = new ArrayList<>();
            for (int i = 0; i < start.getParties(); i++) {
                results.add(tasks.submit(() -> {
                    start.await(20, TimeUnit.SECONDS);
                    return executor.mapper(ConcurrentMapperRow.class);
                }));
            }

            for (final Future<HBaseMapper<ConcurrentMapperRow, String>> result : results) {
                assertSame(result.get(20, TimeUnit.SECONDS), executor.mapper(ConcurrentMapperRow.class));
            }
        }
    }

    // --- exists() ---

    @Test
    public void testExists_singleBatchAndAnyOverloadsDelegateToTable() throws Exception {
        final Table table = mock(Table.class);
        final Get get = new Get(Bytes.toBytes("k"));
        when(table.exists(any(Get.class))).thenReturn(true);
        when(table.exists(anyList())).thenReturn(new boolean[] { true, false });

        try (HBaseExecutor executor = executorFor(table)) {
            assertTrue(executor.exists("tbl", get));
            assertTrue(executor.exists("tbl", AnyGet.of("k")));
            assertEquals(List.of(true, false), executor.exists("tbl", Arrays.asList(new Get(Bytes.toBytes("k1")), new Get(Bytes.toBytes("k2")))));
            assertEquals(List.of(true, false), executor.exists("tbl", Arrays.asList(AnyGet.of("k1"), AnyGet.of("k2"))));
            verify(table, times(4)).close();
        }
    }

    @Test
    public void testExists_batchNullDriverFlagsReadAsEmptyList() throws Exception {
        final Table table = mock(Table.class);
        when(table.exists(anyList())).thenReturn(null);

        try (HBaseExecutor executor = executorFor("users", table)) {
            final List<Get> gets = List.of(new Get(Bytes.toBytes("u1")));
            assertEquals(List.of(), executor.exists("users", gets));
            assertEquals(List.of(), executor.exists("users", List.of(AnyGet.of("u1"))));

            final HBaseMapper<Bean, String> mapper = executor.mapper(Bean.class, "users", NamingPolicy.CAMEL_CASE);
            assertEquals(List.of(), mapper.exists(List.of("u1")));
            assertEquals(List.of(), mapper.exists(List.of(AnyGet.of("u1"))));

            final AsyncHBaseExecutor async = new AsyncHBaseExecutor(executor, new AsyncExecutor(Runnable::run));
            assertEquals(List.of(), async.exists("users", gets).get());

            when(table.exists(anyList())).thenReturn(new boolean[] { true, false });
            assertEquals(List.of(true, false), executor.exists("users", List.of(new Get(Bytes.toBytes("u1")), new Get(Bytes.toBytes("u2")))));
        }
    }

    // --- get() ---

    @Test
    public void testGet_rawOverloadsDelegateToTable() throws Exception {
        final Table table = mock(Table.class);
        final Result expected = oneCell("k", "info", "user_name", "A");
        when(table.get(any(Get.class))).thenReturn(expected);
        when(table.get(anyList())).thenReturn(new Result[] { expected });

        try (HBaseExecutor executor = executorFor(table)) {
            assertSame(expected, executor.get("tbl", new Get(Bytes.toBytes("k"))));
            assertSame(expected, executor.get("tbl", AnyGet.of("k")));
            assertEquals(1, executor.get("tbl", List.of(new Get(Bytes.toBytes("k")))).size());
            assertEquals(1, executor.get("tbl", List.of(AnyGet.of("k"))).size());
            verify(table, times(4)).close();
        }
    }

    @Test
    public void testGet_typedOverloadsConvertResults() throws Exception {
        final Table table = mock(Table.class);
        final Result r1 = oneCell("r1", "info", "user_name", "Alice");
        final Result r2 = oneCell("r2", "info", "user_name", "Bob");
        when(table.get(any(Get.class))).thenReturn(r1);
        when(table.get(anyList())).thenReturn(new Result[] { r1, r2 });

        try (HBaseExecutor executor = executorFor(table)) {
            final Bean byGet = executor.get("tbl", new Get(Bytes.toBytes("r1")), Bean.class);
            assertEquals("r1", byGet.getId());
            assertEquals("Alice", byGet.getName());

            final Bean byAnyGet = executor.get("tbl", AnyGet.of("r1"), Bean.class);
            assertEquals("Alice", byAnyGet.getName());

            final List<Bean> byGets = executor.get("tbl", Arrays.asList(new Get(Bytes.toBytes("r1")), new Get(Bytes.toBytes("r2"))), Bean.class);
            assertEquals(List.of("r1", "r2"), List.of(byGets.get(0).getId(), byGets.get(1).getId()));

            final List<Bean> byAnyGets = executor.get("tbl", Arrays.asList(AnyGet.of("r1"), AnyGet.of("r2")), Bean.class);
            assertEquals(2, byAnyGets.size());
        }
    }

    @Test
    public void testGet_batchMissingRowsKeptAsEmptyByRawButSkippedByTyped() throws Exception {
        final Table table = mock(Table.class);
        final Result[] results = new Result[] { oneCell("r1", "info", "user_name", "A"), Result.EMPTY_RESULT, oneCell("r3", "info", "user_name", "C") };
        when(table.get(anyList())).thenReturn(results);

        final List<Get> gets = Arrays.asList(new Get(Bytes.toBytes("r1")), new Get(Bytes.toBytes("r2")), new Get(Bytes.toBytes("r3")));
        final List<AnyGet> anyGets = Arrays.asList(AnyGet.of("r1"), AnyGet.of("r2"), AnyGet.of("r3"));

        try (HBaseExecutor executor = executorFor(table)) {
            final List<Result> raw = executor.get("tbl", gets);
            assertEquals(3, raw.size());
            assertFalse(raw.get(0).isEmpty());
            assertTrue(raw.get(1).isEmpty());
            assertFalse(raw.get(2).isEmpty());

            assertEquals(3, executor.get("tbl", anyGets).size());

            final List<Bean> typed = executor.get("tbl", gets, Bean.class);
            assertEquals(List.of("r1", "r3"), List.of(typed.get(0).getId(), typed.get(1).getId()));

            final List<Bean> typedAny = executor.get("tbl", anyGets, Bean.class);
            assertEquals(List.of("r1", "r3"), List.of(typedAny.get(0).getId(), typedAny.get(1).getId()));

            verify(table, times(4)).close();
        }
    }

    @Test
    public void testObjectRowKeys_encodedForExistsGetAndDelete() throws Exception {
        final Table table = mock(Table.class);
        final byte[] row = Bytes.toBytes("row");
        final Result result = oneCell("row", "info", "value", "Ada");
        when(table.exists(any(Get.class))).thenReturn(true);
        when(table.get(any(Get.class))).thenReturn(result);

        try (HBaseExecutor executor = executorFor("people", table)) {
            final Object key = "row";
            assertTrue(executor.exists("people", key));
            assertSame(result, executor.get("people", key));
            assertEquals("Ada", executor.get("people", key, String.class));
            executor.delete("people", key);

            final ArgumentCaptor<Get> reads = ArgumentCaptor.forClass(Get.class);
            verify(table, times(2)).get(reads.capture());
            for (final Get read : reads.getAllValues()) {
                assertArrayEquals(row, read.getRow());
            }

            final ArgumentCaptor<Delete> deletion = ArgumentCaptor.forClass(Delete.class);
            verify(table).delete(deletion.capture());
            assertArrayEquals(row, deletion.getValue().getRow());
            verify(table, times(4)).close();
        }
    }

    // --- scan() ---

    @Test
    public void testScan_convenienceOverloadsAreLazyAndDoNotAcquireTableWhenClosedEarly() throws Exception {
        final Connection conn = mock(Connection.class);
        when(conn.getAdmin()).thenReturn(mock(Admin.class));

        try (HBaseExecutor executor = new HBaseExecutor(conn)) {
            try (Stream<Result> s1 = executor.scan("tbl", "info");
                 Stream<Result> s2 = executor.scan("tbl", Bytes.toBytes("info"));
                 Stream<Result> s3 = executor.scan("tbl", AnyScan.create().addFamily("info"));
                 Stream<Result> s4 = executor.scan("tbl", new Scan());
                 Stream<Bean> s5 = executor.scan("tbl", "info", Bean.class);
                 Stream<Bean> s6 = executor.scan("tbl", AnyScan.create().addFamily("info"), Bean.class)) {
                assertNotNull(s1);
                assertNotNull(s2);
                assertNotNull(s3);
                assertNotNull(s4);
                assertNotNull(s5);
                assertNotNull(s6);
            }

            final Stream<Result> stream = executor.scan("tbl", new Scan());
            final Iterator<Result> it = stream.iterator();
            stream.close();
            assertFalse(it.hasNext());

            verify(conn, never()).getTable(any(TableName.class));
        }
    }

    @Test
    public void testScan_opensScannerOnFirstTraversalAndCollectsEmptyOrPopulatedRows() throws Exception {
        final Table table = mock(Table.class);
        final Result first = resultOf(cell("r1", "cf", "name", "n1"));
        final Result second = resultOf(cell("r2", "cf", "name", "n2"));
        final ResultScanner scanner = mock(ResultScanner.class);
        when(scanner.iterator()).thenReturn(List.of(first, second).iterator(), List.<Result> of().iterator());
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);

        try (HBaseExecutor executor = executorFor(table)) {
            final List<Result> rows = executor.scan("scan-tbl", new Scan()).collect(Collectors.toList());
            assertEquals(2, rows.size());
            assertSame(first, rows.get(0));
            assertSame(second, rows.get(1));

            assertEquals(0L, executor.scan("scan-tbl", new Scan()).count());
        }
    }

    @Test
    public void testScan_columnOverloadsApplyProjectionsAndReleaseResources() throws Exception {
        final byte[] family = Bytes.toBytes("info");
        final byte[] qualifier = Bytes.toBytes("value");
        final Table table = mock(Table.class);
        final ResultScanner scanner = mock(ResultScanner.class);
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);
        when(scanner.iterator()).thenCallRealMethod();
        when(scanner.next()).thenReturn(oneCell("row", "info", "value", "7"), null, oneCell("row", "info", "value", "8"), null,
                oneCell("row", "info", "value", "9"), null);

        try (HBaseExecutor executor = executorFor("people", table)) {
            assertEquals(List.of(7), executor.scan("people", "info", "value", Integer.class).toList());
            assertEquals(List.of(8), executor.scan("people", family, qualifier, Integer.class).toList());
            assertEquals(List.of(9), executor.scan("people", family, Integer.class).toList());
        }

        final ArgumentCaptor<Scan> requests = ArgumentCaptor.forClass(Scan.class);
        verify(table, times(3)).getScanner(requests.capture());
        for (final Scan request : requests.getAllValues().subList(0, 2)) {
            assertEquals(1, request.getFamilyMap().size());
            assertEquals(1, request.getFamilyMap().get(family).size());
            assertArrayEquals(qualifier, request.getFamilyMap().get(family).first());
        }
        final var families = requests.getValue().getFamilyMap();
        assertTrue(families.containsKey(family));
        assertTrue(families.get(family) == null || families.get(family).isEmpty());
        verify(scanner, times(3)).close();
        verify(table, times(3)).close();
    }

    @Test
    public void testScan_exhaustedIteratorThrowsNoSuchElementException() throws Exception {
        final Result row = oneCell("row", "info", "value", "Ada");
        final ResultScanner scanner = mock(ResultScanner.class);
        when(scanner.iterator()).thenCallRealMethod();
        when(scanner.next()).thenReturn(row, (Result) null);
        final Table table = mock(Table.class);
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);

        try (HBaseExecutor executor = executorFor("people", table);
             Stream<Result> rows = executor.scan("people", new Scan())) {
            final Iterator<Result> iterator = rows.iterator();
            assertSame(row, iterator.next());
            assertThrows(NoSuchElementException.class, iterator::next);
        }

        verify(scanner).close();
        verify(table).close();
    }

    @Test
    public void testScan_releasesScannerAndTableOnEveryExitPath() throws Exception {
        final Result good = oneCell("row", "info", "value", "1");
        final Result bad = oneCell("row", "info", "value", "not a number");
        final IOException fetchFailure = new IOException("region moved");
        final HBaseExecutor[] executors = new HBaseExecutor[4];
        final ResultScanner[] scanners = new ResultScanner[4];
        final Table[] tables = new Table[4];
        for (int i = 0; i < executors.length; i++) {
            scanners[i] = mock(ResultScanner.class);
            when(scanners[i].iterator()).thenCallRealMethod();
            tables[i] = mock(Table.class);
            when(tables[i].getScanner(any(Scan.class))).thenReturn(scanners[i]);
            executors[i] = executorFor("people", tables[i]);
        }
        when(scanners[0].next()).thenReturn(good, good, null);
        when(scanners[1].next()).thenReturn(good);
        when(scanners[2].next()).thenReturn(good, bad);
        when(scanners[3].next()).thenReturn(good).thenThrow(fetchFailure);

        assertEquals(List.of(1, 1), executors[0].scan("people", new Scan(), Integer.class).toList());
        assertEquals(List.of(1), executors[1].scan("people", new Scan(), Integer.class).limit(1).toList());
        assertThrows(NumberFormatException.class, () -> executors[2].scan("people", new Scan(), Integer.class).toList());
        final java.io.UncheckedIOException failure = assertThrows(java.io.UncheckedIOException.class,
                () -> executors[3].scan("people", new Scan(), Integer.class).toList());
        assertSame(fetchFailure, failure.getCause());

        for (int i = 0; i < executors.length; i++) {
            verify(scanners[i]).close();
            verify(tables[i]).close();
            executors[i].close();
        }
    }

    @Test
    public void testScan_iteratorInitializationFailureClosesScannerAndTable() throws Exception {
        final Table table = mock(Table.class);
        final ResultScanner scanner = mock(ResultScanner.class);
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);
        when(scanner.iterator()).thenThrow(new IllegalStateException("iterator failed"));

        try (HBaseExecutor executor = executorFor(table)) {
            try (Stream<Result> stream = executor.scan("tbl", new Scan())) {
                assertThrows(IllegalStateException.class, stream::count);
            }
            verify(scanner).close();
            verify(table).close();
        }
    }

    @Test
    public void testScan_closingDuringScannerAcquisitionReleasesBothResources() throws Exception {
        final Table table = mock(Table.class);
        final Scan scan = new Scan();
        final ResultScanner scanner = mock(ResultScanner.class);
        when(scanner.iterator()).thenReturn(List.of(Result.EMPTY_RESULT).iterator());

        try (HBaseExecutor executor = executorFor("t", table);
             Stream<Result> rows = executor.scan("t", scan)) {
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
    public void testScan_wrapsScannerOpenFailureInUncheckedIOException() throws Exception {
        final Table table = mock(Table.class);
        final IOException failure = new IOException("scan failed");
        when(table.getScanner(any(Scan.class))).thenThrow(failure);

        try (HBaseExecutor executor = executorFor(table);
             Stream<Result> rows = executor.scan("users", new Scan())) {
            final UncheckedIOException ex = assertThrows(UncheckedIOException.class, rows::count);
            assertSame(failure, ex.getCause());
        }
    }

    @Test
    public void testScan_typedScanOmitsCursorOnlyResults() throws Exception {
        final Table table = mock(Table.class);
        final ResultScanner scanner = mock(ResultScanner.class);
        final Result cursor = Result.createCursorResult(mock(Cursor.class));
        final Result row = oneCell("r1", "info", "user_name", "A");
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);
        when(scanner.iterator()).thenReturn(Arrays.asList(cursor, row).iterator());

        try (HBaseExecutor executor = executorFor(table)) {
            final List<Bean> beans = executor.scan("tbl", new Scan().setNeedCursorResult(true), Bean.class).toList();
            assertEquals(1, beans.size());
            assertEquals("r1", beans.get(0).getId());
            assertEquals("A", beans.get(0).getName());
        }

        verify(scanner).close();
        verify(table).close();
    }

    @Test
    public void testScan_multiRowEntityMappingReusesRowMapper() throws Exception {
        final AtomicInteger beanInfoLookups = new AtomicInteger();

        try (MockedStatic<ParserUtil> ignored = mockStatic(ParserUtil.class, invocation -> {
            if ("getBeanInfo".equals(invocation.getMethod().getName()) && invocation.getArguments().length == 1
                    && invocation.getArgument(0) == ScanUser.class) {
                beanInfoLookups.incrementAndGet();
            }
            return invocation.callRealMethod();
        })) {
            assertEquals(List.of("u1:Alice"), scanUsers("Alice"));

            beanInfoLookups.set(0);
            assertEquals(List.of("u1:Alice"), scanUsers("Alice"));
            final int oneRowLookups = beanInfoLookups.get();

            beanInfoLookups.set(0);
            assertEquals(List.of("u1:Alice", "u2:Bob", "u3:Carol"), scanUsers("Alice", "Bob", "Carol"));
            final int threeRowLookups = beanInfoLookups.get();

            assertTrue(oneRowLookups >= 1);
            assertEquals(oneRowLookups, threeRowLookups);
        }
    }

    @Test
    public void testScan_parallelScanToEntityMapsEveryRow() throws Exception {
        final int rowCount = 2_000;
        final List<Result> rows = new ArrayList<>(rowCount);
        for (int i = 0; i < rowCount; i++) {
            rows.add(oneCell("u" + i, "info", "name", "n" + i));
        }

        final Table table = mock(Table.class);
        when(table.getScanner(any(Scan.class))).thenAnswer(inv -> {
            final Iterator<Result> it = rows.iterator();
            return new ResultScanner() {
                @Override
                public synchronized Result next() {
                    return it.hasNext() ? it.next() : null;
                }

                @Override
                public void close() {
                }

                @Override
                public boolean renewLease() {
                    return false;
                }

                @Override
                public ScanMetrics getScanMetrics() {
                    return null;
                }
            };
        });

        try (HBaseExecutor executor = executorFor("users", table)) {
            for (int round = 0; round < 10; round++) {
                try (Stream<ScanUser> s = executor.scan("users", new Scan(), ScanUser.class)) {
                    final List<ScanUser> users = s.parallel(8).toList();
                    assertEquals(rowCount, users.size());

                    final Set<String> ids = new HashSet<>();
                    for (final ScanUser u : users) {
                        assertNotNull(u.getId());
                        assertEquals("n" + u.getId().substring(1), u.getName());
                        assertTrue(ids.add(u.getId()));
                    }
                }
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testScanRowMapper_handlesEmptyFailedAndMapTargetRows() throws Exception {
        final Function<Result, String> scalarMapper = invokeStatic(Function.class, "createRowMapper", new Class<?>[] { Class.class }, String.class);
        final IOException failure = new IOException("next cell");
        final Result broken = resultWhoseScannerFails(failure);

        assertNull(scalarMapper.apply(Result.EMPTY_RESULT));
        assertEquals("Ada", scalarMapper.apply(oneCell("r", "f", "name", "Ada")));
        assertSame(failure, assertThrows(UncheckedIOException.class, () -> scalarMapper.apply(broken)).getCause());

        final Function<Result, ?> mapMapper = invokeStatic(Function.class, "createRowMapper", new Class<?>[] { Class.class }, Map.class);
        final Result row = oneCell("r", "f", "name", "Ada");
        assertEquals("Map type is not supported for HBase result conversion",
                assertThrows(IllegalArgumentException.class, () -> mapMapper.apply(row)).getMessage());
    }

    // --- put() & delete() ---

    @Test
    public void testPut_singleBatchAndAnyOverloadsDelegateToTable() throws Exception {
        final Table table = mock(Table.class);
        final Put put = new Put(Bytes.toBytes("k")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        final AnyPut anyPut = AnyPut.of("k").addColumn("cf", "q", "v");

        try (HBaseExecutor executor = executorFor(table)) {
            executor.put("tbl", put);
            executor.put("tbl", List.of(put));
            executor.put("tbl", anyPut);
            executor.put("tbl", Arrays.asList(AnyPut.of("k1").addColumn("cf", "q", "v"), AnyPut.of("k2").addColumn("cf", "q", "v")));

            verify(table).put(put);
            verify(table).put(anyPut.val());
            verify(table, times(2)).put(anyList());
            verify(table, times(4)).close();
        }
    }

    @Test
    public void testDelete_singleBatchAndAnyOverloadsDelegateToTable() throws Exception {
        final Table table = mock(Table.class);
        final Delete del = new Delete(Bytes.toBytes("k"));
        final AnyDelete anyDelete = AnyDelete.of("k");

        try (HBaseExecutor executor = executorFor(table)) {
            executor.delete("tbl", del);
            executor.delete("tbl", List.of(del));
            executor.delete("tbl", anyDelete);
            executor.delete("tbl", Arrays.asList(AnyDelete.of("k1"), AnyDelete.of("k2")));

            verify(table).delete(del);
            verify(table).delete(anyDelete.val());
            verify(table, times(2)).delete(anyList());
            verify(table, times(4)).close();
        }
    }

    @Test
    public void testEmptyBatches_doNotAcquireTable() throws Exception {
        final Connection conn = mock(Connection.class);
        when(conn.getAdmin()).thenReturn(mock(Admin.class));

        try (HBaseExecutor executor = new HBaseExecutor(conn)) {
            assertEquals(Collections.emptyList(), executor.exists("tbl", Collections.<Get> emptyList()));
            assertEquals(Collections.emptyList(), executor.get("tbl", Collections.<Get> emptyList()));
            assertEquals(Collections.emptyList(), executor.exists("tbl", Collections.<AnyGet> emptyList()));
            assertEquals(Collections.emptyList(), executor.get("tbl", Collections.<AnyGet> emptyList()));
            executor.put("tbl", Collections.<Put> emptyList());
            executor.put("tbl", Collections.<AnyPut> emptyList());
            executor.delete("tbl", Collections.<Delete> emptyList());
            executor.delete("tbl", Collections.<AnyDelete> emptyList());

            verify(conn, never()).getTable(any(TableName.class));
        }
    }

    // --- mutateRow(), append(), increment(), incrementColumnValue() ---

    @Test
    public void testMutateRow_returnsResultForExecutorMapperAndAsync() throws Exception {
        final Table table = mock(Table.class);
        final byte[] row = Bytes.toBytes("row");
        final Result counters = Result.create(List.of(new KeyValue(row, Bytes.toBytes("stats"), Bytes.toBytes("visits"), Bytes.toBytes(8L))));
        final RowMutations mutations = RowMutations.of(List.of(new Put(row).addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("Ann"))));
        final AnyRowMutations anyMutations = AnyRowMutations.of(mutations);
        when(table.mutateRow(mutations)).thenReturn(counters);

        try (HBaseExecutor executor = executorFor("people", table)) {
            assertSame(counters, executor.mutateRow("people", mutations));
            assertSame(counters, executor.mutateRow("people", anyMutations));
            assertSame(counters, executor.mapper(HBaseTestFixtures.Profile.class, "people", NamingPolicy.CAMEL_CASE).mutateRow(anyMutations));
            assertSame(counters, executor.async().mutateRow("people", mutations).get());
            assertSame(counters, executor.async().mutateRow("people", anyMutations).get());
            verify(table, times(5)).close();
        }
    }

    @Test
    public void testMutateRow_emptyBatchIsRejectedBeforeTheTableIsUsed() throws Exception {
        final Table table = mock(Table.class);
        final RowMutations mutations = new RowMutations(Bytes.toBytes("row"));
        final AnyRowMutations anyMutations = AnyRowMutations.of("row");

        try (HBaseExecutor executor = executorFor("people", table)) {
            final HBaseMapper<HBaseTestFixtures.Profile, ?> mapper = executor.mapper(HBaseTestFixtures.Profile.class, "people", NamingPolicy.CAMEL_CASE);
            assertThrows(IllegalArgumentException.class, () -> executor.mutateRow("people", mutations));
            assertThrows(IllegalArgumentException.class, () -> executor.mutateRow("people", anyMutations));
            assertThrows(IllegalArgumentException.class, () -> mapper.mutateRow(anyMutations));
            assertInstanceOf(IllegalArgumentException.class,
                    assertThrows(ExecutionException.class, () -> executor.async().mutateRow("people", mutations).get()).getCause());
            assertInstanceOf(IllegalArgumentException.class,
                    assertThrows(ExecutionException.class, () -> executor.async().mutateRow("people", anyMutations).get()).getCause());

            verify(table, never()).mutateRow(any(RowMutations.class));
        }
    }

    @Test
    public void testAppendAndIncrement_nativeAndAnyOverloadsDelegateToTable() throws Exception {
        final Table table = mock(Table.class);
        final Result appendExpected = oneCell("rk", "cf", "q", "v");
        final Result incExpected = Result.create(List.of(new KeyValue(Bytes.toBytes("rk"), Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes(42L))));
        when(table.append(any(Append.class))).thenReturn(appendExpected);
        when(table.increment(any(Increment.class))).thenReturn(incExpected);

        try (HBaseExecutor executor = executorFor(table)) {
            final Append nativeAppend = new Append(Bytes.toBytes("rk")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
            assertSame(appendExpected, executor.append("tbl", nativeAppend));
            assertSame(appendExpected, executor.append("tbl", AnyAppend.of("rk").addColumn("cf", "q", "v")));

            final Increment nativeInc = new Increment(Bytes.toBytes("rk")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L);
            assertSame(incExpected, executor.increment("tbl", nativeInc));
            assertSame(incExpected, executor.increment("tbl", AnyIncrement.of("rk").addColumn("cf", "q", 1L)));

            verify(table, times(4)).close();
        }
    }

    @Test
    public void testIncrementColumnValue_allOverloadsDelegateToTable() throws Exception {
        final Table table = mock(Table.class);
        when(table.incrementColumnValue(any(byte[].class), any(byte[].class), any(byte[].class), anyLong())).thenReturn(7L, 9L);
        when(table.incrementColumnValue(any(byte[].class), any(byte[].class), any(byte[].class), anyLong(), any(Durability.class))).thenReturn(8L, 10L);

        try (HBaseExecutor executor = executorFor(table)) {
            assertEquals(7L, executor.incrementColumnValue("tbl", "rk", "cf", "q", 1L));
            assertEquals(8L, executor.incrementColumnValue("tbl", "rk", "cf", "q", 1L, Durability.SYNC_WAL));
            assertEquals(9L, executor.incrementColumnValue("tbl", "rk", Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L));
            assertEquals(10L, executor.incrementColumnValue("tbl", "rk", Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, Durability.SKIP_WAL));
            verify(table, times(4)).close();
        }
    }

    // --- coprocessorService() & batchCoprocessorService() ---

    @Test
    public void testCoprocessorService_singleRowRequiresRowKeyAndClosesTable() throws Exception {
        final Table table = mock(Table.class);
        final CoprocessorRpcChannel channel = mock(CoprocessorRpcChannel.class);
        when(table.coprocessorService(aryEq(START))).thenReturn(channel);

        try (HBaseExecutor executor = executorFor("people", table)) {
            final var mapper = executor.mapper(HBaseTestFixtures.Profile.class, "people", NamingPolicy.CAMEL_CASE);
            assertThrows(IllegalArgumentException.class, () -> executor.coprocessorService("people", null));
            assertThrows(IllegalArgumentException.class, () -> executor.coprocessorService("people", u.Optional.empty()));
            assertThrows(IllegalArgumentException.class, () -> mapper.coprocessorService(null));
            assertThrows(IllegalArgumentException.class, () -> executor.async().coprocessorService("people", null));
            verify(table, never()).coprocessorService(any(byte[].class));

            assertSame(channel, executor.coprocessorService("people", "start"));
            assertSame(channel, executor.async().coprocessorService("people", "start").get());
            verify(table, times(2)).close();
        }
    }

    @Test
    public void testCoprocessorAndBatchRanges_forwardAndReturnRegionResults() throws Throwable {
        final Table table = mock(Table.class);

        try (HBaseExecutor executor = executorFor("people", table)) {
            final var mapper = executor.mapper(HBaseTestFixtures.Profile.class, "people", NamingPolicy.CAMEL_CASE);
            final Batch.Call<Service, Long> callable = service -> 7L;
            final Map<byte[], Long> expected = Map.of(REGION, 7L);
            when(table.coprocessorService(eq(Service.class), aryEq(START), aryEq(END), eq(callable))).thenReturn(expected);
            assertSame(expected, mapper.coprocessorService(Service.class, "start", "end", callable));
            assertSame(expected, executor.coprocessorService("people", Service.class, "start", "end", callable));

            final Descriptors.MethodDescriptor method = mock(Descriptors.MethodDescriptor.class);
            final StringValue request = StringValue.of("request");
            final StringValue response = StringValue.of("response");
            final Map<byte[], StringValue> batchExpected = Map.of(REGION, response);
            when(table.batchCoprocessorService(eq(method), eq(request), aryEq(START), aryEq(END), eq(response))).thenReturn(batchExpected);
            assertSame(batchExpected, mapper.batchCoprocessorService(method, request, "start", "end", response));
            assertSame(batchExpected, executor.batchCoprocessorService("people", method, request, "start", "end", response));
            verify(table, times(4)).close();
        }
    }

    @Test
    public void testCoprocessorAndBatchCallbacks_receiveRegionAndValues() throws Throwable {
        final Table table = mock(Table.class);

        try (HBaseExecutor executor = executorFor("people", table)) {
            final var mapper = executor.mapper(HBaseTestFixtures.Profile.class, "people", NamingPolicy.CAMEL_CASE);
            final Batch.Call<Service, Long> callable = service -> 7L;
            final List<Object> delivered = new ArrayList<>();
            final Batch.Callback<Long> callback = (region, row, value) -> {
                assertSame(REGION, region);
                assertSame(START, row);
                delivered.add(value);
            };
            doAnswer(invocation -> {
                callback.update(REGION, START, 7L);
                return null;
            }).when(table).coprocessorService(eq(Service.class), aryEq(START), aryEq(END), eq(callable), eq(callback));
            mapper.coprocessorService(Service.class, "start", "end", callable, callback);

            final Descriptors.MethodDescriptor method = mock(Descriptors.MethodDescriptor.class);
            final StringValue request = StringValue.of("request");
            final StringValue response = StringValue.of("response");
            final Batch.Callback<StringValue> batchCallback = (region, row, value) -> {
                assertSame(REGION, region);
                assertSame(START, row);
                delivered.add(value);
            };
            doAnswer(invocation -> {
                batchCallback.update(REGION, START, response);
                return null;
            }).when(table).batchCoprocessorService(eq(method), eq(request), aryEq(START), aryEq(END), eq(response), eq(batchCallback));
            mapper.batchCoprocessorService(method, request, "start", "end", response, batchCallback);

            assertEquals(List.of(7L, response), delivered);
            delivered.clear();
            executor.coprocessorService("people", Service.class, "start", "end", callable, callback);
            executor.batchCoprocessorService("people", method, request, "start", "end", response, batchCallback);
            assertEquals(List.of(7L, response), delivered);
            verify(table, times(4)).close();
        }
    }

    // --- close() ---

    @Test
    public void testClose_releasesAdminAndConnectionNormallyAndOnTryWithResourcesFailure() throws Exception {
        assertTrue(AutoCloseable.class.isAssignableFrom(HBaseExecutor.class));

        final Connection conn1 = mock(Connection.class);
        final Admin admin1 = mock(Admin.class);
        when(conn1.getAdmin()).thenReturn(admin1);
        final HBaseExecutor executor1 = new HBaseExecutor(conn1);
        executor1.close();
        verify(admin1).close();
        verify(conn1).close();

        final Connection conn2 = mock(Connection.class);
        final Admin admin2 = mock(Admin.class);
        when(conn2.getAdmin()).thenReturn(admin2);
        assertThrows(IllegalStateException.class, () -> {
            try (HBaseExecutor executor2 = new HBaseExecutor(conn2)) {
                assertSame(admin2, executor2.admin());
                throw new IllegalStateException("operation failed");
            }
        });
        verify(admin2).close();
        verify(conn2).close();
    }

    @Test
    public void testClose_skipsAlreadyClosedConnectionWithOrWithoutAdmin() throws Exception {
        final Connection connWithAdmin = mock(Connection.class);
        final Admin admin = mock(Admin.class);
        when(connWithAdmin.getAdmin()).thenReturn(admin);
        when(connWithAdmin.isClosed()).thenReturn(true);
        new HBaseExecutor(connWithAdmin).close();
        verify(admin).close();
        verify(connWithAdmin, never()).close();

        final Connection connWithoutAdmin = mock(Connection.class);
        when(connWithoutAdmin.isClosed()).thenReturn(true);
        new HBaseExecutor(connWithoutAdmin).close();
        verify(connWithoutAdmin, never()).close();
    }

    // --- Helpers & Fixtures ---

    private static List<String> scanUsers(final String... names) throws Exception {
        final Table table = mock(Table.class);
        final AtomicInteger idx = new AtomicInteger();
        final Result[] rows = new Result[names.length];
        for (int i = 0; i < names.length; i++) {
            rows[i] = oneCell("u" + (i + 1), "info", "name", names[i]);
        }

        final ResultScanner scanner = new ResultScanner() {
            @Override
            public Result next() {
                final int i = idx.getAndIncrement();
                return i < rows.length ? rows[i] : null;
            }

            @Override
            public void close() {
            }

            @Override
            public boolean renewLease() {
                return false;
            }

            @Override
            public ScanMetrics getScanMetrics() {
                return null;
            }
        };

        when(table.getScanner(any(Scan.class))).thenReturn(scanner);

        final List<String> users;
        try (HBaseExecutor executor = executorFor("users", table);
             Stream<ScanUser> s = executor.scan("users", new Scan(), ScanUser.class)) {
            users = s.map(u -> u.getId() + ":" + u.getName()).toList();
        }
        verify(table, times(1)).close();
        return users;
    }

    @SuppressWarnings("unchecked")
    private static <T> T invokeStatic(final Class<T> returnType, final String name, final Class<?>[] parameterTypes, final Object... args) throws Exception {
        final Method method = HBaseExecutor.class.getDeclaredMethod(name, parameterTypes);
        method.setAccessible(true);
        final Object value = method.invoke(null, args);
        if (value != null && !returnType.isPrimitive() && !returnType.isInstance(value)) {
            throw new ClassCastException(value.getClass().getName() + " cannot be cast to " + returnType.getName());
        }
        return (T) value;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @com.landawn.abacus.annotation.Table("test_table")
    @ColumnFamily("info")
    public static class Bean {
        @Id
        private String id;
        @Column("user_name")
        private String name;
    }

    @Data
    @NoArgsConstructor
    @com.landawn.abacus.annotation.Table("users")
    public static class ScanUser {
        @Id
        private String id;
        @ColumnFamily("info")
        @Column("name")
        private String name;
    }

    @Data
    @NoArgsConstructor
    @com.landawn.abacus.annotation.Table("concurrent_rows")
    @ColumnFamily("cf")
    public static class ConcurrentMapperRow {
        private String id;
        private String name;
    }
}
