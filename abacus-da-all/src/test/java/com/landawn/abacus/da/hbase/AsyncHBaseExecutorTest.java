/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.TableNotFoundException;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Connection;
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
import org.apache.hadoop.hbase.exceptions.ConnectionClosedException;
import org.apache.hadoop.hbase.ipc.CoprocessorRpcChannel;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import com.google.protobuf.Service;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.IOUtil;
import com.landawn.abacus.util.stream.Stream;

/**
 * Unit tests for {@link AsyncHBaseExecutor}, ordered to mirror {@link AsyncHBaseExecutor}.
 */
public class AsyncHBaseExecutorTest extends TestBase {

    private static final Set<String> SYNC_ONLY_METHODS = Set.of("admin", "connection", "async", "getTable", "mapper", "close", "registerRowKeyProperty",
            "toList", "toEntity");

    private static final AsyncExecutor DIRECT_EXECUTOR = new AsyncExecutor(Runnable::run);

    private static int sampleCounter = 0;

    // --- Construction, sync() & default executor ---

    @Test
    public void testSync_returnsWrappedExecutor() {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final AsyncHBaseExecutor async = newAsync(sync);
        assertSame(sync, async.sync());
    }

    @Test
    public void testAsyncAccessor_fromHBaseExecutor_returnsLinkedAsyncExecutor() throws Exception {
        final Connection conn = mock(Connection.class);
        final Admin admin = mock(Admin.class);
        when(conn.getAdmin()).thenReturn(admin);

        try (HBaseExecutor executor = new HBaseExecutor(conn)) {
            final AsyncHBaseExecutor async = executor.async();
            assertNotNull(async);
            assertSame(executor, async.sync());
        }
    }

    @Test
    public void testDefaultAsyncExecutor_runsAtMostCoreSizeTasksAndQueuesRest() {
        final ThreadPoolExecutor pool = assertInstanceOf(ThreadPoolExecutor.class, HBaseExecutor.defaultAsyncExecutor().getExecutor());

        assertEquals(Math.max(64, IOUtil.CPU_CORES * 8), pool.getCorePoolSize());
        assertInstanceOf(LinkedBlockingQueue.class, pool.getQueue());
        assertEquals(Integer.MAX_VALUE, pool.getQueue().remainingCapacity() + pool.getQueue().size());
    }

    @Test
    public void testClose_keepsAsyncExecutorAndLaterOperationsFailThroughFutureOrStream() throws Exception {
        final Connection conn = mock(Connection.class);
        when(conn.getAdmin()).thenReturn(mock(Admin.class));

        final AsyncExecutor pool = new AsyncExecutor(1, 1, 1L, TimeUnit.SECONDS);

        try {
            final HBaseExecutor executor = new HBaseExecutor(conn, pool);
            executor.close();
            verify(conn).close();

            final ConnectionClosedException closed = new ConnectionClosedException("connection closed");
            when(conn.getTable(any(TableName.class))).thenThrow(closed);

            final ContinuableFuture<Boolean> exists = executor.async().exists("t", new Get(Bytes.toBytes("r")));
            final ContinuableFuture<Stream<Result>> scan = executor.async().scan("t", AnyScan.create());

            assertAll(() -> {
                final ExecutionException e = assertThrows(ExecutionException.class, exists::get);
                assertInstanceOf(UncheckedIOException.class, e.getCause());
                assertEquals(closed, e.getCause().getCause());
            }, () -> {
                try (Stream<Result> stream = scan.get()) {
                    final UncheckedIOException e = assertThrows(UncheckedIOException.class, stream::count);
                    assertEquals(closed, e.getCause());
                }
            }, () -> assertEquals(Integer.valueOf(1), pool.execute(() -> 1).get()));
        } finally {
            pool.shutdown();
        }
    }

    // --- exists ---

    @Test
    public void testExists_singleGet_dispatchesToSync() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final Get get = new Get("k".getBytes());
        when(sync.exists("tbl", get)).thenReturn(true);

        final AsyncHBaseExecutor async = newAsync(sync);
        assertTrue(async.exists("tbl", get).get());
        verify(sync, times(1)).exists("tbl", get);
    }

    @Test
    public void testExists_listOfGets_dispatchesToSync() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final List<Get> gets = Arrays.asList(new Get("a".getBytes()));
        when(sync.exists(eq("tbl"), same(gets))).thenReturn(Arrays.asList(Boolean.TRUE));

        final AsyncHBaseExecutor async = newAsync(sync);
        final List<Boolean> result = async.exists("tbl", gets).get();
        assertEquals(1, result.size());
        assertTrue(result.get(0));
    }

    @Test
    public void testExists_anyGet_dispatchesToSync() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final AnyGet anyGet = AnyGet.of("k");
        when(sync.exists("tbl", anyGet)).thenReturn(true);

        final AsyncHBaseExecutor async = newAsync(sync);
        assertTrue(async.exists("tbl", anyGet).get());
    }

    @Test
    public void testExists_collectionOfAnyGet_dispatchesToSync() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final Collection<AnyGet> anyGets = Arrays.asList(AnyGet.of("k"));
        when(sync.exists("tbl", anyGets)).thenReturn(Arrays.asList(Boolean.FALSE));

        final AsyncHBaseExecutor async = newAsync(sync);
        assertEquals(Arrays.asList(Boolean.FALSE), async.exists("tbl", anyGets).get());
    }

    // --- get ---

    @Test
    public void testGet_rawAndAnyOverloads_dispatchToSync() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final AsyncHBaseExecutor async = newAsync(sync);
        final Get get = new Get("k".getBytes());
        final List<Get> gets = Arrays.asList(get);
        final AnyGet anyGet = AnyGet.of("k");
        final Collection<AnyGet> anyGets = Arrays.asList(anyGet);
        final Result singleExpected = Result.create(Collections.emptyList());
        final List<Result> listExpected = Arrays.asList(singleExpected);

        when(sync.get("tbl", get)).thenReturn(singleExpected);
        when(sync.get("tbl", gets)).thenReturn(listExpected);
        when(sync.get("tbl", anyGet)).thenReturn(singleExpected);
        when(sync.get("tbl", anyGets)).thenReturn(listExpected);

        assertSame(singleExpected, async.get("tbl", get).get());
        assertSame(listExpected, async.get("tbl", gets).get());
        assertSame(singleExpected, async.get("tbl", anyGet).get());
        assertSame(listExpected, async.get("tbl", anyGets).get());

        verify(sync).get(eq("tbl"), same(get));
        verify(sync).get(eq("tbl"), same(gets));
        verify(sync).get(eq("tbl"), same(anyGet));
        verify(sync).get(eq("tbl"), same(anyGets));
    }

    @Test
    public void testGet_typedOverloads_forwardExactArgumentsAndReturnValues() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final AsyncHBaseExecutor async = newAsync(sync);
        final Get get = new Get("k".getBytes());
        final List<Get> gets = Arrays.asList(get);
        final AnyGet anyGet = AnyGet.of("k");
        final Collection<AnyGet> anyGets = Arrays.asList(anyGet);

        when(sync.get("tbl", get, String.class)).thenReturn("hello");
        when(sync.get("tbl", gets, String.class)).thenReturn(Arrays.asList("v1"));
        when(sync.get("tbl", anyGet, String.class)).thenReturn("v2");
        when(sync.get("tbl", anyGets, String.class)).thenReturn(Arrays.asList("v3"));

        assertEquals("hello", async.get("tbl", get, String.class).get());
        assertEquals(Arrays.asList("v1"), async.get("tbl", gets, String.class).get());
        assertEquals("v2", async.get("tbl", anyGet, String.class).get());
        assertEquals(Arrays.asList("v3"), async.get("tbl", anyGets, String.class).get());

        verify(sync).get(eq("tbl"), same(get), same(String.class));
        verify(sync).get(eq("tbl"), same(gets), same(String.class));
        verify(sync).get(eq("tbl"), same(anyGet), same(String.class));
        verify(sync).get(eq("tbl"), same(anyGets), same(String.class));
    }

    // --- scan ---

    @Test
    public void testScan_rawOverloads_dispatchToSync() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final AsyncHBaseExecutor async = newAsync(sync);
        final Stream<Result> stream = Stream.empty();
        final byte[] fam = "cf".getBytes();
        final byte[] q = "q".getBytes();
        final AnyScan anyScan = AnyScan.create();
        final Scan scan = new Scan();

        when(sync.scan("tbl", "cf")).thenReturn(stream);
        when(sync.scan("tbl", "cf", "q")).thenReturn(stream);
        when(sync.scan("tbl", fam)).thenReturn(stream);
        when(sync.scan("tbl", fam, q)).thenReturn(stream);
        when(sync.scan("tbl", anyScan)).thenReturn(stream);
        when(sync.scan("tbl", scan)).thenReturn(stream);

        assertSame(stream, async.scan("tbl", "cf").get());
        assertSame(stream, async.scan("tbl", "cf", "q").get());
        assertSame(stream, async.scan("tbl", fam).get());
        assertSame(stream, async.scan("tbl", fam, q).get());
        assertSame(stream, async.scan("tbl", anyScan).get());
        assertSame(stream, async.scan("tbl", scan).get());

        verify(sync).scan(eq("tbl"), eq("cf"));
        verify(sync).scan(eq("tbl"), eq("cf"), eq("q"));
        verify(sync).scan(eq("tbl"), same(fam));
        verify(sync).scan(eq("tbl"), same(fam), same(q));
        verify(sync).scan(eq("tbl"), same(anyScan));
        verify(sync).scan(eq("tbl"), same(scan));
    }

    @Test
    public void testScan_typedOverloads_forwardExactArguments() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final AsyncHBaseExecutor async = newAsync(sync);
        final byte[] fam = "cf".getBytes();
        final byte[] q = "q".getBytes();
        final AnyScan anyScan = AnyScan.create();
        final Scan scan = new Scan();

        async.scan("tbl", "cf", Integer.class).get();
        async.scan("tbl", "cf", "q", Integer.class).get();
        async.scan("tbl", fam, Integer.class).get();
        async.scan("tbl", fam, q, Integer.class).get();
        async.scan("tbl", anyScan, Integer.class).get();
        async.scan("tbl", scan, Integer.class).get();

        verify(sync).scan(eq("tbl"), eq("cf"), same(Integer.class));
        verify(sync).scan(eq("tbl"), eq("cf"), eq("q"), same(Integer.class));
        verify(sync).scan(eq("tbl"), same(fam), same(Integer.class));
        verify(sync).scan(eq("tbl"), same(fam), same(q), same(Integer.class));
        verify(sync).scan(eq("tbl"), same(anyScan), same(Integer.class));
        verify(sync).scan(eq("tbl"), same(scan), same(Integer.class));
    }

    @Test
    public void testScan_firstFetchFailure_surfacesAsJavaIoUncheckedIOExceptionOnConsumption() throws Exception {
        final Connection conn = mock(Connection.class);
        final Table table = mock(Table.class);
        final TableNotFoundException missing = new TableNotFoundException("badTable");
        final AtomicInteger fetches = new AtomicInteger();
        final ResultScanner scanner = new ResultScanner() {
            @Override
            public Result next() throws IOException {
                fetches.incrementAndGet();
                throw missing;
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
        when(conn.getTable(any(TableName.class))).thenReturn(table);
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);

        final AsyncHBaseExecutor async = newAsync(new HBaseExecutor(conn));

        try (Stream<Result> s = async.scan("badTable", AnyScan.create()).get()) {
            assertEquals(0, fetches.get(), "the future must complete before any row is fetched");

            final java.io.UncheckedIOException e = assertThrows(java.io.UncheckedIOException.class, s::count);
            assertSame(missing, e.getCause());
        }
    }

    // --- put & delete ---

    @Test
    public void testPutAndDeleteOverloads_forwardExactArguments() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final AsyncHBaseExecutor async = newAsync(sync);
        final Put put = new Put("k".getBytes());
        final List<Put> puts = Arrays.asList(put);
        final AnyPut anyPut = AnyPut.of("k");
        final Collection<AnyPut> anyPuts = Arrays.asList(anyPut);
        final Delete delete = new Delete("k".getBytes());
        final List<Delete> deletes = new ArrayList<>(Arrays.asList(delete));
        final AnyDelete anyDelete = AnyDelete.of("k");
        final Collection<AnyDelete> anyDeletes = Arrays.asList(anyDelete);

        async.put("tbl", put).get();
        async.put("tbl", puts).get();
        async.put("tbl", anyPut).get();
        async.put("tbl", anyPuts).get();
        async.delete("tbl", delete).get();
        async.delete("tbl", deletes).get();
        async.delete("tbl", anyDelete).get();
        async.delete("tbl", anyDeletes).get();

        verify(sync).put(eq("tbl"), same(put));
        verify(sync).put(eq("tbl"), same(puts));
        verify(sync).put(eq("tbl"), same(anyPut));
        verify(sync).put(eq("tbl"), same(anyPuts));
        verify(sync).delete(eq("tbl"), same(delete));
        verify(sync).delete(eq("tbl"), same(deletes));
        verify(sync).delete(eq("tbl"), same(anyDelete));
        verify(sync).delete(eq("tbl"), same(anyDeletes));
    }

    // --- mutateRow, append, increment, incrementColumnValue ---

    @Test
    public void testMutateRowAppendAndIncrementOverloads_dispatchToSync() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final AsyncHBaseExecutor async = newAsync(sync);
        final AnyRowMutations anyRm = AnyRowMutations.of("k");
        final RowMutations rawRm = new RowMutations("k".getBytes());
        final AnyAppend anyAppend = AnyAppend.of("k");
        final Append rawAppend = new Append("k".getBytes());
        final AnyIncrement anyInc = AnyIncrement.of("k");
        final Increment rawInc = new Increment("k".getBytes());
        final Result expected = Result.create(Collections.emptyList());

        when(sync.mutateRow("tbl", anyRm)).thenReturn(expected);
        when(sync.mutateRow("tbl", rawRm)).thenReturn(expected);
        when(sync.append("tbl", anyAppend)).thenReturn(expected);
        when(sync.append("tbl", rawAppend)).thenReturn(expected);
        when(sync.increment("tbl", anyInc)).thenReturn(expected);
        when(sync.increment("tbl", rawInc)).thenReturn(expected);

        assertSame(expected, async.mutateRow("tbl", anyRm).get());
        assertSame(expected, async.mutateRow("tbl", rawRm).get());
        assertSame(expected, async.append("tbl", anyAppend).get());
        assertSame(expected, async.append("tbl", rawAppend).get());
        assertSame(expected, async.increment("tbl", anyInc).get());
        assertSame(expected, async.increment("tbl", rawInc).get());

        verify(sync).mutateRow(eq("tbl"), same(anyRm));
        verify(sync).mutateRow(eq("tbl"), same(rawRm));
        verify(sync).append(eq("tbl"), same(anyAppend));
        verify(sync).append(eq("tbl"), same(rawAppend));
        verify(sync).increment(eq("tbl"), same(anyInc));
        verify(sync).increment(eq("tbl"), same(rawInc));
    }

    @Test
    public void testIncrementColumnValueOverloads_forwardExactArgumentsAndReturnValues() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final AsyncHBaseExecutor async = newAsync(sync);
        final Object rowKey = new Object();
        final byte[] fam = "cf".getBytes();
        final byte[] q = "q".getBytes();

        when(sync.incrementColumnValue(eq("tbl"), same(rowKey), eq("cf"), eq("q"), eq(7L))).thenReturn(42L);
        when(sync.incrementColumnValue(eq("tbl"), same(rowKey), eq("cf"), eq("q"), eq(-3L), same(Durability.SKIP_WAL))).thenReturn(100L);
        when(sync.incrementColumnValue(eq("tbl"), same(rowKey), same(fam), same(q), eq(11L))).thenReturn(7L);
        when(sync.incrementColumnValue(eq("tbl"), same(rowKey), same(fam), same(q), eq(-5L), same(Durability.FSYNC_WAL))).thenReturn(8L);

        assertEquals(42L, async.incrementColumnValue("tbl", rowKey, "cf", "q", 7L).get().longValue());
        assertEquals(100L, async.incrementColumnValue("tbl", rowKey, "cf", "q", -3L, Durability.SKIP_WAL).get().longValue());
        assertEquals(7L, async.incrementColumnValue("tbl", rowKey, fam, q, 11L).get().longValue());
        assertEquals(8L, async.incrementColumnValue("tbl", rowKey, fam, q, -5L, Durability.FSYNC_WAL).get().longValue());

        verify(sync).incrementColumnValue(eq("tbl"), same(rowKey), eq("cf"), eq("q"), eq(7L));
        verify(sync).incrementColumnValue(eq("tbl"), same(rowKey), eq("cf"), eq("q"), eq(-3L), same(Durability.SKIP_WAL));
        verify(sync).incrementColumnValue(eq("tbl"), same(rowKey), same(fam), same(q), eq(11L));
        verify(sync).incrementColumnValue(eq("tbl"), same(rowKey), same(fam), same(q), eq(-5L), same(Durability.FSYNC_WAL));
    }

    // --- coprocessorService & batchCoprocessorService ---

    @Test
    public void testCoprocessorOverloads_forwardExactArguments() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final AsyncHBaseExecutor async = newAsync(sync);
        final CoprocessorRpcChannel ch = mock(CoprocessorRpcChannel.class);
        final Object start = new Object();
        final Object end = new Object();
        final Batch.Call<Service, Long> call = instance -> 1L;
        final Batch.Callback<Long> callback = (region, row, value) -> {
        };
        final Descriptors.MethodDescriptor methodDescriptor = mock(Descriptors.MethodDescriptor.class);
        final Message request = mock(Message.class);
        final Message responsePrototype = mock(Message.class);
        final Batch.Callback<Message> messageCallback = (region, row, value) -> {
        };

        when(sync.coprocessorService("tbl", "k")).thenReturn(ch);

        assertSame(ch, async.coprocessorService("tbl", "k").get());
        async.coprocessorService("tbl", Service.class, start, end, call).get();
        async.coprocessorService("tbl", Service.class, start, end, call, callback).get();
        async.batchCoprocessorService("tbl", methodDescriptor, request, start, end, responsePrototype).get();
        async.batchCoprocessorService("tbl", methodDescriptor, request, start, end, responsePrototype, messageCallback).get();

        verify(sync).coprocessorService(eq("tbl"), eq("k"));
        verify(sync).coprocessorService(eq("tbl"), same(Service.class), same(start), same(end), same(call));
        verify(sync).coprocessorService(eq("tbl"), same(Service.class), same(start), same(end), same(call), same(callback));
        verify(sync).batchCoprocessorService(eq("tbl"), same(methodDescriptor), same(request), same(start), same(end), same(responsePrototype));
        verify(sync).batchCoprocessorService(eq("tbl"), same(methodDescriptor), same(request), same(start), same(end), same(responsePrototype),
                same(messageCallback));
    }

    // --- Eager null argument validation ---

    @Test
    public void testNullMandatoryArgs_rejectedEagerlyOnCallingThread() {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final AsyncHBaseExecutor async = newAsync(sync);

        final Get get = new Get(Bytes.toBytes("k"));
        final List<Get> gets = List.of(get);
        final AnyGet anyGet = AnyGet.of("k");
        final Collection<AnyGet> anyGets = List.of(anyGet);
        final Put put = new Put(Bytes.toBytes("k"));
        final List<Put> puts = List.of(put);
        final AnyPut anyPut = AnyPut.of("k");
        final Collection<AnyPut> anyPuts = List.of(anyPut);
        final Delete del = new Delete(Bytes.toBytes("k"));
        final List<Delete> dels = new ArrayList<>(List.of(del));
        final AnyDelete anyDel = AnyDelete.of("k");
        final Collection<AnyDelete> anyDels = List.of(anyDel);
        final RowMutations rawRm = new RowMutations(Bytes.toBytes("k"));
        final AnyRowMutations anyRm = AnyRowMutations.of("k");
        final Append rawAppend = new Append(Bytes.toBytes("k"));
        final AnyAppend anyAppend = AnyAppend.of("k");
        final Increment rawInc = new Increment(Bytes.toBytes("k"));
        final AnyIncrement anyInc = AnyIncrement.of("k");
        final Batch.Call<Service, Long> call = s -> 1L;
        final Batch.Callback<Long> callback = (r, row, v) -> {
        };
        final Batch.Callback<Message> msgCallback = (r, row, v) -> {
        };
        final Descriptors.MethodDescriptor md = mock(Descriptors.MethodDescriptor.class);
        final Message msg = mock(Message.class);

        // exists
        assertThrows(IllegalArgumentException.class, () -> async.exists(null, get));
        assertThrows(IllegalArgumentException.class, () -> async.exists("tbl", (Get) null));
        assertThrows(IllegalArgumentException.class, () -> async.exists(null, gets));
        assertThrows(IllegalArgumentException.class, () -> async.exists("tbl", (List<Get>) null));
        assertThrows(IllegalArgumentException.class, () -> async.exists(null, anyGet));
        assertThrows(IllegalArgumentException.class, () -> async.exists("tbl", (AnyGet) null));
        assertThrows(IllegalArgumentException.class, () -> async.exists(null, anyGets));
        assertThrows(IllegalArgumentException.class, () -> async.exists("tbl", (Collection<AnyGet>) null));

        // get
        assertThrows(IllegalArgumentException.class, () -> async.get(null, get));
        assertThrows(IllegalArgumentException.class, () -> async.get("tbl", (Get) null));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, gets));
        assertThrows(IllegalArgumentException.class, () -> async.get("tbl", (List<Get>) null));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, anyGet));
        assertThrows(IllegalArgumentException.class, () -> async.get("tbl", (AnyGet) null));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, anyGets));
        assertThrows(IllegalArgumentException.class, () -> async.get("tbl", (Collection<AnyGet>) null));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, get, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.get("tbl", (Get) null, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, gets, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.get("tbl", (List<Get>) null, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, anyGet, String.class));
        assertThrows(IllegalArgumentException.class, () -> async.get("tbl", anyGet, (Class<Object>) null));
        assertThrows(IllegalArgumentException.class, () -> async.get(null, anyGets, String.class));

        // scan
        assertThrows(IllegalArgumentException.class, () -> async.scan("tbl", (AnyScan) null));
        assertThrows(IllegalArgumentException.class, () -> async.scan(null, AnyScan.create()));
        assertThrows(IllegalArgumentException.class, () -> async.scan("tbl", "info", (Class<Object>) null));

        // put
        assertThrows(IllegalArgumentException.class, () -> async.put(null, put));
        assertThrows(IllegalArgumentException.class, () -> async.put("tbl", (Put) null));
        assertThrows(IllegalArgumentException.class, () -> async.put(null, puts));
        assertThrows(IllegalArgumentException.class, () -> async.put("tbl", (List<Put>) null));
        assertThrows(IllegalArgumentException.class, () -> async.put(null, anyPut));
        assertThrows(IllegalArgumentException.class, () -> async.put("tbl", (AnyPut) null));
        assertThrows(IllegalArgumentException.class, () -> async.put(null, anyPuts));
        assertThrows(IllegalArgumentException.class, () -> async.put("tbl", (Collection<AnyPut>) null));

        // delete
        assertThrows(IllegalArgumentException.class, () -> async.delete(null, del));
        assertThrows(IllegalArgumentException.class, () -> async.delete("tbl", (Delete) null));
        assertThrows(IllegalArgumentException.class, () -> async.delete(null, dels));
        assertThrows(IllegalArgumentException.class, () -> async.delete("tbl", (List<Delete>) null));
        assertThrows(IllegalArgumentException.class, () -> async.delete(null, anyDel));
        assertThrows(IllegalArgumentException.class, () -> async.delete("tbl", (AnyDelete) null));
        assertThrows(IllegalArgumentException.class, () -> async.delete(null, anyDels));
        assertThrows(IllegalArgumentException.class, () -> async.delete("tbl", (Collection<AnyDelete>) null));

        // mutateRow, append, increment
        assertThrows(IllegalArgumentException.class, () -> async.mutateRow(null, anyRm));
        assertThrows(IllegalArgumentException.class, () -> async.mutateRow("tbl", (AnyRowMutations) null));
        assertThrows(IllegalArgumentException.class, () -> async.mutateRow(null, rawRm));
        assertThrows(IllegalArgumentException.class, () -> async.mutateRow("tbl", (RowMutations) null));
        assertThrows(IllegalArgumentException.class, () -> async.append(null, anyAppend));
        assertThrows(IllegalArgumentException.class, () -> async.append("tbl", (AnyAppend) null));
        assertThrows(IllegalArgumentException.class, () -> async.append(null, rawAppend));
        assertThrows(IllegalArgumentException.class, () -> async.append("tbl", (Append) null));
        assertThrows(IllegalArgumentException.class, () -> async.increment(null, anyInc));
        assertThrows(IllegalArgumentException.class, () -> async.increment("tbl", (AnyIncrement) null));
        assertThrows(IllegalArgumentException.class, () -> async.increment(null, rawInc));
        assertThrows(IllegalArgumentException.class, () -> async.increment("tbl", (Increment) null));

        // incrementColumnValue & coprocessorService & batchCoprocessorService
        assertThrows(IllegalArgumentException.class, () -> async.incrementColumnValue(null, "k", "cf", "q", 1L));
        assertThrows(IllegalArgumentException.class, () -> async.incrementColumnValue(null, "k", "cf", "q", 1L, Durability.SYNC_WAL));
        assertThrows(IllegalArgumentException.class, () -> async.incrementColumnValue(null, "k", Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L));
        assertThrows(IllegalArgumentException.class,
                () -> async.incrementColumnValue(null, "k", Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, Durability.SYNC_WAL));
        assertThrows(IllegalArgumentException.class, () -> async.coprocessorService(null, "k"));
        assertThrows(IllegalArgumentException.class, () -> async.coprocessorService(null, Service.class, "a", "b", call));
        assertThrows(IllegalArgumentException.class, () -> async.coprocessorService("tbl", Service.class, "a", "z", (Batch.Call<Service, Object>) null));
        assertThrows(IllegalArgumentException.class, () -> async.coprocessorService(null, Service.class, "a", "b", call, callback));
        assertThrows(IllegalArgumentException.class, () -> async.coprocessorService("tbl", Service.class, "a", "z", null, (region, row, result) -> {
        }));
        assertThrows(IllegalArgumentException.class,
                () -> async.coprocessorService("tbl", Service.class, "a", "z", (Batch.Call<Service, Object>) instance -> null, null));
        assertThrows(IllegalArgumentException.class, () -> async.batchCoprocessorService(null, md, msg, "a", "b", msg));
        assertThrows(IllegalArgumentException.class, () -> async.batchCoprocessorService(null, md, msg, "a", "b", msg, msgCallback));
        assertThrows(IllegalArgumentException.class, () -> async.batchCoprocessorService("tbl", md, msg, "a", "z", msg, null));

        verifyNoInteractions(sync);
    }

    // --- Reflective parity contracts ---

    @Test
    public void testEveryAsyncMethod_delegatesToSameSignatureSyncMethodWithIdenticalArguments() throws Exception {
        int checked = 0;

        for (final Method asyncMethod : AsyncHBaseExecutor.class.getDeclaredMethods()) {
            if (!Modifier.isPublic(asyncMethod.getModifiers()) || asyncMethod.getName().equals("sync")) {
                continue;
            }

            final Class<?>[] types = asyncMethod.getParameterTypes();
            final Method syncMethod = HBaseExecutor.class.getMethod(asyncMethod.getName(), types);
            final Object[] args = Arrays.stream(types).map(AsyncHBaseExecutorTest::sample).toArray();

            final HBaseExecutor sync = mock(HBaseExecutor.class);
            final AsyncHBaseExecutor async = newAsync(sync);

            assertEquals(ContinuableFuture.class, asyncMethod.getReturnType(), asyncMethod.toString());
            ((ContinuableFuture<?>) asyncMethod.invoke(async, args)).get();

            syncMethod.invoke(verify(sync), args);
            verifyNoMoreInteractions(sync);
            checked++;
        }

        assertEquals(47, checked);
    }

    @Test
    public void testEveryPublicSyncOperation_hasAnAsyncTwin() {
        final Set<String> asyncSignatures = Arrays.stream(AsyncHBaseExecutor.class.getDeclaredMethods())
                .filter(m -> Modifier.isPublic(m.getModifiers()))
                .map(m -> m.getName() + Arrays.toString(m.getParameterTypes()))
                .collect(Collectors.toSet());

        final Set<String> missing = new TreeSet<>();

        for (final Method m : HBaseExecutor.class.getDeclaredMethods()) {
            if (Modifier.isPublic(m.getModifiers()) && !Modifier.isStatic(m.getModifiers()) && !SYNC_ONLY_METHODS.contains(m.getName())
                    && !asyncSignatures.contains(m.getName() + Arrays.toString(m.getParameterTypes()))) {
                missing.add(m.toString());
            }
        }

        assertTrue(missing.isEmpty(), "sync operations without an async twin: " + missing);
    }

    // --- Helpers ---

    private AsyncHBaseExecutor newAsync(final HBaseExecutor sync) {
        return new AsyncHBaseExecutor(sync, DIRECT_EXECUTOR);
    }

    private static Object sample(final Class<?> type) {
        final int n = sampleCounter++;

        if (type == String.class) {
            return "s" + n;
        } else if (type == long.class) {
            return 1000L + n;
        } else if (type == byte[].class) {
            return new byte[] { (byte) n };
        } else if (type == Class.class) {
            return Integer.class;
        } else if (type == Object.class) {
            return "o" + n;
        } else if (type == Durability.class) {
            return Durability.SKIP_WAL;
        } else if (type == List.class || type == Collection.class) {
            return new ArrayList<>(List.of("e" + n));
        } else {
            return mock(type);
        }
    }
}
