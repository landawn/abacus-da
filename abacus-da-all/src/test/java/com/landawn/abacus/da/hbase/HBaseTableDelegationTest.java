package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalMatchers.aryEq;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.ExecutionException;

import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.coprocessor.Batch;
import org.apache.hadoop.hbase.ipc.CoprocessorRpcChannel;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Service;
import com.google.protobuf.ServiceException;
import com.google.protobuf.StringValue;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u;
import com.landawn.abacus.util.stream.Stream;

class HBaseTableDelegationTest {
    private static final byte[] START = Bytes.toBytes("start");
    private static final byte[] END = Bytes.toBytes("end");
    private static final byte[] REGION = Bytes.toBytes("region");

    @Test
    void executorAndMapperForwardCoprocessorRangesAndReturnRegionResults() throws Throwable {
        final Table table = mock(Table.class);
        final HBaseExecutor executor = executor(table);
        try {
            final var mapper = executor.mapper(HBaseMapperTest.Profile.class, "people", NamingPolicy.CAMEL_CASE);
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
        } finally {
            executor.close();
        }
    }

    @Test
    void executorAndMapperCoprocessorCallbacksReceiveTheDriverRegionAndValues() throws Throwable {
        final Table table = mock(Table.class);
        final HBaseExecutor executor = executor(table);
        try {
            final var mapper = executor.mapper(HBaseMapperTest.Profile.class, "people", NamingPolicy.CAMEL_CASE);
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
        } finally {
            executor.close();
        }
    }

    @Test
    void objectRowKeysAreEncodedForExistsGetAndDelete() throws Exception {
        final Table table = mock(Table.class);
        final HBaseExecutor executor = executor(table);
        final byte[] row = Bytes.toBytes("row");
        final Result result = Result.create(List.of(new KeyValue(row, Bytes.toBytes("info"), Bytes.toBytes("value"), Bytes.toBytes("Ada"))));
        when(table.exists(any(Get.class))).thenReturn(true);
        when(table.get(any(Get.class))).thenReturn(result);
        try {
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
        } finally {
            executor.close();
        }
    }

    @Test
    void mutateRowReturnsTheValuesOfItsIncrementsAndAppends() throws Exception {
        final Table table = mock(Table.class);
        final HBaseExecutor executor = executor(table);
        final byte[] row = Bytes.toBytes("row");
        final Result counters = Result.create(List.of(new KeyValue(row, Bytes.toBytes("stats"), Bytes.toBytes("visits"), Bytes.toBytes(8L))));
        final RowMutations mutations = new RowMutations(row);
        final AnyRowMutations anyMutations = AnyRowMutations.of(mutations);
        when(table.mutateRow(mutations)).thenReturn(counters);
        try {
            assertSame(counters, executor.mutateRow("people", mutations));
            assertSame(counters, executor.mutateRow("people", anyMutations));
            assertSame(counters, executor.mapper(HBaseMapperTest.Profile.class, "people", NamingPolicy.CAMEL_CASE).mutateRow(anyMutations));
            assertSame(counters, executor.async().mutateRow("people", mutations).get());
            assertSame(counters, executor.async().mutateRow("people", anyMutations).get());
            verify(table, times(5)).close();
        } finally {
            executor.close();
        }
    }

    @Test
    void scanRejectsAMalformedTableNameAtTheCallLikeEveryOtherOperation() throws Exception {
        final Table table = mock(Table.class);
        final HBaseExecutor executor = executor(table);
        final byte[] family = Bytes.toBytes("info");
        try {
            for (final String malformed : List.of("", "bad:ns:table")) {
                assertThrows(IllegalArgumentException.class, () -> executor.scan(malformed, "info"));
                assertThrows(IllegalArgumentException.class, () -> executor.scan(malformed, family, family));
                assertThrows(IllegalArgumentException.class, () -> executor.scan(malformed, new Scan()));
                assertThrows(IllegalArgumentException.class, () -> executor.scan(malformed, AnyScan.create(), String.class));

                final ExecutionException failure = assertThrows(ExecutionException.class, () -> executor.async().scan(malformed, new Scan()).get());
                assertEquals(IllegalArgumentException.class, failure.getCause().getClass());
            }
        } finally {
            executor.close();
        }
    }

    @Test
    void columnScanOverloadsApplyProjectionsAndReleaseResources() throws Exception {
        final byte[] family = Bytes.toBytes("info");
        final byte[] qualifier = Bytes.toBytes("value");
        final Table table = mock(Table.class);
        final ResultScanner scanner = mock(ResultScanner.class);
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);
        when(scanner.iterator()).thenCallRealMethod();
        when(scanner.next()).thenReturn(scalarRow("7"), null, scalarRow("8"), null, scalarRow("9"), null);

        try (HBaseExecutor executor = executor(table)) {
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
    void anExhaustedScanIteratorFailsInsteadOfReturningNull() throws Exception {
        final Result row = Result.create(List.of(new KeyValue(Bytes.toBytes("row"), Bytes.toBytes("info"), Bytes.toBytes("value"), Bytes.toBytes("Ada"))));
        final ResultScanner scanner = mock(ResultScanner.class);
        // The client's own iterator, whose next() returns null at the end.
        when(scanner.iterator()).thenCallRealMethod();
        when(scanner.next()).thenReturn(row, (Result) null);
        final Table table = mock(Table.class);
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);
        final HBaseExecutor executor = executor(table);
        try (Stream<Result> rows = executor.scan("people", new Scan())) {
            final Iterator<Result> iterator = rows.iterator();
            assertSame(row, iterator.next());
            assertThrows(NoSuchElementException.class, iterator::next);
        } finally {
            executor.close();
        }
        verify(scanner).close();
        verify(table).close();
    }

    @Test
    void coprocessorChannelNeedsARowKey() throws Exception {
        final Table table = mock(Table.class);
        final HBaseExecutor executor = executor(table);
        final CoprocessorRpcChannel channel = mock(CoprocessorRpcChannel.class);
        when(table.coprocessorService(aryEq(START))).thenReturn(channel);
        try {
            final var mapper = executor.mapper(HBaseMapperTest.Profile.class, "people", NamingPolicy.CAMEL_CASE);
            assertThrows(IllegalArgumentException.class, () -> executor.coprocessorService("people", null));
            assertThrows(IllegalArgumentException.class, () -> executor.coprocessorService("people", u.Optional.empty()));
            assertThrows(IllegalArgumentException.class, () -> mapper.coprocessorService(null));
            assertThrows(IllegalArgumentException.class, () -> executor.async().coprocessorService("people", null));
            verify(table, never()).coprocessorService(any(byte[].class));

            assertSame(channel, executor.coprocessorService("people", "start"));
            assertSame(channel, executor.async().coprocessorService("people", "start").get());
            verify(table, times(2)).close();
        } finally {
            executor.close();
        }
    }

    @Test
    void coprocessorFailuresOtherThanIoKeepTheirKindAndCloseTheTable() throws Throwable {
        for (final Throwable failure : List.of(new IllegalStateException("runtime"), new AssertionError("error"), new ServiceException("checked"))) {
            final Table table = mock(Table.class);
            final HBaseExecutor executor = executor(table);
            doAnswer(invocation -> {
                throw failure;
            }).when(table).coprocessorService(eq(Service.class), any(), any(), any());
            try {
                final Throwable actual = assertThrows(Throwable.class, () -> executor.coprocessorService("people", Service.class, null, null, service -> 1L));
                if (failure instanceof ServiceException) {
                    assertTrue(actual instanceof RuntimeException);
                    assertSame(failure, actual.getCause());
                } else {
                    assertSame(failure, actual);
                }
                verify(table).close();
            } finally {
                executor.close();
            }
        }
    }

    @Test
    void aScanReleasesItsScannerAndTableHoweverItEnds() throws Exception {
        final Result good = scalarRow("1");
        final Result bad = scalarRow("not a number");
        final IOException fetchFailure = new IOException("region moved");
        final HBaseExecutor[] executors = new HBaseExecutor[4];
        final ResultScanner[] scanners = new ResultScanner[4];
        final Table[] tables = new Table[4];
        for (int i = 0; i < executors.length; i++) {
            scanners[i] = mock(ResultScanner.class);
            when(scanners[i].iterator()).thenCallRealMethod();
            tables[i] = mock(Table.class);
            when(tables[i].getScanner(any(Scan.class))).thenReturn(scanners[i]);
            executors[i] = executor(tables[i]);
        }
        when(scanners[0].next()).thenReturn(good, good, null);
        when(scanners[1].next()).thenReturn(good);
        when(scanners[2].next()).thenReturn(good, bad);
        when(scanners[3].next()).thenReturn(good).thenThrow(fetchFailure);

        // No try-with-resources: a terminal operation has to close the stream by itself.
        assertEquals(List.of(1, 1), executors[0].scan("people", new Scan(), Integer.class).toList()); // read to the end
        assertEquals(List.of(1), executors[1].scan("people", new Scan(), Integer.class).limit(1).toList()); // stopped early
        assertThrows(NumberFormatException.class, () -> executors[2].scan("people", new Scan(), Integer.class).toList()); // failed while mapping
        final UncheckedIOException failure = assertThrows(UncheckedIOException.class, () -> executors[3].scan("people", new Scan(), Integer.class).toList());
        assertSame(fetchFailure, failure.getCause());

        for (int i = 0; i < executors.length; i++) {
            verify(scanners[i]).close();
            verify(tables[i]).close();
            executors[i].close();
        }
    }

    private static Result scalarRow(final String value) {
        return Result.create(List.of(new KeyValue(Bytes.toBytes("row"), Bytes.toBytes("info"), Bytes.toBytes("value"), Bytes.toBytes(value))));
    }

    private static HBaseExecutor executor(final Table table) throws Exception {
        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        when(connection.getTable(TableName.valueOf("people"))).thenReturn(table);
        return new HBaseExecutor(connection);
    }
}
