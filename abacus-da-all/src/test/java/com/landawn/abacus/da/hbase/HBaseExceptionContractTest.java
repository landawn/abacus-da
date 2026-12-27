/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static com.landawn.abacus.da.hbase.HBaseTestFixtures.executorFor;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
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
import org.apache.hadoop.hbase.filter.FilterBase;
import org.apache.hadoop.hbase.filter.IncompatibleFilterException;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import com.google.protobuf.Service;
import com.google.protobuf.ServiceException;
import com.google.protobuf.StringValue;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Exception, null-validation, driver-failure, and mutation-cleanup contracts for
 * {@link HBaseExecutor}, {@link HBaseExecutor.HBaseMapper}, {@link AsyncHBaseExecutor},
 * and {@code Any*} HBase request builders.
 */
public class HBaseExceptionContractTest extends TestBase {

    private static final byte[] ROW = { 1 };
    private static final byte[] FAMILY = { 2 };
    private static final byte[] QUALIFIER = { 3 };

    enum DriverOperation {
        EXISTS_ROW,
        EXISTS_GET,
        EXISTS_BATCH,
        GET_ROW,
        GET_GET,
        GET_BATCH,
        GET_TYPED_ROW,
        PUT,
        PUT_BATCH,
        DELETE_ROW,
        DELETE,
        DELETE_BATCH,
        MUTATE,
        APPEND,
        INCREMENT,
        INCREMENT_COLUMN,
        INCREMENT_DURABLE,
        COPROCESSOR,
        COPROCESSOR_CALLBACK,
        BATCH_COPROCESSOR,
        BATCH_COPROCESSOR_CALLBACK,
        MAPPER_COPROCESSOR,
        MAPPER_COPROCESSOR_CALLBACK,
        MAPPER_BATCH_COPROCESSOR,
        MAPPER_BATCH_COPROCESSOR_CALLBACK
    }

    // --- Construction & close() failures ---

    @Test
    void failureToAcquireAdminRetainsCauseAndLeavesConnectionWithCaller() throws Exception {
        final Connection connection = mock(Connection.class);
        final IOException failure = new IOException("admin unavailable");
        when(connection.getAdmin()).thenThrow(failure);

        assertSame(failure, assertThrows(UncheckedIOException.class, () -> new HBaseExecutor(connection)).getCause());
        verify(connection, never()).close();
    }

    @ParameterizedTest
    @MethodSource("closeFailures")
    void connectionCloseFailureIsNotLostWhenAdminClosedSuccessfully(final Throwable failure) throws Exception {
        final Connection connection = mock(Connection.class);
        final Admin admin = mock(Admin.class);
        when(connection.getAdmin()).thenReturn(admin);
        doAnswer(invocation -> {
            throw failure;
        }).when(connection).close();

        final HBaseExecutor executor = new HBaseExecutor(connection);
        final Throwable actual = assertThrows(failure.getClass(), executor::close);
        assertSame(failure, actual);
        verify(admin).close();
        verify(connection).close();
    }

    static Stream<Throwable> closeFailures() {
        return Stream.of(new IOException("I/O"), new IllegalStateException("runtime"), new AssertionError("error"));
    }

    @Test
    void closePreservesAdminFailureAndSuppressesConnectionFailure() throws Exception {
        final Connection conn = mock(Connection.class);
        final Admin admin = mock(Admin.class);
        final IOException adminFailure = new IOException("admin close failed");
        final IOException connectionFailure = new IOException("connection close failed");
        when(conn.getAdmin()).thenReturn(admin);
        when(conn.isClosed()).thenReturn(false);
        doThrow(adminFailure).when(admin).close();
        doThrow(connectionFailure).when(conn).close();

        final HBaseExecutor executor = new HBaseExecutor(conn);
        final IOException actual = assertThrows(IOException.class, executor::close);

        assertSame(adminFailure, actual);
        assertEquals(1, actual.getSuppressed().length);
        assertSame(connectionFailure, actual.getSuppressed()[0]);
        verify(conn).close();
    }

    @Test
    void closeSameFailureFromBothResourcesIsNotSuppressedOntoItself() throws Exception {
        final Connection connection = mock(Connection.class);
        final Admin admin = mock(Admin.class);
        final IOException failure = new IOException("shared failure");
        when(connection.getAdmin()).thenReturn(admin);
        doAnswer(invocation -> {
            throw failure;
        }).when(admin).close();
        doAnswer(invocation -> {
            throw failure;
        }).when(connection).close();

        final HBaseExecutor executor = new HBaseExecutor(connection);
        assertSame(failure, assertThrows(IOException.class, executor::close));
        assertEquals(0, failure.getSuppressed().length);
        verify(connection).close();
    }

    @Test
    void closeWrapsCheckedAdminFailureInIoExceptionAndSuppressesConnectionFailure() throws Exception {
        final Connection connection = mock(Connection.class);
        final Admin admin = mock(Admin.class);
        when(connection.getAdmin()).thenReturn(admin);
        when(connection.isClosed()).thenReturn(false);

        final Throwable adminFailure = new Throwable("admin close failed");
        doAnswer(invocation -> {
            throw adminFailure;
        }).when(admin).close();

        final RuntimeException connectionFailure = new IllegalStateException("connection close failed");
        doAnswer(invocation -> {
            throw connectionFailure;
        }).when(connection).close();

        final HBaseExecutor executor = new HBaseExecutor(connection);
        final IOException thrown = assertThrows(IOException.class, executor::close);
        assertSame(adminFailure, thrown.getCause());
        assertEquals(1, thrown.getCause().getSuppressed().length);
        assertSame(connectionFailure, thrown.getCause().getSuppressed()[0]);
    }

    @Test
    void closeWrapsCheckedNonIoExceptionWithCauseAndMessage() throws Exception {
        final Connection conn = mock(Connection.class);
        final Admin admin = mock(Admin.class);
        final Exception checked = new Exception("not io");
        when(conn.getAdmin()).thenReturn(admin);
        when(conn.isClosed()).thenReturn(true);
        doAnswer(invocation -> {
            throw checked;
        }).when(admin).close();

        final HBaseExecutor executor = new HBaseExecutor(conn);
        final IOException wrapped = assertThrows(IOException.class, executor::close);
        assertSame(checked, wrapped.getCause());
        assertEquals("java.lang.Exception: not io", wrapped.getMessage());
    }

    // --- Metadata, conversion & scanner null-validation ---

    @Test
    void metadataArgumentsAreValidatedBeforeCacheAccess() {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getRowKeySetMethod(null)).getMessage().contains("targetType"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getClassFamilyColumnNameMap(null, NamingPolicy.CAMEL_CASE)).getMessage()
                .contains("entityClass"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getClassFamilyColumnNameMap(String.class, null)).getMessage()
                .contains("namingPolicy"));
        assertTrue(
                assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getClassFamilyColumnNameMap(null, null)).getMessage().contains("entityClass"));
    }

    @Test
    void requiredConversionArgumentsUseArgumentValidationInSignatureOrder() {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toValue(null, String.class)).getMessage().contains("result"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toValue(null, null)).getMessage().contains("result"));
        assertTrue(
                assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList((List<Result>) null, String.class)).getMessage().contains("results"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList((List<Result>) null, null)).getMessage().contains("results"));
    }

    @Test
    void cellDecodersRejectNullCellsBeforeReadingTheirArrays() {
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getRowKeyString(null));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getFamilyString(null));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getQualifierString(null));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getValueString(null));
    }

    @Test
    void scannerIsRequiredOnlyWhenWindowReadsRowsAndClosesOnTargetValidationFailure() throws IOException {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList((ResultScanner) null, String.class)).getMessage()
                .contains("resultScanner"));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(null, 0, 1, String.class));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(null, 1, 0, String.class));
        assertTrue(HBaseExecutor.toList(null, 0, 0, String.class).isEmpty());
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(null, 0, 0, null)).getMessage().contains("targetType"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(null, -1, 0, String.class)).getMessage().contains("Offset"));

        final ResultScanner scanner = mock(ResultScanner.class);
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(scanner, (Class<String>) null));
        verify(scanner, never()).next();
        verify(scanner).close();
    }

    @Test
    void entityAnnotatedMapAndNonBeanClassRejectedCleanly() throws Exception {
        final Cell cell = new KeyValue(Bytes.toBytes("r1"), Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        final Result nonEmpty = Result.create(List.of(cell));

        final IllegalArgumentException listEx = assertThrows(IllegalArgumentException.class,
                () -> HBaseExecutor.toList(List.of(nonEmpty), EntityAnnotatedMap.class));
        assertEquals("Map type is not supported for HBase result conversion", listEx.getMessage());

        final IllegalArgumentException checkMapEx = assertThrows(IllegalArgumentException.class,
                () -> HBaseExecutor.checkEntityClass(EntityAnnotatedMap.class));
        assertTrue(checkMapEx.getMessage().contains("Only bean classes with getter/setter methods are supported"));

        final IllegalArgumentException checkStringEx = assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.checkEntityClass(String.class));
        assertEquals("Unsupported type: java.lang.String. Only bean classes with getter/setter methods are supported", checkStringEx.getMessage());

        final Connection conn = mock(Connection.class);
        try (HBaseExecutor executor = new HBaseExecutor(conn)) {
            final IllegalArgumentException mapperStringEx = assertThrows(IllegalArgumentException.class, () -> executor.mapper(String.class));
            assertTrue(mapperStringEx.getMessage().contains("is not an entity class with getter/setter method"));

            final IllegalArgumentException mapperMapEx = assertThrows(IllegalArgumentException.class, () -> executor.mapper(EntityAnnotatedMap.class));
            assertTrue(mapperMapEx.getMessage().contains("is a Map, not an entity class with getter/setter method"));

            final IllegalArgumentException mapperTableMapEx = assertThrows(IllegalArgumentException.class,
                    () -> executor.mapper(EntityTableAnnotatedMap.class));
            assertTrue(mapperTableMapEx.getMessage().contains("is a Map, not an entity class with getter/setter method"));
        }
    }

    // --- Executor & mapper null / malformed argument validation ---

    @Test
    void nullOperationArgsAndNullTableNameRejectedBeforeAcquiringTable() throws Exception {
        final Connection conn = mock(Connection.class);
        when(conn.getAdmin()).thenReturn(mock(Admin.class));

        final Get get = new Get(Bytes.toBytes("row"));
        final Put put = new Put(Bytes.toBytes("row")).addColumn(Bytes.toBytes("f"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        final Delete delete = new Delete(Bytes.toBytes("row"));

        try (HBaseExecutor executor = new HBaseExecutor(conn)) {
            assertThrows(IllegalArgumentException.class, () -> executor.mapper(null));

            // Null Any* arguments
            assertThrows(IllegalArgumentException.class, () -> executor.exists("tbl", (AnyGet) null));
            assertThrows(IllegalArgumentException.class, () -> executor.exists("tbl", (Collection<AnyGet>) null));
            assertThrows(IllegalArgumentException.class, () -> executor.get("tbl", (AnyGet) null));
            assertThrows(IllegalArgumentException.class, () -> executor.get("tbl", (Collection<AnyGet>) null));
            assertThrows(IllegalArgumentException.class, () -> executor.put("tbl", (AnyPut) null));
            assertThrows(IllegalArgumentException.class, () -> executor.put("tbl", (Collection<AnyPut>) null));
            assertThrows(IllegalArgumentException.class, () -> executor.delete("tbl", (AnyDelete) null));
            assertThrows(IllegalArgumentException.class, () -> executor.delete("tbl", (Collection<AnyDelete>) null));
            assertThrows(IllegalArgumentException.class, () -> executor.mutateRow("tbl", (AnyRowMutations) null));
            assertThrows(IllegalArgumentException.class, () -> executor.append("tbl", (AnyAppend) null));
            assertThrows(IllegalArgumentException.class, () -> executor.increment("tbl", (AnyIncrement) null));
            assertThrows(IllegalArgumentException.class, () -> executor.scan("tbl", (AnyScan) null));
            assertThrows(IllegalArgumentException.class, () -> executor.scan(null, AnyScan.create()));
            assertThrows(IllegalArgumentException.class, () -> executor.scan("tbl", "info", (Class<EntityWithoutId>) null));

            // Null raw arguments
            assertThrows(IllegalArgumentException.class, () -> executor.exists("tbl", (Get) null));
            assertThrows(IllegalArgumentException.class, () -> executor.exists("tbl", (List<Get>) null));
            assertThrows(IllegalArgumentException.class, () -> executor.get("tbl", (Get) null));
            assertThrows(IllegalArgumentException.class, () -> executor.get("tbl", (List<Get>) null));
            assertThrows(IllegalArgumentException.class, () -> executor.get("tbl", (Get) null, EntityWithoutId.class));
            assertThrows(IllegalArgumentException.class, () -> executor.get("tbl", (List<Get>) null, EntityWithoutId.class));
            assertThrows(IllegalArgumentException.class, () -> executor.put("tbl", (Put) null));
            assertThrows(IllegalArgumentException.class, () -> executor.put("tbl", (List<Put>) null));
            assertThrows(IllegalArgumentException.class, () -> executor.delete("tbl", (Delete) null));
            assertThrows(IllegalArgumentException.class, () -> executor.delete("tbl", (List<Delete>) null));
            assertThrows(IllegalArgumentException.class, () -> executor.mutateRow("tbl", (RowMutations) null));
            assertThrows(IllegalArgumentException.class, () -> executor.append("tbl", (Append) null));
            assertThrows(IllegalArgumentException.class, () -> executor.increment("tbl", (Increment) null));
            assertThrows(IllegalArgumentException.class, () -> executor.delete("tbl", (Object) null));

            // Null table names
            assertThrows(IllegalArgumentException.class, () -> executor.getTable(null));
            assertThrows(IllegalArgumentException.class, () -> executor.exists(null, get));
            assertThrows(IllegalArgumentException.class, () -> executor.exists(null, List.of(get)));
            assertThrows(IllegalArgumentException.class, () -> executor.exists(null, AnyGet.of("row")));
            assertThrows(IllegalArgumentException.class, () -> executor.exists(null, "row"));
            assertThrows(IllegalArgumentException.class, () -> executor.get(null, get));
            assertThrows(IllegalArgumentException.class, () -> executor.get(null, List.of(get)));
            assertThrows(IllegalArgumentException.class, () -> executor.get(null, AnyGet.of("row"), EntityWithoutId.class));
            assertThrows(IllegalArgumentException.class, () -> executor.get(null, "row"));
            assertThrows(IllegalArgumentException.class, () -> executor.put(null, put));
            assertThrows(IllegalArgumentException.class, () -> executor.put(null, List.of(put)));
            assertThrows(IllegalArgumentException.class, () -> executor.delete(null, delete));
            assertThrows(IllegalArgumentException.class, () -> executor.delete(null, List.of(delete)));
            assertThrows(IllegalArgumentException.class, () -> executor.delete(null, "row"));
            assertThrows(IllegalArgumentException.class, () -> executor.mutateRow(null, new RowMutations(Bytes.toBytes("row"))));
            assertThrows(IllegalArgumentException.class, () -> executor.append(null, new Append(Bytes.toBytes("row"))));
            assertThrows(IllegalArgumentException.class, () -> executor.increment(null, new Increment(Bytes.toBytes("row"))));
            assertThrows(IllegalArgumentException.class, () -> executor.incrementColumnValue(null, "row", "f", "q", 1L));
            assertThrows(IllegalArgumentException.class, () -> executor.coprocessorService(null, "row"));
            assertThrows(IllegalArgumentException.class, () -> executor.batchCoprocessorService(null, null, null, null, null, null));

            // Null coprocessor callable/callback
            final Descriptors.MethodDescriptor methodDescriptor = mock(Descriptors.MethodDescriptor.class);
            final Message request = mock(Message.class);
            final Message responsePrototype = mock(Message.class);
            assertThrows(IllegalArgumentException.class,
                    () -> executor.batchCoprocessorService("tbl", methodDescriptor, request, "a", "z", responsePrototype, null));
            assertThrows(IllegalArgumentException.class, () -> executor.coprocessorService("tbl", Service.class, "a", "z", null));
            assertThrows(IllegalArgumentException.class, () -> executor.coprocessorService("tbl", Service.class, "a", "z", null, (region, row, result) -> {
            }));
            assertThrows(IllegalArgumentException.class, () -> executor.coprocessorService("tbl", Service.class, "a", "z", instance -> null, null));

            verify(conn, never()).getTable(any(TableName.class));
        }
    }

    @Test
    void typedReadsValidateBeforeAcquiringTable() throws IOException {
        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));

        try (HBaseExecutor executor = new HBaseExecutor(connection)) {
            clearInvocations(connection);

            final Get get = new Get(Bytes.toBytes("row"));
            final AnyGet anyGet = AnyGet.of("row");
            final Collection<AnyGet> anyGets = List.of(anyGet);

            assertThrows(IllegalArgumentException.class, () -> executor.get("table", get, null));
            assertThrows(IllegalArgumentException.class, () -> executor.get("table", List.of(get), null));
            assertThrows(IllegalArgumentException.class, () -> executor.get("table", anyGet, null));
            assertThrows(IllegalArgumentException.class, () -> executor.get("table", anyGets, null));
            assertThrows(IllegalArgumentException.class, () -> executor.get(null, get, null));
            verify(connection, never()).getTable(any(TableName.class));
        }
    }

    @Test
    void typedBatchReadAcquiresTableBeforeDelegatingNullElements() throws IOException {
        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        final IOException failure = new IOException("table unavailable");
        when(connection.getTable(any(TableName.class))).thenThrow(failure);

        try (HBaseExecutor executor = new HBaseExecutor(connection)) {
            final UncheckedIOException actual = assertThrows(UncheckedIOException.class, () -> executor.get("table", Arrays.asList((Get) null), String.class));
            assertSame(failure, actual.getCause());
        }
    }

    @Test
    void scanRejectsMalformedTableNameAtCallSite() throws Exception {
        final Table table = mock(Table.class);
        final byte[] family = Bytes.toBytes("info");

        try (HBaseExecutor executor = executorFor("people", table)) {
            for (final String malformed : List.of("", "bad:ns:table")) {
                assertThrows(IllegalArgumentException.class, () -> executor.scan(malformed, "info"));
                assertThrows(IllegalArgumentException.class, () -> executor.scan(malformed, family, family));
                assertThrows(IllegalArgumentException.class, () -> executor.scan(malformed, new Scan()));
                assertThrows(IllegalArgumentException.class, () -> executor.scan(malformed, AnyScan.create(), String.class));

                final ExecutionException failure = assertThrows(ExecutionException.class, () -> executor.async().scan(malformed, new Scan()).get());
                assertEquals(IllegalArgumentException.class, failure.getCause().getClass());
            }
        }
    }

    @Test
    void invalidCounterOrScanArgumentsFailBeforeTableAcquisition() throws IOException {
        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));

        try (HBaseExecutor executor = new HBaseExecutor(connection)) {
            for (final Object row : new Object[] { null, Optional.empty(), "", new byte[32768] }) {
                assertThrows(IllegalArgumentException.class, () -> executor.incrementColumnValue("t", row, "cf", "q", 1L));
                assertThrows(IllegalArgumentException.class, () -> executor.incrementColumnValue("t", row, "cf", "q", 1L, Durability.SYNC_WAL));
            }
            for (final String name : new String[] { null, "", "é".repeat(64) }) {
                final byte[] family = name == null ? null : Bytes.toBytes(name);
                assertThrows(IllegalArgumentException.class, () -> executor.incrementColumnValue("t", "key", name, "q", 1L));
                assertThrows(IllegalArgumentException.class, () -> executor.incrementColumnValue("t", "key", family, null, 1L, Durability.SYNC_WAL));
                assertThrows(IllegalArgumentException.class, () -> executor.scan("t", name));
                assertThrows(IllegalArgumentException.class, () -> executor.scan("t", family, Bytes.toBytes("q"), String.class));
            }

            final AsyncHBaseExecutor async = executor.async();
            assertThrows(IllegalArgumentException.class, () -> async.scan("t", (String) null));
            assertThrows(IllegalArgumentException.class, () -> async.scan("t", new byte[0], String.class));
            assertThrows(IllegalArgumentException.class, () -> async.incrementColumnValue("t", null, "cf", "q", 1L));
            assertThrows(IllegalArgumentException.class, () -> async.incrementColumnValue("t", "key", "", "q", 1L));

            final var scan = async.scan("t", "é".repeat(64));
            final var increment = async.incrementColumnValue("t", "key", new byte[128], null, 1L);
            assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, () -> scan.get(10, TimeUnit.SECONDS)).getCause());
            assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, () -> increment.get(10, TimeUnit.SECONDS)).getCause());
        }
        verify(connection, never()).getTable(TableName.valueOf("t"));
    }

    @Test
    void nullDurabilityAndNullCoprocessorArgumentsFailEagerlyBeforeTableOrAsyncSubmission() throws IOException {
        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        final Descriptors.MethodDescriptor method = mock(Descriptors.MethodDescriptor.class);
        final StringValue request = StringValue.of("req");
        final StringValue response = StringValue.of("resp");
        final Batch.Call<Service, String> call = s -> "ok";
        final Batch.Callback<String> callback = (r, row, v) -> {
        };
        final Batch.Callback<StringValue> msgCallback = (r, row, v) -> {
        };

        try (HBaseExecutor executor = new HBaseExecutor(connection)) {
            final var mapper = executor.mapper(HBaseTestFixtures.Profile.class, "t", NamingPolicy.CAMEL_CASE);
            final AsyncHBaseExecutor async = executor.async();

            assertThrows(IllegalArgumentException.class, () -> executor.incrementColumnValue("t", "k", "cf", "q", 1L, null));
            assertThrows(IllegalArgumentException.class, () -> executor.incrementColumnValue("t", "k", Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, null));
            assertThrows(IllegalArgumentException.class, () -> mapper.incrementColumnValue("k", "cf", "q", 1L, null));
            assertThrows(IllegalArgumentException.class, () -> mapper.incrementColumnValue("k", Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, null));
            assertThrows(IllegalArgumentException.class, () -> async.incrementColumnValue("t", "k", "cf", "q", 1L, null));
            assertThrows(IllegalArgumentException.class, () -> async.incrementColumnValue("t", "k", Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, null));

            assertThrows(IllegalArgumentException.class, () -> executor.coprocessorService("t", (Class<Service>) null, "a", "z", call));
            assertThrows(IllegalArgumentException.class, () -> executor.coprocessorService("t", (Class<Service>) null, "a", "z", call, callback));
            assertThrows(IllegalArgumentException.class, () -> mapper.coprocessorService((Class<Service>) null, "a", "z", call));
            assertThrows(IllegalArgumentException.class, () -> mapper.coprocessorService((Class<Service>) null, "a", "z", call, callback));
            assertThrows(IllegalArgumentException.class, () -> async.coprocessorService("t", (Class<Service>) null, "a", "z", call));
            assertThrows(IllegalArgumentException.class, () -> async.coprocessorService("t", (Class<Service>) null, "a", "z", call, callback));

            assertThrows(IllegalArgumentException.class, () -> executor.batchCoprocessorService("t", null, request, "a", "z", response));
            assertThrows(IllegalArgumentException.class, () -> executor.batchCoprocessorService("t", method, null, "a", "z", response));
            assertThrows(IllegalArgumentException.class, () -> executor.batchCoprocessorService("t", method, request, "a", "z", null));
            assertThrows(IllegalArgumentException.class, () -> executor.batchCoprocessorService("t", null, request, "a", "z", response, msgCallback));
            assertThrows(IllegalArgumentException.class, () -> executor.batchCoprocessorService("t", method, null, "a", "z", response, msgCallback));
            assertThrows(IllegalArgumentException.class, () -> executor.batchCoprocessorService("t", method, request, "a", "z", null, msgCallback));

            assertThrows(IllegalArgumentException.class, () -> mapper.batchCoprocessorService(null, request, "a", "z", response));
            assertThrows(IllegalArgumentException.class, () -> mapper.batchCoprocessorService(method, null, "a", "z", response));
            assertThrows(IllegalArgumentException.class, () -> mapper.batchCoprocessorService(method, request, "a", "z", null));
            assertThrows(IllegalArgumentException.class, () -> mapper.batchCoprocessorService(null, request, "a", "z", response, msgCallback));
            assertThrows(IllegalArgumentException.class, () -> mapper.batchCoprocessorService(method, null, "a", "z", response, msgCallback));
            assertThrows(IllegalArgumentException.class, () -> mapper.batchCoprocessorService(method, request, "a", "z", null, msgCallback));

            assertThrows(IllegalArgumentException.class, () -> async.batchCoprocessorService("t", null, request, "a", "z", response));
            assertThrows(IllegalArgumentException.class, () -> async.batchCoprocessorService("t", method, null, "a", "z", response));
            assertThrows(IllegalArgumentException.class, () -> async.batchCoprocessorService("t", method, request, "a", "z", null));
            assertThrows(IllegalArgumentException.class, () -> async.batchCoprocessorService("t", null, request, "a", "z", response, msgCallback));
            assertThrows(IllegalArgumentException.class, () -> async.batchCoprocessorService("t", method, null, "a", "z", response, msgCallback));
            assertThrows(IllegalArgumentException.class, () -> async.batchCoprocessorService("t", method, request, "a", "z", null, msgCallback));
        }

        verify(connection, never()).getTable(TableName.valueOf("t"));
    }

    @Test
    void mapperValidatesEntityMetadataBeforeLaterParameters() {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> new HBaseExecutor.HBaseMapper<>(EntityWithoutId.class, null, null, null));
        assertTrue(failure.getMessage().contains("No or multiple ids"));
    }

    @Test
    void mapperWritesPropagateByteConversionFailuresBeforeAcquiringTable() throws IOException {
        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));

        try (HBaseExecutor executor = new HBaseExecutor(connection)) {
            final HBaseExecutor.HBaseMapper<OpaqueKeyEntity, Object> mapper = executor.mapper(OpaqueKeyEntity.class, "table", null);
            final IllegalStateException failure = new IllegalStateException("cannot encode key");
            final Object key = new Object() {
                @Override
                public String toString() {
                    throw failure;
                }
            };
            final OpaqueKeyEntity entity = new OpaqueKeyEntity();
            entity.setId(key);

            assertSame(failure, assertThrows(IllegalStateException.class, () -> mapper.put(entity)));
            assertSame(failure, assertThrows(IllegalStateException.class, () -> mapper.put((Collection<OpaqueKeyEntity>) List.of(entity))));
            assertSame(failure, assertThrows(IllegalStateException.class, () -> mapper.delete(entity)));
            assertSame(failure, assertThrows(IllegalStateException.class, () -> mapper.delete((Collection<OpaqueKeyEntity>) List.of(entity))));
            verify(connection, never()).getTable(any(TableName.class));
        }
    }

    @Test
    void mapperRejectsUnsupportedRowKeyMetadataEagerlyAtConstruction() throws IOException {
        final Connection connection = mock(Connection.class);
        final Table table = mock(Table.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        when(connection.getTable(any(TableName.class))).thenReturn(table);
        final Result row = Result.create(List.of(new KeyValue(Bytes.toBytes("row"), Bytes.toBytes("family"), new byte[0], Bytes.toBytes("value"))));
        when(table.get(any(Get.class))).thenReturn(row);
        when(table.get(anyList())).thenReturn(new Result[] { row });

        try (HBaseExecutor executor = new HBaseExecutor(connection)) {
            assertThrows(IllegalArgumentException.class, () -> executor.mapper(VersionedKeyEntity.class, "table", null));
            verify(connection, never()).getTable(any(TableName.class));

            assertThrows(IllegalArgumentException.class, () -> executor.get("table", "row", VersionedKeyEntity.class));
            assertThrows(IllegalArgumentException.class, () -> executor.get("table", AnyGet.of("row"), VersionedKeyEntity.class));
            assertThrows(IllegalArgumentException.class, () -> executor.get("table", List.of(AnyGet.of("row")), VersionedKeyEntity.class));
        }
    }

    // --- Driver IOException & Coprocessor Throwable propagation ---

    @ParameterizedTest
    @EnumSource(DriverOperation.class)
    void driverIoFailurePreservesCauseAndClosesAcquiredTable(final DriverOperation operation) throws Exception {
        final IOException failure = new IOException("driver operation failed");
        final Table table = mock(Table.class, invocation -> {
            if (invocation.getMethod().getName().equals("close")) {
                return null;
            }
            throw failure;
        });
        final Descriptors.MethodDescriptor method = mock(Descriptors.MethodDescriptor.class);
        final StringValue request = StringValue.of("req");
        final StringValue response = StringValue.of("resp");

        try (HBaseExecutor executor = executorFor(table)) {
            final UncheckedIOException actual = assertThrows(UncheckedIOException.class, () -> {
                switch (operation) {
                    case EXISTS_ROW -> executor.exists("items", ROW);
                    case EXISTS_GET -> executor.exists("items", new Get(ROW));
                    case EXISTS_BATCH -> executor.exists("items", List.of(new Get(ROW)));
                    case GET_ROW -> executor.get("items", ROW);
                    case GET_GET -> executor.get("items", new Get(ROW));
                    case GET_BATCH -> executor.get("items", List.of(new Get(ROW)));
                    case GET_TYPED_ROW -> executor.get("items", ROW, String.class);
                    case PUT -> executor.put("items", new Put(ROW));
                    case PUT_BATCH -> executor.put("items", List.of(new Put(ROW)));
                    case DELETE_ROW -> executor.delete("items", ROW);
                    case DELETE -> executor.delete("items", new Delete(ROW));
                    case DELETE_BATCH -> executor.delete("items", List.of(new Delete(ROW)));
                    case MUTATE -> executor.mutateRow("items", RowMutations.of(List.of(new Put(ROW).addColumn(FAMILY, QUALIFIER, ROW))));
                    case APPEND -> executor.append("items", new Append(ROW));
                    case INCREMENT -> executor.increment("items", new Increment(ROW));
                    case INCREMENT_COLUMN -> executor.incrementColumnValue("items", ROW, FAMILY, QUALIFIER, 1L);
                    case INCREMENT_DURABLE -> executor.incrementColumnValue("items", ROW, FAMILY, QUALIFIER, 1L, Durability.SYNC_WAL);
                    case COPROCESSOR -> executor.coprocessorService("items", Service.class, ROW, ROW, service -> null);
                    case COPROCESSOR_CALLBACK -> executor.coprocessorService("items", Service.class, ROW, ROW, service -> null, (region, row, value) -> {
                    });
                    case BATCH_COPROCESSOR -> executor.batchCoprocessorService("items", method, request, ROW, ROW, response);
                    case BATCH_COPROCESSOR_CALLBACK -> executor.batchCoprocessorService("items", method, request, ROW, ROW, response, (region, row, value) -> {
                    });
                    case MAPPER_COPROCESSOR -> executor.mapper(HBaseTestFixtures.Profile.class, "items", NamingPolicy.CAMEL_CASE)
                            .coprocessorService(Service.class, ROW, ROW, service -> null);
                    case MAPPER_COPROCESSOR_CALLBACK -> executor.mapper(HBaseTestFixtures.Profile.class, "items", NamingPolicy.CAMEL_CASE)
                            .coprocessorService(Service.class, ROW, ROW, service -> null, (region, row, value) -> {
                            });
                    case MAPPER_BATCH_COPROCESSOR -> executor.mapper(HBaseTestFixtures.Profile.class, "items", NamingPolicy.CAMEL_CASE)
                            .batchCoprocessorService(method, request, ROW, ROW, response);
                    case MAPPER_BATCH_COPROCESSOR_CALLBACK -> executor.mapper(HBaseTestFixtures.Profile.class, "items", NamingPolicy.CAMEL_CASE)
                            .batchCoprocessorService(method, request, ROW, ROW, response, (region, row, value) -> {
                            });
                }
            });
            assertSame(failure, actual.getCause());
            verify(table).close();
        }
    }

    @Test
    void coprocessorBoundaryConversionFailuresPreserveCauseBeforeAcquiringTable() throws IOException {
        final Connection connection = mock(Connection.class);
        final Table table = mock(Table.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        when(connection.getTable(any(TableName.class))).thenReturn(table);
        final Descriptors.MethodDescriptor method = mock(Descriptors.MethodDescriptor.class);
        final StringValue request = StringValue.of("req");
        final StringValue response = StringValue.of("resp");

        try (HBaseExecutor executor = new HBaseExecutor(connection)) {
            for (final Throwable failure : List.of(new IllegalStateException("cannot encode boundary"), new AssertionError("boundary conversion error"))) {
                final Object boundary = new Object() {
                    @Override
                    public String toString() {
                        if (failure instanceof Error error) {
                            throw error;
                        }
                        throw (RuntimeException) failure;
                    }
                };

                assertSame(failure, assertThrows(failure.getClass(), () -> executor.coprocessorService("table", boundary)));
                assertSame(failure,
                        assertThrows(failure.getClass(), () -> executor.coprocessorService("table", Service.class, boundary, null, service -> null)));
                assertSame(failure, assertThrows(failure.getClass(),
                        () -> executor.coprocessorService("table", Service.class, boundary, null, service -> null, (region, row, value) -> {
                        })));
                assertSame(failure,
                        assertThrows(failure.getClass(), () -> executor.batchCoprocessorService("table", method, request, boundary, null, response)));
                assertSame(failure, assertThrows(failure.getClass(),
                        () -> executor.batchCoprocessorService("table", method, request, boundary, null, response, (region, row, value) -> {
                        })));
            }
        }

        verify(connection, never()).getTable(any(TableName.class));
        verify(table, never()).close();
    }

    @Test
    void coprocessorFailuresOtherThanIoKeepTheirKindAndCloseTable() throws Throwable {
        for (final Throwable failure : List.of(new IllegalStateException("runtime"), new AssertionError("error"), new ServiceException("checked"))) {
            final Table table = mock(Table.class);
            doAnswer(invocation -> {
                throw failure;
            }).when(table).coprocessorService(eq(Service.class), any(), any(), any());

            try (HBaseExecutor executor = executorFor("people", table)) {
                final Throwable actual = assertThrows(Throwable.class, () -> executor.coprocessorService("people", Service.class, null, null, service -> 1L));
                if (failure instanceof ServiceException) {
                    assertTrue(actual instanceof RuntimeException);
                    assertSame(failure, actual.getCause());
                } else {
                    assertSame(failure, actual);
                }
                verify(table).close();
            }
        }
    }

    @Test
    void coprocessorAndBatchOverloadsWrapNonExceptionThrowableAndRethrowRuntimeException() throws Throwable {
        final Batch.Call<Service, String> callable = service -> "ok";
        final Batch.Callback<String> callback = (region, row, value) -> {
        };
        final Descriptors.MethodDescriptor method = mock(Descriptors.MethodDescriptor.class);
        final StringValue request = StringValue.of("request");
        final StringValue response = StringValue.of("response");
        final Batch.Callback<StringValue> msgCallback = (region, row, value) -> {
        };

        final Table table1 = mock(Table.class);
        try (HBaseExecutor executor = executorFor(table1)) {
            final Throwable boom = new Throwable("region coprocessor failed");
            doAnswer(inv -> {
                throw boom;
            }).when(table1).coprocessorService(eq(Service.class), any(byte[].class), any(byte[].class), eq(callable), eq(callback));
            assertSame(boom, assertThrows(RuntimeException.class, () -> executor.coprocessorService("coproc-tbl", Service.class, "s", "e", callable, callback))
                    .getCause());

            final RuntimeException rt = new IllegalStateException("region call blew up");
            doAnswer(inv -> {
                throw rt;
            }).when(table1).coprocessorService(eq(Service.class), any(byte[].class), any(byte[].class), eq(callable), eq(callback));
            assertSame(rt,
                    assertThrows(IllegalStateException.class, () -> executor.coprocessorService("coproc-tbl", Service.class, "s", "e", callable, callback)));
            verify(table1, times(2)).close();
        }

        final Table table2 = mock(Table.class);
        try (HBaseExecutor executor = executorFor(table2)) {
            final Throwable boom = new Throwable("batch coprocessor failed");
            doAnswer(inv -> {
                throw boom;
            }).when(table2).batchCoprocessorService(eq(method), eq(request), any(byte[].class), any(byte[].class), eq(response));
            assertSame(boom,
                    assertThrows(RuntimeException.class, () -> executor.batchCoprocessorService("coproc-tbl", method, request, "s", "e", response)).getCause());

            final RuntimeException rt = new IllegalStateException("batch call blew up");
            doAnswer(inv -> {
                throw rt;
            }).when(table2).batchCoprocessorService(eq(method), eq(request), any(byte[].class), any(byte[].class), eq(response));
            assertSame(rt,
                    assertThrows(IllegalStateException.class, () -> executor.batchCoprocessorService("coproc-tbl", method, request, "s", "e", response)));
            verify(table2, times(2)).close();
        }

        final Table table3 = mock(Table.class);
        try (HBaseExecutor executor = executorFor(table3)) {
            final Throwable boom = new Throwable("batch callback coprocessor failed");
            doAnswer(inv -> {
                throw boom;
            }).when(table3).batchCoprocessorService(eq(method), eq(request), any(byte[].class), any(byte[].class), eq(response), eq(msgCallback));
            assertSame(boom,
                    assertThrows(RuntimeException.class, () -> executor.batchCoprocessorService("coproc-tbl", method, request, "s", "e", response, msgCallback))
                            .getCause());

            final RuntimeException rt = new IllegalStateException("batch callback blew up");
            doAnswer(inv -> {
                throw rt;
            }).when(table3).batchCoprocessorService(eq(method), eq(request), any(byte[].class), any(byte[].class), eq(response), eq(msgCallback));
            assertSame(rt, assertThrows(IllegalStateException.class,
                    () -> executor.batchCoprocessorService("coproc-tbl", method, request, "s", "e", response, msgCallback)));
            verify(table3, times(2)).close();
        }
    }

    // --- Async submission vs task failures ---

    @Test
    void submissionFailuresAreSynchronousButTaskFailuresBelongToFuture() throws Exception {
        final HBaseExecutor sync = mock(HBaseExecutor.class);
        final Get get = new Get(Bytes.toBytes("row"));
        final AsyncExecutor stopped = new AsyncExecutor(Runnable::run);
        stopped.shutdown();

        assertThrows(IllegalStateException.class, () -> new AsyncHBaseExecutor(sync, stopped).get("table", get));

        final AsyncExecutor rejecting = new AsyncExecutor(task -> {
            throw new RejectedExecutionException("full");
        });
        try {
            assertThrows(RejectedExecutionException.class, () -> new AsyncHBaseExecutor(sync, rejecting).get("table", get));
            verifyNoInteractions(sync);
        } finally {
            rejecting.shutdown();
        }

        final AsyncExecutor inline = new AsyncExecutor(Runnable::run);
        final UncheckedIOException failure = new UncheckedIOException(new IOException("read failed"));
        when(sync.get("table", get)).thenThrow(failure);
        try {
            final var result = assertDoesNotThrow(() -> new AsyncHBaseExecutor(sync, inline).get("table", get));
            assertSame(failure, assertThrows(ExecutionException.class, result::get).getCause());
        } finally {
            inline.shutdown();
        }
    }

    // --- Any* builder validation & empty-family cleanup contracts ---

    @Test
    void constructorsExposeDelegatesDistinctValidationFailures() {
        assertThrows(NegativeArraySizeException.class, () -> AnyGet.of("row", 0, -1));
        assertThrows(NegativeArraySizeException.class, () -> AnyPut.of("row", 0, -1));
        assertThrows(NegativeArraySizeException.class, () -> AnyAppend.of("row", 0, -1));
        assertThrows(NegativeArraySizeException.class, () -> AnyIncrement.of("row", 0, -1));
        assertThrows(NegativeArraySizeException.class, () -> AnyDelete.of("row", 0, -1));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of(new byte[32768]));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().withStartRow(new byte[32768]));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of("row").setTimestamp(Long.MAX_VALUE));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().setTimestamp(Long.MAX_VALUE));
    }

    @Test
    void slicedGetFromByteBufferRejectsBadLengthAndRange() {
        final ByteBuffer buf = ByteBuffer.wrap(Bytes.toBytes("abcdef"));

        assertThrows(IllegalArgumentException.class, () -> AnyGet.of(buf, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of(ByteBuffer.allocate(HConstants.MAX_ROW_LENGTH + 1), 0, HConstants.MAX_ROW_LENGTH + 1));
        assertThrows(NegativeArraySizeException.class, () -> AnyGet.of(buf, 0, -1));
        assertThrows(ArrayIndexOutOfBoundsException.class, () -> AnyGet.of(buf, 4, 3));
        assertThrows(ArrayIndexOutOfBoundsException.class, () -> AnyGet.of(buf, -1, 2));
        assertThrows(ArrayIndexOutOfBoundsException.class, () -> AnyGet.of(buf, 7, 1));

        buf.position(3);
        assertThrows(ArrayIndexOutOfBoundsException.class, () -> AnyGet.of(buf, 1, 3));
        assertEquals(3, buf.position());
    }

    @Test
    void familyMapFactoriesRejectRowLongerThanMaxRowLength() {
        final byte[] tooLong = new byte[HConstants.MAX_ROW_LENGTH + 1];
        Arrays.fill(tooLong, (byte) 'r');
        final byte[] longest = Arrays.copyOf(tooLong, HConstants.MAX_ROW_LENGTH);

        final IllegalArgumentException deleteEx = assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(tooLong, 1L, newFamilyMap()));
        assertEquals("Row length 32768 is > 32767", deleteEx.getMessage());
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(Optional.of(tooLong), 1L, newFamilyMap()));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(tooLong, 1L, newFamilyMap()));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(tooLong, 1L, newFamilyMap()));

        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(tooLong));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(tooLong));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(tooLong));

        assertEquals(HConstants.MAX_ROW_LENGTH, AnyDelete.of(longest, 1L, newFamilyMap()).getRow().length);
        assertEquals(HConstants.MAX_ROW_LENGTH, AnyIncrement.of(longest, 1L, newFamilyMap()).getRow().length);
        assertEquals(HConstants.MAX_ROW_LENGTH, AnyAppend.of(longest, 1L, newFamilyMap()).getRow().length);
        assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(new byte[0], 1L, newFamilyMap()));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((byte[]) null, 1L, newFamilyMap()));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(Bytes.toBytes("r"), 1L, null));
    }

    @Test
    void invalidFamilyMapKeysAreRejectedBeforeReplacingExistingState() {
        final byte[] row = Bytes.toBytes("row");
        final AnyScan scan = AnyScan.create().addFamily("saved");
        for (final byte[] family : new byte[][] { null, new byte[0], new byte[128] }) {
            final TreeMap<byte[], List<Cell>> cells = new TreeMap<>(Bytes.BYTES_COMPARATOR);
            cells.put(family, List.of());
            assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(row, 0, cells));
            assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(row, 0, cells));
            assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(row, 0, cells));
            assertEquals(1, cells.size());

            final var invalid = Collections.<byte[], NavigableSet<byte[]>> singletonMap(family, null);
            assertThrows(IllegalArgumentException.class, () -> scan.setFamilyMap(invalid));
            assertTrue(scan.getFamilyMap().containsKey(Bytes.toBytes("saved")));
        }
    }

    @Test
    void cellRowMismatchPrecedesFamilyValidation() {
        final KeyValue wrongRow = new KeyValue(Bytes.toBytes("other"), new byte[0], new byte[0], new byte[0]);
        assertThrows(IOException.class, () -> AnyPut.of("row").add(wrongRow));
        assertThrows(IOException.class, () -> AnyDelete.of("row").add(wrongRow));
        assertThrows(IOException.class, () -> AnyIncrement.of("row").add(wrongRow));

        final KeyValue emptyFamily = new KeyValue(Bytes.toBytes("row"), new byte[0], new byte[0], new byte[0]);
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of("row").add(emptyFamily));
    }

    @Test
    void invalidFamiliesAreRejectedAndNullQualifierOrValueIsAccepted() {
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of("row").addFamily((byte[]) null));
        assertThrows(IllegalArgumentException.class, () -> AnyScan.create().addColumn((byte[]) null, null));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of("row").addColumn(null, (ByteBuffer) null, 0, null));
        assertDoesNotThrow(() -> AnyPut.of("row").addColumn(Bytes.toBytes("cf"), (ByteBuffer) null, 0, null));
        assertDoesNotThrow(() -> HBaseExecutor.toEntity(Result.EMPTY_RESULT, String.class));
    }

    @Test
    void explicitColumnTimestampOverridesByteBufferPutDefault() {
        final AnyPut put = AnyPut.of(ByteBuffer.wrap(Bytes.toBytes("row")), 10L)
                .addColumn("family", "default", "value")
                .addColumn("family", "explicit", 20L, "value");

        assertEquals(10L, put.getTimestamp());
        assertEquals(10L, put.get("family", "default").get(0).getTimestamp());
        assertEquals(20L, put.get("family", "explicit").get(0).getTimestamp());
    }

    @Test
    void failedMutationAddersRemoveOnlyNewlyAddedEmptyFamilyEntries() {
        final String longFamily = "f".repeat(128);
        final byte[] longFamilyBytes = Bytes.toBytes(longFamily);
        final byte[] q = Bytes.toBytes("q");

        // AnyPut: empty map rejected, negative timestamp & long family leave no empty entry
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(Collections.emptyMap()));

        final AnyPut freshPut = AnyPut.of("row1");
        assertThrows(IllegalArgumentException.class, () -> freshPut.addColumn("cf1", "q1", -5L, "v1"));
        assertFalse(freshPut.getFamilyCellMap().containsKey(Bytes.toBytes("cf1")));

        final AnyPut longFamilyPut = AnyPut.of("row1");
        assertThrows(IllegalArgumentException.class, () -> longFamilyPut.addColumn(longFamily, "q1", 5L, "v1"));
        assertFalse(longFamilyPut.getFamilyCellMap().containsKey(longFamilyBytes));
        assertTrue(longFamilyPut.isEmpty());
        assertEquals(0, longFamilyPut.numFamilies());

        final AnyPut populatedPut = AnyPut.of("row1").addColumn("cf1", "q0", 10L, "v0");
        assertThrows(IllegalArgumentException.class, () -> populatedPut.addColumn("cf1", "q1", -5L, "v1"));
        assertEquals(1, populatedPut.getFamilyCellMap().get(Bytes.toBytes("cf1")).size());
        assertThrows(IllegalArgumentException.class, () -> populatedPut.addColumn(longFamily, "q1", 5L, "v1"));
        assertThrows(IllegalArgumentException.class, () -> populatedPut.addColumn("f".repeat(200), "q", "v"));
        assertEquals(1, populatedPut.numFamilies());
        assertTrue(populatedPut.val().getFamilyCellMap().containsKey(Bytes.toBytes("cf1")));

        // AnyDelete: String and byte[] overloads leave no empty family
        final AnyDelete longFamilyDel = AnyDelete.of("row1");
        assertThrows(IllegalArgumentException.class, () -> longFamilyDel.addColumn(longFamily, "q1", 5L));
        assertThrows(IllegalArgumentException.class, () -> longFamilyDel.addColumns(longFamily, "q1", 5L));
        assertThrows(IllegalArgumentException.class, () -> longFamilyDel.addFamily(longFamily, 5L));
        assertThrows(IllegalArgumentException.class, () -> longFamilyDel.addFamily(longFamily));
        assertThrows(IllegalArgumentException.class, () -> longFamilyDel.addFamilyVersion(longFamilyBytes, 5L));
        assertThrows(IllegalArgumentException.class, () -> longFamilyDel.addColumn(longFamilyBytes, q));
        assertThrows(IllegalArgumentException.class, () -> longFamilyDel.addColumns(longFamilyBytes, q));
        assertFalse(longFamilyDel.getFamilyCellMap().containsKey(longFamilyBytes));
        assertTrue(longFamilyDel.isEmpty());
        assertEquals(0, longFamilyDel.numFamilies());
        assertEquals(0, longFamilyDel.size());

        final AnyDelete del = AnyDelete.of("row1");
        assertThrows(IllegalArgumentException.class, () -> del.addColumn("cf1", "q1", -10L));
        assertFalse(del.getFamilyCellMap().containsKey(Bytes.toBytes("cf1")));
        assertThrows(IllegalArgumentException.class, () -> del.addColumns("cf2", "q1", -10L));
        assertFalse(del.getFamilyCellMap().containsKey(Bytes.toBytes("cf2")));
        assertThrows(IllegalArgumentException.class, () -> del.addFamily("cf3", -10L));
        assertFalse(del.getFamilyCellMap().containsKey(Bytes.toBytes("cf3")));

        del.addColumn("cf1", "q0", 5L);
        assertThrows(IllegalArgumentException.class, () -> del.addColumn("cf1", "q1", -10L));
        assertThrows(IllegalArgumentException.class, () -> del.addColumns(longFamilyBytes, q));
        assertThrows(IllegalArgumentException.class, () -> del.addColumns("f".repeat(200), "q", 1L));
        assertEquals(1, del.numFamilies());
        assertEquals(1, del.getFamilyCellMap().get(Bytes.toBytes("cf1")).size());
        assertTrue(del.has("cf1", "q0"));

        // AnyIncrement
        final AnyIncrement longFamilyInc = AnyIncrement.of("row1");
        assertThrows(IllegalArgumentException.class, () -> longFamilyInc.addColumn(longFamily, "counter", 1L));
        assertFalse(longFamilyInc.getFamilyCellMap().containsKey(longFamilyBytes));
        assertEquals(0, longFamilyInc.numFamilies());

        final AnyIncrement populatedInc = AnyIncrement.of("row").addColumn("ok", "q", 1L);
        assertThrows(IllegalArgumentException.class, () -> populatedInc.addColumn("f".repeat(200), "q", 2L));
        assertEquals(1, populatedInc.val().getFamilyCellMap().size());
        assertTrue(populatedInc.val().getFamilyCellMap().containsKey(Bytes.toBytes("ok")));

        populatedInc.setTimeRange(0L, 100L);
        assertEquals(0L, populatedInc.getTimeRange().getMin());
        assertEquals(100L, populatedInc.getTimeRange().getMax());
    }

    @Test
    @SuppressWarnings("deprecation")
    void inheritedAndConditionalNullContractsAndFilterErrorsRemainIntact() {
        assertThrows(NullPointerException.class, () -> AnyGet.of("row").compareTo(null));
        assertThrows(NullPointerException.class, () -> AnyPut.of("row").compareTo(null));
        assertThrows(NullPointerException.class, () -> AnyRowMutations.of("row").compareTo(null));

        final AnyPut put = AnyPut.of("row").addColumn("family", "qualifier", "value");
        assertFalse(put.has("missing", "qualifier", (Object) null));
        assertFalse(put.has("family", "missing", (Object) null));
        assertFalse(put.has("family", "qualifier", (Object) null));

        final AnyGet get = AnyGet.of("row1").addFamily("cf").setColumnFamilyTimeRange("cf", 0L, 10L);
        assertTrue(get.toString().contains("row1"));
        get.getColumnFamilyTimeRange().put(Bytes.toBytes("cf2"), null);
        assertThrows(NullPointerException.class, get::toString);

        final AnyScan scan = AnyScan.create().setFilter(new FilterBase() {
            @Override
            public boolean hasFilterRow() {
                return true;
            }
        });
        assertThrows(IncompatibleFilterException.class, () -> scan.setBatch(1));
    }

    // --- Helpers & Fixtures ---

    private static NavigableMap<byte[], List<Cell>> newFamilyMap() {
        return new TreeMap<>(Bytes.BYTES_COMPARATOR);
    }

    public static final class OpaqueKeyEntity {
        @Id
        private Object id;

        public Object getId() {
            return id;
        }

        public void setId(final Object id) {
            this.id = id;
        }
    }

    public static final class VersionedKeyEntity {
        @Id
        private HBaseColumn<String> id;

        public HBaseColumn<String> getId() {
            return id;
        }

        public void setId(final HBaseColumn<String> id) {
            this.id = id;
        }
    }

    public static final class EntityWithoutId {
        private String value;

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    @Entity
    @SuppressWarnings("serial")
    public static class EntityAnnotatedMap extends HashMap<String, Object> {
    }

    @Entity
    @com.landawn.abacus.annotation.Table("mapped_map")
    @SuppressWarnings("serial")
    public static class EntityTableAnnotatedMap extends HashMap<String, Object> {
    }
}
