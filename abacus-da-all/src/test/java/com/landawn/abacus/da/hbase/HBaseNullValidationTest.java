/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */
package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Service;
import com.google.protobuf.StringValue;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.util.NamingPolicy;

public class HBaseNullValidationTest extends TestBase {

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

            final var invalid = java.util.Collections.<byte[], java.util.NavigableSet<byte[]>> singletonMap(family, null);
            assertThrows(IllegalArgumentException.class, () -> scan.setFamilyMap(invalid));
            assertTrue(scan.getFamilyMap().containsKey(Bytes.toBytes("saved")));
        }
    }

    @Test
    void invalidCounterOrScanArgumentsFailBeforeTableAcquisition() throws IOException {
        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        try (var executor = new HBaseExecutor(connection)) {
            for (final Object row : new Object[] { null, java.util.Optional.empty(), "", new byte[32768] }) {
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
    void requiredConversionArgumentsUseArgumentValidationInSignatureOrder() {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toValue(null, String.class)).getMessage().contains("result"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toValue(null, null)).getMessage().contains("result"));
        assertTrue(
                assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList((List<Result>) null, String.class)).getMessage().contains("results"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList((List<Result>) null, null)).getMessage().contains("results"));
    }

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
    void cellDecodersRejectNullCellsBeforeReadingTheirArrays() {
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getRowKeyString(null));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getFamilyString(null));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getQualifierString(null));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getValueString(null));
    }

    @Test
    void scannerIsRequiredOnlyWhenTheWindowReadsRows() {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList((ResultScanner) null, String.class)).getMessage()
                .contains("resultScanner"));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(null, 0, 1, String.class));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(null, 1, 0, String.class));
        assertTrue(HBaseExecutor.toList(null, 0, 0, String.class).isEmpty());
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(null, 0, 0, null)).getMessage().contains("targetType"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(null, -1, 0, String.class)).getMessage().contains("Offset"));
    }

    @Test
    void scannerClosesWithoutReadingWhenTargetValidationFails() throws IOException {
        final ResultScanner scanner = mock(ResultScanner.class);

        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toList(scanner, (Class<String>) null));

        verify(scanner, never()).next();
        verify(scanner).close();
    }

    @Test
    @SuppressWarnings("deprecation")
    void inheritedAndConditionalNullContractsRemainIntact() {
        assertThrows(NullPointerException.class, () -> AnyGet.of("row").compareTo(null));
        assertThrows(NullPointerException.class, () -> AnyPut.of("row").compareTo(null));
        assertThrows(NullPointerException.class, () -> AnyRowMutations.of("row").compareTo(null));

        final AnyPut put = AnyPut.of("row").addColumn("family", "qualifier", "value");
        assertFalse(put.has("missing", "qualifier", (Object) null));
        assertFalse(put.has("family", "missing", (Object) null));
        assertFalse(put.has("family", "qualifier", (Object) null));
    }

    @Test
    void nullDurabilityAndNullCoprocessorArgumentsFailEagerlyBeforeTableOrAsyncSubmission() throws IOException {
        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        final Descriptors.MethodDescriptor method = mock(Descriptors.MethodDescriptor.class);
        final StringValue request = StringValue.of("req");
        final StringValue response = StringValue.of("resp");
        final org.apache.hadoop.hbase.client.coprocessor.Batch.Call<Service, String> call = s -> "ok";
        final org.apache.hadoop.hbase.client.coprocessor.Batch.Callback<String> callback = (r, row, v) -> {
        };
        final org.apache.hadoop.hbase.client.coprocessor.Batch.Callback<StringValue> msgCallback = (r, row, v) -> {
        };

        try (var executor = new HBaseExecutor(connection)) {
            final var mapper = executor.mapper(HBaseMapperTest.Profile.class, "t", NamingPolicy.CAMEL_CASE);
            final AsyncHBaseExecutor async = executor.async();

            // Null Durability rejected eagerly on HBaseExecutor, HBaseMapper, and AsyncHBaseExecutor.
            assertThrows(IllegalArgumentException.class, () -> executor.incrementColumnValue("t", "k", "cf", "q", 1L, null));
            assertThrows(IllegalArgumentException.class, () -> executor.incrementColumnValue("t", "k", Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, null));
            assertThrows(IllegalArgumentException.class, () -> mapper.incrementColumnValue("k", "cf", "q", 1L, null));
            assertThrows(IllegalArgumentException.class, () -> mapper.incrementColumnValue("k", Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, null));
            assertThrows(IllegalArgumentException.class, () -> async.incrementColumnValue("t", "k", "cf", "q", 1L, null));
            assertThrows(IllegalArgumentException.class, () -> async.incrementColumnValue("t", "k", Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, null));

            // Null service / methodDescriptor / request / responsePrototype rejected eagerly (and without checked throws Exception).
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
}
