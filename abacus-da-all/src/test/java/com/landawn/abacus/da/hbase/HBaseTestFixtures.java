/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellScanner;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.type.AbstractType;
import com.landawn.abacus.util.HBaseColumn;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Shared fixture beans and cell/mock helpers for HBase unit tests.
 */
final class HBaseTestFixtures {

    private HBaseTestFixtures() {
    }

    /** A property codec whose text differs from the plain text of the value: {@code 255} is {@code "ff"}. */
    public static class HexLongType extends AbstractType<Long> {
        public HexLongType() {
            this("HBaseTestHexLong");
        }

        HexLongType(final String name) {
            super(name);
        }

        @Override
        public Class<Long> javaType() {
            return Long.class;
        }

        @Override
        public String stringOf(final Long value) {
            return value == null ? null : Long.toHexString(value);
        }

        @Override
        public Long valueOf(final String text) {
            return text == null || text.isEmpty() ? null : Long.valueOf(text, 16);
        }
    }

    static HBaseExecutor executorFor(final Table table) throws IOException {
        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        when(connection.getTable(any(TableName.class))).thenReturn(table);
        return new HBaseExecutor(connection);
    }

    static HBaseExecutor executorFor(final String tableName, final Table table) throws IOException {
        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        when(connection.getTable(TableName.valueOf(tableName))).thenReturn(table);
        return new HBaseExecutor(connection);
    }

    static Cell cell(final String row, final String family, final String qualifier, final Object value) {
        return new KeyValue(Bytes.toBytes(row), Bytes.toBytes(family), Bytes.toBytes(qualifier), Bytes.toBytes(String.valueOf(value)));
    }

    static Cell versionedCell(final String row, final String family, final String qualifier, final long timestamp, final Object value) {
        return new KeyValue(Bytes.toBytes(row), Bytes.toBytes(family), Bytes.toBytes(qualifier), timestamp, Bytes.toBytes(String.valueOf(value)));
    }

    static Result oneCell(final String row, final String family, final String qualifier, final Object value) {
        return Result.create(List.of(cell(row, family, qualifier, value)));
    }

    static Result resultOf(final Cell... cells) {
        return Result.create(Arrays.asList(cells));
    }

    static Result toResult(final Put put) {
        final List<Cell> cells = new ArrayList<>();
        put.getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());
        return Result.create(cells);
    }

    static Result resultWithExhaustedScanner() throws IOException {
        final Result result = mock(Result.class);
        final CellScanner scanner = mock(CellScanner.class);
        when(result.isEmpty()).thenReturn(false);
        when(result.cellScanner()).thenReturn(scanner);
        when(scanner.advance()).thenReturn(false);
        return result;
    }

    static Result resultWhoseScannerFails(final IOException failure) throws IOException {
        final Result result = mock(Result.class);
        final CellScanner scanner = mock(CellScanner.class);
        when(result.isEmpty()).thenReturn(false);
        when(result.cellScanner()).thenReturn(scanner);
        when(scanner.advance()).thenThrow(failure);
        return result;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @com.landawn.abacus.annotation.Table("profiles")
    @ColumnFamily("p")
    public static class Profile {
        @Id
        private String profileId;
        private String displayName;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class VersionedNested {
        private String firstName;
        private HBaseColumn<String> single;
        private List<HBaseColumn<Double>> history;
        private Map<Long, HBaseColumn<String>> byVersion;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @ColumnFamily("cf")
    public static class VersionedEntity {
        @Id
        private long id;
        private String scalar;
        private HBaseColumn<String> single;
        private List<HBaseColumn<Double>> history;
        private Map<Long, HBaseColumn<String>> byVersion;
        @ColumnFamily("nf")
        private VersionedNested nested;
    }
}
