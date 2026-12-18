/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.util.HBaseColumn;

/**
 * 2026-12-16b review of {@link HBaseExecutor}: pins the single-value {@link HBaseColumn} target behavior that the
 * {@code toEntity} Javadoc now documents (it reads the {@code "version:value"} text that the untyped
 * {@code AnyPut.addColumn} writes, not the cell timestamp the way an entity property does).
 */
public class HBaseExecutorDeepReview1216bTest extends TestBase {

    private static Cell cell(final String value, final long ts) {
        return new KeyValue(Bytes.toBytes("r1"), Bytes.toBytes("f"), Bytes.toBytes("q"), ts, Bytes.toBytes(value));
    }

    @Test
    public void testScalarHBaseColumnTarget_readsVersionValueTextWrittenByUntypedAddColumn() {
        final Put put = AnyPut.of("r1").addColumn("f", "q", HBaseColumn.valueOf("abc", 5L)).val();
        final Cell written = put.get(Bytes.toBytes("f"), Bytes.toBytes("q")).get(0);

        assertEquals("5:abc", Bytes.toString(written.getValueArray(), written.getValueOffset(), written.getValueLength()));

        final HBaseColumn<?> read = HBaseExecutor.toEntity(Result.create(new Cell[] { written }), HBaseColumn.class);

        assertEquals("abc", read.value());
        assertEquals(5L, read.version());
    }

    @Test
    public void testScalarHBaseColumnTarget_ignoresCellTimestamp() {
        final HBaseColumn<?> read = HBaseExecutor.toEntity(Result.create(new Cell[] { cell("7:abc", 99L) }), HBaseColumn.class);

        assertEquals("abc", read.value());
        assertEquals(7L, read.version());
    }

    @Test
    public void testScalarHBaseColumnTarget_bareValueCellIsRejected() {
        final Result result = Result.create(new Cell[] { cell("abc", 5L) });

        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(result, HBaseColumn.class));
    }

    // The two other cases the Javadoc lists: a zero-length cell reads as null, and bare text that matches the
    // "<version>:<value>" form is taken as versioned data whatever the cell timestamp is.
    @Test
    public void testScalarHBaseColumnTarget_emptyCellIsNullAndVersionLikeBareTextIsVersioned() {
        assertEquals(null, HBaseExecutor.toEntity(Result.create(new Cell[] { cell("", 5L) }), HBaseColumn.class));

        final HBaseColumn<?> read = HBaseExecutor.toEntity(Result.create(new Cell[] { cell("7:abc", 5L) }), HBaseColumn.class);
        assertEquals(7L, read.version());
        assertEquals("abc", read.value());
    }
}
