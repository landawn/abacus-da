/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Box;

/**
 * Fix round 2026-12-16c: HBase conversion of a flattened nested bean with an open bounded position ({@code Box<List<Long>, ?>}
 * of {@code Box<A, B extends A>}) reads both positions as the supplied {@code List<Long>}; the class's BeanInfo, used for any
 * wildcard, typed both Object.
 */
class HBaseBoundedBeanFix1216cTest {

    @Test
    void cellsConvertTheOpenBoundedPositionToTheSuppliedArgument() {
        final byte[] row = Bytes.toBytes("r1");
        final List<Cell> cells = new ArrayList<>(List.of(new KeyValue(row, Bytes.toBytes("box"), Bytes.toBytes("key"), Bytes.toBytes("[\"11\"]")),
                new KeyValue(row, Bytes.toBytes("box"), Bytes.toBytes("value"), Bytes.toBytes("[\"12\"]"))));
        cells.sort(CellComparator.getInstance());

        assertLongLists(HBaseExecutor.toEntity(Result.create(cells), Holder.class).getBox());
    }

    @Test
    void writtenBoxRoundTrips() {
        final Holder holder = new Holder();
        holder.setId("r1");
        final Box<List<Long>, List<Long>> box = new Box<>();
        box.key = List.of(11L);
        box.value = List.of(12L);
        holder.setBox(box);

        final List<Cell> cells = new ArrayList<>();
        AnyPut.create(holder).val().getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());

        // The stored text is the same as the class's BeanInfo wrote it before the fix.
        assertEquals(List.of("[11]", "[12]"), cells.stream().map(cell -> Bytes.toString(CellUtil.cloneValue(cell))).toList());
        assertLongLists(HBaseExecutor.toEntity(Result.create(cells), Holder.class).getBox());
    }

    private static void assertLongLists(final Box<?, ?> box) {
        assertAll(() -> assertEquals(List.of(11L), box.key), () -> assertEquals(List.of(12L), box.value));
    }

    /** An HBase entity needs an accessible row key property. */
    public static class Holder {
        private String id;
        private Box<List<Long>, ?> box;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Box<List<Long>, ?> getBox() {
            return box;
        }

        public void setBox(final Box<List<Long>, ?> box) {
            this.box = box;
        }
    }
}
