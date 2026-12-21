/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Box;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.HBaseColumn;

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

    @Test
    void rawBoundedSuperclassRecoversRowKeyBoundAndRejectsHBaseColumnRowKey() {
        final byte[] row = Bytes.toBytes("42");
        final Result result = Result.create(List.of(new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("label"), Bytes.toBytes("ok"))));

        final RawLongKeyChild entity = HBaseExecutor.toEntity(result, RawLongKeyChild.class);
        assertInstanceOf(Long.class, entity.getId());
        assertEquals(42L, entity.getId());
        assertEquals("ok", entity.getLabel());

        // Raw subclass whose bounded generic superclass constrains @Id to HBaseColumn must be rejected.
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.toEntity(result, RawVersionedKeyChild.class));
        assertThrows(IllegalArgumentException.class, () -> HBaseExecutor.getRowKeySetMethod(RawVersionedKeyChild.class));
    }

    @Test
    void nestedEmptyWrappersOverAbstractNumberAreNotSkippedAndRoundTrip() {
        final NestedNumberWrapperEntity source = new NestedNumberWrapperEntity();
        source.setId("r-num");
        source.setOptNum(Optional.of(Optional.empty()));
        source.setHolderNum(com.landawn.abacus.util.Holder.of(com.landawn.abacus.util.Holder.of(null)));

        final AnyPut put = AnyPut.create(source);
        assertTrue(put.has("cf", "optNum"), "Optional.of(Optional.empty()) on Optional<Optional<Number>> must be written");
        assertTrue(put.has("cf", "holderNum"), "Holder.of(Holder.of(null)) on Holder<Holder<Number>> must be written");

        final List<Cell> cells = new ArrayList<>();
        put.val().getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());

        final NestedNumberWrapperEntity restored = HBaseExecutor.toEntity(Result.create(cells), NestedNumberWrapperEntity.class);
        assertEquals(Optional.of(Optional.empty()), restored.getOptNum());
        assertEquals(com.landawn.abacus.util.Holder.of(com.landawn.abacus.util.Holder.of(null)), restored.getHolderNum());
    }

    public static class BoundedLongKeyBase<K extends Long> {
        @Id
        private K id;

        public K getId() {
            return id;
        }

        public void setId(final K id) {
            this.id = id;
        }
    }

    @SuppressWarnings("rawtypes")
    @ColumnFamily("cf")
    public static class RawLongKeyChild extends BoundedLongKeyBase {
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class BoundedVersionedKeyBase<K extends HBaseColumn<String>> {
        @Id
        private K id;

        public K getId() {
            return id;
        }

        public void setId(final K id) {
            this.id = id;
        }
    }

    @SuppressWarnings("rawtypes")
    @ColumnFamily("cf")
    public static class RawVersionedKeyChild extends BoundedVersionedKeyBase {
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    @ColumnFamily("cf")
    public static class NestedNumberWrapperEntity {
        @Id
        private String id;
        private Optional<Optional<Number>> optNum;
        private com.landawn.abacus.util.Holder<com.landawn.abacus.util.Holder<Number>> holderNum;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Optional<Optional<Number>> getOptNum() {
            return optNum;
        }

        public void setOptNum(final Optional<Optional<Number>> optNum) {
            this.optNum = optNum;
        }

        public com.landawn.abacus.util.Holder<com.landawn.abacus.util.Holder<Number>> getHolderNum() {
            return holderNum;
        }

        public void setHolderNum(final com.landawn.abacus.util.Holder<com.landawn.abacus.util.Holder<Number>> holderNum) {
            this.holderNum = holderNum;
        }
    }
}
