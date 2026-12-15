/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.function.Supplier;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.hbase.HBaseExecutor.HBaseMapper;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u;

import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Regression tests for the two collisions of value-wrapped {@code byte[]} values: a wrapped empty row key was the row
 * {@code "[]"} (the row of a key holding the two bytes {@code "[]"}), and a wrapped array whose bytes are themselves the
 * legacy text of an array read back decoded (a wrapped empty array and a wrapped {@code "[]"} shared a cell).
 */
class HBaseExecutorFix20261121Test extends TestBase {

    private static final byte[] EMPTY = {};
    private static final byte[] BRACKETS = { '[', ']' };
    private static final byte[] TEXT_1_2 = Bytes.toBytes("[1, 2]");
    private static final byte[] TEXT_OF_BRACKETS = Bytes.toBytes("[91, 93]");
    private static final byte[] ORDINARY = { (byte) 0xFE, 0x00, 0x41 };
    private static final byte[] ONE_TWO = { 1, 2 };

    // value -> the cell a wrapper-of-byte[] property writes for it
    private static Map<byte[], byte[]> expectedCells() {
        final Map<byte[], byte[]> cells = new LinkedHashMap<>();
        cells.put(EMPTY, Bytes.toBytes("[]"));
        cells.put(BRACKETS, Bytes.toBytes("[91, 93]"));
        cells.put(TEXT_1_2, Bytes.toBytes("[91, 49, 44, 32, 50, 93]"));
        cells.put(TEXT_OF_BRACKETS, Bytes.toBytes("[91, 57, 49, 44, 32, 57, 51, 93]"));
        cells.put(ORDINARY, ORDINARY);
        cells.put(ONE_TWO, ONE_TWO);
        cells.put(Bytes.toBytes("[1,2]"), Bytes.toBytes("[1,2]")); // not canonical legacy text: raw
        cells.put(new byte[] { '[' }, new byte[] { '[' });
        return cells;
    }

    @Data
    @NoArgsConstructor
    public static class FxBinKey {
        @Id
        private Optional<byte[]> id;

        @ColumnFamily("f")
        private Optional<byte[]> payload;
    }

    @Data
    @NoArgsConstructor
    public static class FxNestedBinKey {
        @Id
        private Holder<u.Optional<byte[]>> id;

        @ColumnFamily("f")
        private String name;
    }

    @Data
    @NoArgsConstructor
    public static class FxBufferKey {
        @Id
        private Optional<ByteBuffer> id;

        @ColumnFamily("f")
        private String name;
    }

    @Data
    @NoArgsConstructor
    public static class FxInner {
        private Optional<byte[]> payload;
        private HBaseColumn<Holder<byte[]>> version;
        private byte[] bare;
    }

    @Data
    @NoArgsConstructor
    public static class FxBox<T> {
        private T value;
    }

    @Data
    @NoArgsConstructor
    public static class FxCells {
        @Id
        private String id;

        @ColumnFamily("f")
        private Optional<byte[]> opt;

        @ColumnFamily("f")
        private u.Optional<byte[]> uopt;

        @ColumnFamily("f")
        private u.Nullable<byte[]> nullable;

        @ColumnFamily("f")
        private Holder<byte[]> holder;

        @ColumnFamily("f")
        private Optional<Holder<u.Optional<byte[]>>> nested;

        @ColumnFamily("f")
        private HBaseColumn<Holder<byte[]>> single;

        @ColumnFamily("f")
        private List<HBaseColumn<Optional<byte[]>>> list;

        @ColumnFamily("f")
        private Map<Long, HBaseColumn<u.Nullable<byte[]>>> map;

        @ColumnFamily("f")
        private byte[] bare;

        @ColumnFamily("f")
        private ByteBuffer buffer;

        @ColumnFamily("f")
        private Optional<ByteBuffer> optBuffer;

        @ColumnFamily("f")
        private HBaseColumn<byte[]> bareVersion;

        @ColumnFamily("f")
        private Optional<Object> optObject;

        @ColumnFamily("f")
        private Object object;

        @ColumnFamily("n")
        private FxInner inner;

        @ColumnFamily("g")
        private FxBox<Optional<byte[]>> box;
    }

    private static final List<String> ESCAPED = List.of("f:opt", "f:uopt", "f:nullable", "f:holder", "f:nested", "f:single", "f:list", "f:map", "n:payload",
            "n:version", "g:value");
    private static final List<String> RAW = List.of("f:bare", "f:buffer", "f:optBuffer", "f:bareVersion", "f:optObject", "f:object", "n:bare");

    private static FxCells entityOf(final byte[] v) {
        final FxCells e = new FxCells();
        e.setId("r");
        e.setOpt(Optional.of(v.clone()));
        e.setUopt(u.Optional.of(v.clone()));
        e.setNullable(u.Nullable.of(v.clone()));
        e.setHolder(Holder.of(v.clone()));
        e.setNested(Optional.of(Holder.of(u.Optional.of(v.clone()))));
        e.setSingle(HBaseColumn.valueOf(Holder.of(v.clone()), 5L));
        e.setList(List.of(HBaseColumn.valueOf(Optional.of(v.clone()), 6L)));
        final Map<Long, HBaseColumn<u.Nullable<byte[]>>> map = new HashMap<>();
        map.put(7L, HBaseColumn.valueOf(u.Nullable.of(v.clone()), 7L));
        e.setMap(map);
        e.setBare(v.clone());
        e.setBuffer(ByteBuffer.wrap(v.clone()));
        e.setOptBuffer(Optional.of(ByteBuffer.wrap(v.clone())));
        e.setBareVersion(HBaseColumn.valueOf(v.clone(), 8L));
        e.setOptObject(Optional.of(v.clone()));
        e.setObject(Holder.of(v.clone()));

        final FxInner inner = new FxInner();
        inner.setPayload(Optional.of(v.clone()));
        inner.setVersion(HBaseColumn.valueOf(Holder.of(v.clone()), 9L));
        inner.setBare(v.clone());
        e.setInner(inner);

        final FxBox<Optional<byte[]>> box = new FxBox<>();
        box.setValue(Optional.of(v.clone()));
        e.setBox(box);

        return e;
    }

    private static List<Cell> cellsOf(final Object entity) {
        final List<Cell> cells = new ArrayList<>();
        AnyPut.create(entity).val().getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());
        return cells;
    }

    private static Map<String, byte[]> valuesByColumn(final List<Cell> cells) {
        final Map<String, byte[]> values = new LinkedHashMap<>();

        for (final Cell cell : cells) {
            final String column = Bytes.toString(CellUtil.cloneFamily(cell)) + ":" + Bytes.toString(CellUtil.cloneQualifier(cell));
            assertNull(values.put(column, CellUtil.cloneValue(cell)), column);
        }

        return values;
    }

    private static FxCells readCell(final String family, final String qualifier, final byte[] value) throws Exception {
        return HBaseExecutor.toEntity(
                Result.create(List.<Cell> of(new KeyValue(Bytes.toBytes("r"), Bytes.toBytes(family), Bytes.toBytes(qualifier), 3L, value))), FxCells.class);
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // row keys

    /**
     * A wrapped EMPTY {@code byte[]} (or {@code ByteBuffer}) row key has an empty byte representation and is rejected like a
     * bare empty {@code byte[]} key, on every path that needs a row. Before, the wrapped empty {@code byte[]} was the two-byte
     * row {@code "[]"}: the row of a key holding the bytes {@code "[]"}, so one entity overwrote the other's row.
     */
    @Test
    public void testWrappedEmptyByteArrayRowKeyIsRejectedNotTheBracketsRow() throws Exception {
        final List<Supplier<Object>> emptyKeys = List.of( //
                () -> Optional.of(new byte[0]), //
                () -> u.Optional.of(new byte[0]), //
                () -> u.Nullable.of(new byte[0]), //
                () -> Holder.of(new byte[0]), //
                () -> Optional.of(Holder.of(u.Optional.of(new byte[0]))), //
                () -> Optional.of(ByteBuffer.allocate(0)), //
                () -> new byte[0]);

        final Connection conn = mock(Connection.class);
        final Table table = mock(Table.class);
        when(conn.getTable(TableName.valueOf("t"))).thenReturn(table);
        final HBaseExecutor executor = new HBaseExecutor(conn);
        final HBaseMapper<FxCells, Object> mapper = executor.mapper(FxCells.class, "t", NamingPolicy.CAMEL_CASE);

        for (final Supplier<Object> key : emptyKeys) {
            final String label = String.valueOf(key.get());

            assertEquals(0, HBaseExecutor.toRowKeyBytes(key.get()).length, label);
            assertThrows(IllegalArgumentException.class, () -> AnyPut.of(key.get()), label);
            assertThrows(IllegalArgumentException.class, () -> AnyPut.of(key.get(), 5L), label);
            assertThrows(IllegalArgumentException.class, () -> AnyGet.of(key.get()), label);
            assertThrows(IllegalArgumentException.class, () -> AnyDelete.of(key.get()), label);
            assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(key.get()), label);
            assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(key.get()), label);
            assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(key.get()), label);
            assertThrows(IllegalArgumentException.class, () -> mapper.exists(key.get()), label);
            assertThrows(IllegalArgumentException.class, () -> mapper.exists(List.of(key.get())), label);
            assertThrows(IllegalArgumentException.class, () -> mapper.get(key.get()), label);
            assertThrows(IllegalArgumentException.class, () -> mapper.get(List.of(key.get())), label);
            assertThrows(IllegalArgumentException.class, () -> mapper.deleteByRowKey(key.get()), label);
            assertThrows(IllegalArgumentException.class, () -> mapper.deleteByRowKey(List.of(key.get())), label);
        }

        // entity paths: AnyPut.create and the mapper's put / delete
        final FxBinKey emptyKey = new FxBinKey();
        emptyKey.setId(Optional.of(new byte[0]));
        emptyKey.setPayload(Optional.of(ORDINARY.clone()));
        final HBaseMapper<FxBinKey, Optional<byte[]>> keyMapper = executor.mapper(FxBinKey.class, "t", NamingPolicy.CAMEL_CASE);

        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(emptyKey));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(List.of(emptyKey)));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.put(emptyKey));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.put(List.of(emptyKey)));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.delete(emptyKey));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.delete(List.of(emptyKey)));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.exists(Optional.of(new byte[0])));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.get(Optional.of(new byte[0])));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.deleteByRowKey(Optional.of(new byte[0])));

        final FxNestedBinKey nestedEmptyKey = new FxNestedBinKey();
        nestedEmptyKey.setId(Holder.of(u.Optional.of(new byte[0])));
        nestedEmptyKey.setName("n");
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(nestedEmptyKey));

        final FxBufferKey emptyBufferKey = new FxBufferKey();
        emptyBufferKey.setId(Optional.of(ByteBuffer.allocate(0)));
        emptyBufferKey.setName("n");
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(emptyBufferKey));

        // a scan bound treats it as a bare empty array (unbounded), not as the row "[]"
        assertEquals(0, AnyScan.create().withStartRow(Optional.of(new byte[0])).getStartRow().length);
    }

    /** A row key holding the two bytes {@code "[]"} (or any legacy-looking text) stays that raw row, never escaped or decoded. */
    @Test
    public void testBracketsAndLegacyTextRowKeysStayTheRawRow() throws Exception {
        for (final byte[] row : List.of(BRACKETS, TEXT_1_2, TEXT_OF_BRACKETS, ORDINARY, ONE_TWO)) {
            final String label = Bytes.toStringBinary(row);

            for (final Object key : List.of(Optional.of(row.clone()), u.Optional.of(row.clone()), u.Nullable.of(row.clone()), Holder.of(row.clone()),
                    Optional.of(Holder.of(u.Optional.of(row.clone()))), Optional.of(ByteBuffer.wrap(row.clone())))) {
                assertArrayEquals(row, HBaseExecutor.toRowKeyBytes(key), label);
                assertArrayEquals(row, AnyPut.of(key).getRow(), label);
                assertArrayEquals(row, AnyGet.of(key).getRow(), label);
                assertArrayEquals(row, AnyDelete.of(key).getRow(), label);
            }

            final FxBinKey entity = new FxBinKey();
            entity.setId(Optional.of(row.clone()));
            entity.setPayload(Optional.of(ORDINARY.clone()));

            final Put put = AnyPut.create(entity).val();
            assertArrayEquals(row, put.getRow(), label);

            final FxBinKey read = HBaseExecutor.toEntity(Result.create(cellsOf(entity)), FxBinKey.class);
            assertArrayEquals(row, read.getId().get(), label);
            assertArrayEquals(row, AnyPut.create(read).getRow(), label);
        }
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // cells

    /**
     * Every wrapper-of-{@code byte[]} property (java.util.Optional, u.Optional, u.Nullable, Holder, nested wrappers; plain,
     * versioned single / list / map, nested bean, generic nested bean) round-trips an empty array, the two bytes {@code "[]"},
     * the bytes of {@code "[1, 2]"}, the bytes of {@code "[91, 93]"} and ordinary arrays exactly, and writes the expected
     * (escaped or raw) cell. Before, the bytes of {@code "[1, 2]"} read back as {@code {1, 2}} and {@code "[]"} as an empty array.
     */
    @Test
    public void testWrappedByteArrayCellsRoundTripExactly() throws Exception {
        for (final Map.Entry<byte[], byte[]> entry : expectedCells().entrySet()) {
            final byte[] v = entry.getKey();
            final String label = "value=" + Bytes.toStringBinary(v);

            final List<Cell> cells = cellsOf(entityOf(v));
            final Map<String, byte[]> written = valuesByColumn(cells);

            assertEquals(ESCAPED.size() + RAW.size(), written.size(), label + " " + written.keySet());

            for (final String column : ESCAPED) {
                assertArrayEquals(entry.getValue(), written.get(column), label + " " + column);
            }

            // read without legacy decoding: never escaped
            for (final String column : RAW) {
                assertArrayEquals(v, written.get(column), label + " " + column);
            }

            final FxCells read = HBaseExecutor.toEntity(Result.create(cells), FxCells.class);

            assertArrayEquals(v, read.getOpt().get(), label);
            assertArrayEquals(v, read.getUopt().get(), label);
            assertArrayEquals(v, read.getNullable().get(), label);
            assertArrayEquals(v, read.getHolder().value(), label);
            assertArrayEquals(v, read.getNested().get().value().get(), label);
            assertArrayEquals(v, read.getSingle().value().value(), label);
            assertEquals(5L, read.getSingle().version(), label);
            assertEquals(1, read.getList().size(), label);
            assertArrayEquals(v, read.getList().get(0).value().get(), label);
            assertEquals(1, read.getMap().size(), label);
            assertArrayEquals(v, read.getMap().get(7L).value().get(), label);
            assertArrayEquals(v, read.getInner().getPayload().get(), label);
            assertArrayEquals(v, read.getInner().getVersion().value().value(), label);
            assertArrayEquals(v, read.getBox().getValue().get(), label);

            // the unescaped ones read back as before
            assertArrayEquals(v, read.getBare(), label);
            assertEquals(ByteBuffer.wrap(v), read.getBuffer(), label);
            assertEquals(ByteBuffer.wrap(v), read.getOptBuffer().get(), label);
            assertArrayEquals(v, read.getBareVersion().value(), label);
            assertArrayEquals(v, read.getInner().getBare(), label);

            // a second round trip (read -> write) produces the same cells
            final Map<String, byte[]> rewritten = valuesByColumn(cellsOf(read));

            for (final String column : ESCAPED) {
                assertArrayEquals(entry.getValue(), rewritten.get(column), label + " rewritten " + column);
            }
        }
    }

    /** Distinct wrapped arrays never share a cell, and the reader decodes exactly one level. */
    @Test
    public void testDistinctWrappedArraysWriteDistinctCells() throws Exception {
        final List<byte[]> values = new ArrayList<>(expectedCells().keySet());
        final Random random = new Random(20261121L);

        // text of text of ... (each level is canonical legacy text of the previous one), and random arrays with their texts
        byte[] level = ONE_TWO;

        for (int i = 0; i < 4; i++) {
            level = Bytes.toBytes(N.stringOf(level));
            values.add(level);
        }

        for (int i = 0; i < 200; i++) {
            final byte[] array = new byte[random.nextInt(6)];
            random.nextBytes(array);
            values.add(array);
            values.add(Bytes.toBytes(N.stringOf(array)));
        }

        final Map<String, String> cellToValue = new HashMap<>();

        for (final byte[] v : values) {
            final String value = Bytes.toStringBinary(v);
            final byte[] cell = HBaseExecutor.toValueBytes(Optional.of(v.clone()));

            assertArrayEquals(cell, HBaseExecutor.toValueBytes(Holder.of(u.Nullable.of(v.clone()))), value);

            final String previous = cellToValue.put(Bytes.toStringBinary(cell), value);
            assertTrue(previous == null || previous.equals(value), "cell " + Bytes.toStringBinary(cell) + " written for " + previous + " and " + value);

            assertTrue(cell.length > 0, value);
            assertArrayEquals(v, readCell("f", "opt", cell).getOpt().get(), value);
            assertArrayEquals(v, readCell("f", "nested", cell).getNested().get().value().get(), value);
        }
    }

    /** Cells written by earlier versions (the wrapped array's text) still read back, as does an empty cell (an empty inner wrapper). */
    @Test
    public void testLegacyTextCellsStillReadBack() throws Exception {
        assertArrayEquals(ONE_TWO, readCell("f", "opt", Bytes.toBytes("[1, 2]")).getOpt().get());
        assertArrayEquals(EMPTY, readCell("f", "opt", Bytes.toBytes("[]")).getOpt().get());
        assertArrayEquals(ORDINARY, readCell("f", "uopt", Bytes.toBytes("[-2, 0, 65]")).getUopt().get());
        assertArrayEquals(ORDINARY, readCell("f", "nullable", Bytes.toBytes("[-2, 0, 65]")).getNullable().get());
        assertArrayEquals(ORDINARY, readCell("f", "holder", Bytes.toBytes("[-2, 0, 65]")).getHolder().value());
        assertArrayEquals(ONE_TWO, readCell("f", "nested", Bytes.toBytes("[1, 2]")).getNested().get().value().get());
        assertArrayEquals(ONE_TWO, readCell("f", "single", Bytes.toBytes("[1, 2]")).getSingle().value().value());
        assertArrayEquals(ONE_TWO, readCell("f", "list", Bytes.toBytes("[1, 2]")).getList().get(0).value().get());
        assertArrayEquals(ONE_TWO, readCell("f", "map", Bytes.toBytes("[1, 2]")).getMap().get(3L).value().get());
        assertArrayEquals(ONE_TWO, readCell("n", "payload", Bytes.toBytes("[1, 2]")).getInner().getPayload().get());
        assertArrayEquals(ONE_TWO, readCell("g", "value", Bytes.toBytes("[1, 2]")).getBox().getValue().get());

        // one level only: a legacy cell holding the array {'[', ']'} is the same cell this version writes for it
        assertArrayEquals(BRACKETS, readCell("f", "opt", Bytes.toBytes("[91, 93]")).getOpt().get());

        // an empty cell is an empty inner wrapper, as before
        assertEquals(Optional.empty(), readCell("f", "opt", EMPTY).getOpt());
        assertFalse(readCell("f", "nested", EMPTY).getNested().get().value().isPresent());

        // types read without legacy decoding
        assertArrayEquals(TEXT_1_2, readCell("f", "bare", TEXT_1_2).getBare());
        assertEquals(ByteBuffer.wrap(TEXT_1_2), readCell("f", "optBuffer", TEXT_1_2).getOptBuffer().get());
    }

    /**
     * Values without a declared type: {@code AnyPut.addColumn(family, qualifier, Object)} and {@code has(...)} escape a wrapper
     * holding a {@code byte[]} (the cell a wrapper-of-{@code byte[]} property reads back exactly) and nothing else; an attribute
     * and a row key are never escaped.
     */
    @Test
    public void testUntypedCellValuesAttributesAndRowKeys() throws Exception {
        for (final Map.Entry<byte[], byte[]> entry : expectedCells().entrySet()) {
            final byte[] v = entry.getKey();
            final String label = "value=" + Bytes.toStringBinary(v);

            final AnyPut put = AnyPut.of("r").addColumn("f", "opt", Optional.of(v.clone())).addColumn("f", "holder", 4L, Holder.of(v.clone()));
            assertArrayEquals(entry.getValue(), CellUtil.cloneValue(put.get("f", "opt").get(0)), label);
            assertArrayEquals(entry.getValue(), CellUtil.cloneValue(put.get("f", "holder").get(0)), label);
            assertTrue(put.has("f", "opt", Optional.of(v.clone())), label);
            assertTrue(put.has("f", "holder", 4L, Holder.of(v.clone())), label);

            final List<Cell> cells = new ArrayList<>();
            put.val().getFamilyCellMap().values().forEach(cells::addAll);
            cells.sort(CellComparator.getInstance());
            final FxCells read = HBaseExecutor.toEntity(Result.create(cells), FxCells.class);
            assertArrayEquals(v, read.getOpt().get(), label);
            assertArrayEquals(v, read.getHolder().value(), label);

            // never escaped: bare byte[], ByteBuffer, wrapped ByteBuffer
            assertArrayEquals(v, HBaseExecutor.toValueBytes(v), label);
            assertArrayEquals(v, HBaseExecutor.toValueBytes(ByteBuffer.wrap(v.clone())), label);
            assertArrayEquals(v, HBaseExecutor.toValueBytes(Optional.of(ByteBuffer.wrap(v.clone()))), label);
            assertArrayEquals(v, CellUtil.cloneValue(AnyPut.of("r").addColumn("f", "q", (Object) v.clone()).get("f", "q").get(0)), label);

            // attributes are raw
            assertArrayEquals(v, AnyGet.of("r").setAttribute("k", Optional.of(v.clone())).getAttribute("k"), label);
            assertArrayEquals(v, AnyPut.of("r").setAttribute("k", Holder.of(v.clone())).getAttribute("k"), label);
            assertArrayEquals(v, HBaseExecutor.toRowKeyBytes(Optional.of(v.clone())), label);
        }

        assertNull(HBaseExecutor.toValueBytes(Optional.empty()));
        assertNull(HBaseExecutor.toRowKeyBytes(Optional.of(Optional.empty())));
        assertNotNull(HBaseExecutor.toRowKeyBytes(Optional.of(new byte[0])));
    }
}
