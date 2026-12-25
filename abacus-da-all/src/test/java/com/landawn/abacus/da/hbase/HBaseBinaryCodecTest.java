/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.function.Function;
import java.util.function.Supplier;

import org.apache.hadoop.hbase.ByteBufferKeyValue;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.hbase.HBaseExecutor.HBaseMapper;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u;

import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Unit tests for binary cell/row-key encoding, {@link ByteBuffer} slicing,
 * direct-buffer detachment, wrapped {@code byte[]} / {@code ByteBuffer} round trips,
 * and legacy byte-array text escaping and parsing in {@link HBaseExecutor}.
 */
public class HBaseBinaryCodecTest extends TestBase {

    private static final long TS = 1234L;
    private static final byte[] BIN = { (byte) 0xFE, 0x00, 0x41 };
    private static final byte[] EMPTY = {};
    private static final byte[] BRACKETS = { '[', ']' };
    private static final byte[] TEXT_1_2 = Bytes.toBytes("[1, 2]");
    private static final byte[] TEXT_OF_BRACKETS = Bytes.toBytes("[91, 93]");
    private static final byte[] ONE_TWO = { 1, 2 };

    // --- Direct ByteBuffer cell detachment ---

    @Test
    void binaryReadsCopyOnlyCellSlicesAndDetachFromDriverBuffer() {
        final byte[] row = Bytes.toBytes("row");
        final byte[] family = Bytes.toBytes("payload");
        final byte[] valueBytes = Bytes.toBytes(42L);
        final KeyValue kv = new KeyValue(row, family, null, valueBytes);
        final int offset = 7;
        final ByteBuffer buffer = ByteBuffer.allocateDirect(offset + kv.getLength());
        buffer.put(offset, kv.getBuffer(), kv.getOffset(), kv.getLength());
        final ByteBufferKeyValue cell = new ByteBufferKeyValue(buffer, offset, kv.getLength()) {
            @Override
            public byte[] getRowArray() {
                throw new AssertionError("An intermediate row array was allocated");
            }

            @Override
            public byte[] getValueArray() {
                throw new AssertionError("An intermediate value array was allocated");
            }
        };

        final Result result = Result.create(List.of(cell));
        final BinaryRow entity = HBaseExecutor.toEntity(result, BinaryRow.class);
        final ByteBuffer value = HBaseExecutor.toEntity(result, ByteBuffer.class);
        buffer.put(cell.getRowPosition(), (byte) 0);
        buffer.put(cell.getValuePosition(), (byte) 1);

        assertArrayEquals(row, entity.getId());
        assertArrayEquals(valueBytes, entity.payload);
        assertEquals(ByteBuffer.wrap(valueBytes), value);
    }

    // --- ByteBuffer row-key slicing & allocation contracts ---

    @Test
    void byteBufferSliceMatchesConvertThenSlice() {
        final int[][] slices = { { 0, 1 }, { 0, 12 }, { 2, 3 }, { 11, 1 }, { 5, 7 } };

        for (final SliceCase c : sliceCases()) {
            for (final Map.Entry<String, ByteBuffer> e : sampleBuffers().entrySet()) {
                for (final int[] s : slices) {
                    assertSameOutcome(c, e.getValue(), s[0], s[1], TS, e.getKey());
                }
            }
        }

        final ByteBuffer buf = ByteBuffer.wrap(content(20)).position(3);
        final byte[] expectedRow = { content(20)[5], content(20)[6], content(20)[7] };
        assertArrayEquals(expectedRow, AnyPut.of(buf, 2, 3).getRow());
        assertArrayEquals(expectedRow, AnyPut.of(buf, 2, 3, TS).getRow());
        assertArrayEquals(expectedRow, AnyDelete.of(buf, 2, 3).getRow());
        assertArrayEquals(expectedRow, AnyDelete.of(buf, 2, 3, TS).getRow());
        assertArrayEquals(expectedRow, AnyAppend.of(buf, 2, 3).getRow());
        assertArrayEquals(expectedRow, AnyIncrement.of(buf, 2, 3).getRow());
        assertEquals(3, buf.position());
    }

    @Test
    void byteBufferInvalidSliceFailsAsConvertThenSlice() {
        final int[][] slices = { { 0, 0 }, { -1, 0 }, { -1, 2 }, { 0, -1 }, { -1, -1 }, { 12, 1 }, { 1, 12 }, { 0, 13 }, { 0, 32768 }, { 0, 32767 },
                { 5, Integer.MAX_VALUE }, { Integer.MAX_VALUE, 1 }, { Integer.MIN_VALUE, 1 }, { 1, Integer.MIN_VALUE } };

        for (final SliceCase c : sliceCases()) {
            for (final Map.Entry<String, ByteBuffer> e : sampleBuffers().entrySet()) {
                for (final int[] s : slices) {
                    assertSameOutcome(c, e.getValue(), s[0], s[1], TS, e.getKey());
                    assertSameOutcome(c, e.getValue(), s[0], s[1], -1L, e.getKey() + " negative ts");
                }
                assertSameOutcome(c, e.getValue(), 2, 3, -1L, e.getKey() + " negative ts");
            }

            final ByteBuffer empty = ByteBuffer.allocate(4).position(4);
            assertSameOutcome(c, empty, 0, 0, TS, "empty");
            assertSameOutcome(c, empty, 0, 1, TS, "empty");
            assertSameOutcome(c, ByteBuffer.allocateDirect(0), 0, 1, TS, "empty direct");
        }

        final ByteBuffer buf = ByteBuffer.wrap(content(8)).position(2);
        assertEquals(IllegalArgumentException.class, thrown(() -> AnyPut.of(buf, 0, 0)).getClass());
        assertEquals(NegativeArraySizeException.class, thrown(() -> AnyDelete.of(buf, 0, -1)).getClass());
        assertEquals(ArrayIndexOutOfBoundsException.class, thrown(() -> AnyAppend.of(buf, -1, 2)).getClass());
        assertEquals(ArrayIndexOutOfBoundsException.class, thrown(() -> AnyIncrement.of(buf, 4, 3)).getClass());
        assertEquals(IllegalArgumentException.class, thrown(() -> AnyPut.of(buf, 0, 2, -1L)).getClass());
        assertEquals(2, buf.position());
    }

    @Test
    void nonByteBufferRowKeysMatchConvertThenSlice() {
        final List<Object> keys = new ArrayList<>();
        keys.add(null);
        keys.add("prefix:user123:suffix");
        keys.add(content(10));
        keys.add(Optional.of(ByteBuffer.wrap(content(20)).position(3)));
        keys.add(Optional.empty());
        keys.add(12345L);
        keys.add(new Put(content(4)));

        final int[][] slices = { { 0, 1 }, { 2, 5 }, { 0, 0 }, { -1, 2 }, { 0, -1 }, { 1, 100 } };

        for (final SliceCase c : sliceCases()) {
            for (final Object key : keys) {
                for (final int[] s : slices) {
                    assertSameOutcome(c, key, s[0], s[1], TS, String.valueOf(key));
                }
            }
        }
    }

    @Test
    void byteBufferSliceDoesNotCopyRemainingBytes() {
        final java.lang.management.ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        assumeTrue(bean instanceof com.sun.management.ThreadMXBean);
        final com.sun.management.ThreadMXBean mx = (com.sun.management.ThreadMXBean) bean;
        assumeTrue(mx.isThreadAllocatedMemorySupported() && mx.isThreadAllocatedMemoryEnabled());

        final int size = 8 << 20;
        final ByteBuffer heap = ByteBuffer.allocate(size).position(1);
        final ByteBuffer direct = ByteBuffer.allocateDirect(size).position(1);
        final long threadId = Thread.currentThread().threadId();
        final List<String> tooLarge = new ArrayList<>();

        final Map<String, Function<Object, byte[]>> factories = new LinkedHashMap<>();
        factories.put("AnyGet", key -> AnyGet.of(key, 2, 8).getRow());
        sliceCases().forEach(c -> factories.put(c.name(), key -> c.actual().create(key, 2, 8, TS).getRow()));

        factories.forEach((name, slice) -> {
            for (final ByteBuffer buf : List.of(heap, direct)) {
                assertNotNull(slice.apply(ByteBuffer.wrap(content(16)).position(1)));
                buf.put(3, (byte) 27);
                for (final Object key : List.of(buf, Optional.of(Optional.of(buf.asReadOnlyBuffer())))) {
                    final long before = mx.getThreadAllocatedBytes(threadId);
                    final byte[] row = slice.apply(key);
                    final long allocated = mx.getThreadAllocatedBytes(threadId) - before;

                    assertArrayEquals(new byte[] { 27, 0, 0, 0, 0, 0, 0, 0 }, row);
                    assertEquals(1, buf.position());

                    if (allocated >= (1 << 20)) {
                        tooLarge.add(name + " " + key.getClass().getSimpleName() + " allocated " + allocated + " bytes");
                    }
                }
            }
        });

        assertTrue(tooLarge.isEmpty(), tooLarge.toString());
    }

    @Test
    void byteBufferInvalidSliceDoesNotCopyRemainingBytes() {
        final java.lang.management.ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        assumeTrue(bean instanceof com.sun.management.ThreadMXBean);
        final com.sun.management.ThreadMXBean mx = (com.sun.management.ThreadMXBean) bean;
        assumeTrue(mx.isThreadAllocatedMemorySupported() && mx.isThreadAllocatedMemoryEnabled());

        final int size = 8 << 20;
        final ByteBuffer heap = ByteBuffer.allocate(size).position(1);
        final ByteBuffer direct = ByteBuffer.allocateDirect(size).position(1);
        final long threadId = Thread.currentThread().threadId();
        final List<String> tooLarge = new ArrayList<>();
        final int[][] invalidSlices = { { 0, 0 }, { 0, -1 }, { 0, 32768 }, { -1, 16 }, { size, 8 } };

        for (final ByteBuffer buf : List.of(heap, direct)) {
            for (final int[] s : invalidSlices) {
                for (final Object key : List.of(buf, Optional.of(buf))) {
                    thrown(() -> AnyGet.of(ByteBuffer.wrap(content(4)), s[0], s[1]));
                    thrown(() -> AnyPut.of(ByteBuffer.wrap(content(4)), s[0], s[1]));
                    thrown(() -> AnyDelete.of(ByteBuffer.wrap(content(4)), s[0], s[1]));
                    thrown(() -> AnyAppend.of(ByteBuffer.wrap(content(4)), s[0], s[1]));
                    thrown(() -> AnyIncrement.of(ByteBuffer.wrap(content(4)), s[0], s[1]));

                    final long before = mx.getThreadAllocatedBytes(threadId);
                    thrown(() -> AnyGet.of(key, s[0], s[1]));
                    thrown(() -> AnyPut.of(key, s[0], s[1]));
                    thrown(() -> AnyPut.of(key, s[0], s[1], TS));
                    thrown(() -> AnyDelete.of(key, s[0], s[1]));
                    thrown(() -> AnyDelete.of(key, s[0], s[1], TS));
                    thrown(() -> AnyAppend.of(key, s[0], s[1]));
                    thrown(() -> AnyIncrement.of(key, s[0], s[1]));
                    final long allocated = mx.getThreadAllocatedBytes(threadId) - before;

                    assertEquals(1, buf.position());
                    if (allocated >= (1 << 20)) {
                        tooLarge.add("slice=[" + s[0] + "," + s[1] + "] allocated " + allocated + " bytes");
                    }
                }
            }
        }

        assertTrue(tooLarge.isEmpty(), tooLarge.toString());
    }

    // --- Wrapped binary row keys & values ---

    @Test
    void presentWrappersOfBinaryConvertAsHeldBytes() {
        final List<Supplier<Object>> wrappers = List.of(() -> Optional.of(BIN.clone()), () -> Optional.of(ByteBuffer.wrap(BIN.clone())),
                () -> u.Optional.of(BIN.clone()), () -> u.Nullable.of(ByteBuffer.wrap(BIN.clone())), () -> Holder.of(BIN.clone()),
                () -> Optional.of(Holder.of(u.Optional.of(ByteBuffer.wrap(BIN.clone())))));

        for (final Supplier<Object> wrapper : wrappers) {
            final String label = String.valueOf(wrapper.get());

            assertArrayEquals(BIN, HBaseExecutor.toValueBytes(wrapper.get()), label);
            assertArrayEquals(BIN, HBaseExecutor.toRowKeyBytes(wrapper.get()), label);
            assertArrayEquals(BIN, AnyPut.of(wrapper.get()).getRow(), label);
            assertArrayEquals(BIN, AnyGet.of(wrapper.get()).getRow(), label);
            assertArrayEquals(BIN, AnyDelete.of(wrapper.get()).getRow(), label);
            assertArrayEquals(BIN, AnyScan.create().withStartRow(wrapper.get()).getStartRow(), label);
            assertArrayEquals(BIN, AnyGet.of("r").setAttribute("k", wrapper.get()).getAttribute("k"), label);

            final AnyPut put = AnyPut.of("r").addColumn("cf", "q", wrapper.get());
            assertArrayEquals(BIN, CellUtil.cloneValue(put.get("cf", "q").get(0)), label);
            assertTrue(put.has("cf", "q", wrapper.get()), label);
            assertTrue(put.has("cf", "q", BIN), label);

            final AnyAppend append = AnyAppend.of("r").addColumn("cf", "q", wrapper.get());
            assertArrayEquals(BIN, CellUtil.cloneValue(append.get("cf", "q").get(0)), label);
        }

        final ByteBuffer buffer = ByteBuffer.wrap(BIN.clone());
        HBaseExecutor.toValueBytes(Optional.of(buffer));
        assertEquals(0, buffer.position());

        assertEquals("12", Bytes.toString(HBaseExecutor.toValueBytes(Optional.of(12))));
        assertEquals("abc", Bytes.toString(HBaseExecutor.toValueBytes(Holder.of(Optional.of("abc")))));
        assertEquals("[1, 2]", Bytes.toString(HBaseExecutor.toValueBytes(u.Nullable.of(List.of(1, 2)))));
        assertEquals("3", Bytes.toString(HBaseExecutor.toValueBytes(u.OptionalInt.of(3))));
        assertNull(HBaseExecutor.toValueBytes(Optional.empty()));
        assertNull(HBaseExecutor.toValueBytes(Optional.of(Optional.empty())));
        assertNull(HBaseExecutor.toValueBytes(u.Nullable.of((Object) null)));
        assertNull(HBaseExecutor.toValueBytes(Holder.of(null)));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of(Optional.of(Optional.empty())));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of(Optional.of(new Get(BIN.clone()))));
    }

    @Test
    void wrappedEmptyByteArrayRowKeyIsRejectedNotBracketsRow() throws Exception {
        final List<Supplier<Object>> emptyKeys = List.of(() -> Optional.of(new byte[0]), () -> u.Optional.of(new byte[0]), () -> u.Nullable.of(new byte[0]),
                () -> Holder.of(new byte[0]), () -> Optional.of(Holder.of(u.Optional.of(new byte[0]))), () -> Optional.of(ByteBuffer.allocate(0)),
                () -> new byte[0]);

        final Connection conn = mock(Connection.class);
        final Table table = mock(Table.class);
        when(conn.getTable(TableName.valueOf("t"))).thenReturn(table);
        final HBaseExecutor executor = new HBaseExecutor(conn);
        final HBaseMapper<BinaryCellEntity, Object> mapper = executor.mapper(BinaryCellEntity.class, "t", NamingPolicy.CAMEL_CASE);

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

        final OptBinKey emptyKey = new OptBinKey();
        emptyKey.setId(Optional.of(new byte[0]));
        emptyKey.setPayload(Optional.of(BIN.clone()));
        final HBaseMapper<OptBinKey, Optional<byte[]>> keyMapper = executor.mapper(OptBinKey.class, "t", NamingPolicy.CAMEL_CASE);

        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(emptyKey));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(List.of(emptyKey)));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.put(emptyKey));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.put(List.of(emptyKey)));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.delete(emptyKey));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.delete(List.of(emptyKey)));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.exists(Optional.of(new byte[0])));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.get(Optional.of(new byte[0])));
        assertThrows(IllegalArgumentException.class, () -> keyMapper.deleteByRowKey(Optional.of(new byte[0])));

        final NestedBinKeyHolder nestedEmptyKey = new NestedBinKeyHolder();
        nestedEmptyKey.setId(Holder.of(u.Optional.of(new byte[0])));
        nestedEmptyKey.setName("n");
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(nestedEmptyKey));

        final BufferKeyEntity emptyBufferKey = new BufferKeyEntity();
        emptyBufferKey.setId(Optional.of(ByteBuffer.allocate(0)));
        emptyBufferKey.setName("n");
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(emptyBufferKey));

        assertEquals(0, AnyScan.create().withStartRow(Optional.of(new byte[0])).getStartRow().length);
    }

    @Test
    void bracketsAndLegacyTextRowKeysStayRawRow() throws Exception {
        for (final byte[] row : List.of(BRACKETS, TEXT_1_2, TEXT_OF_BRACKETS, BIN, ONE_TWO)) {
            final String label = Bytes.toStringBinary(row);

            for (final Object key : List.of(Optional.of(row.clone()), u.Optional.of(row.clone()), u.Nullable.of(row.clone()), Holder.of(row.clone()),
                    Optional.of(Holder.of(u.Optional.of(row.clone()))), Optional.of(ByteBuffer.wrap(row.clone())))) {
                assertArrayEquals(row, HBaseExecutor.toRowKeyBytes(key), label);
                assertArrayEquals(row, AnyPut.of(key).getRow(), label);
                assertArrayEquals(row, AnyGet.of(key).getRow(), label);
                assertArrayEquals(row, AnyDelete.of(key).getRow(), label);
            }

            final OptBinKey entity = new OptBinKey();
            entity.setId(Optional.of(row.clone()));
            entity.setPayload(Optional.of(BIN.clone()));

            final Put put = AnyPut.create(entity).val();
            assertArrayEquals(row, put.getRow(), label);

            final OptBinKey read = HBaseExecutor.toEntity(Result.create(cellsOf(entity)), OptBinKey.class);
            assertArrayEquals(row, read.getId().get(), label);
            assertArrayEquals(row, AnyPut.create(read).getRow(), label);
        }
    }

    @Test
    void wrappedByteArrayRowKeysReadRawRowBytesAndWriteBackToSameRow() throws Exception {
        final List<Class<?>> classes = List.of(OptBinKey.class, HolderBinKey.class, UOptionalBinKey.class, NullableBinKey.class, DeepNestedBinKey.class);
        final List<byte[]> rows = List.of(Bytes.toBytes("[1, -2]"), TEXT_1_2, BRACKETS, Bytes.toBytes("[-128, 0, 127]"), Bytes.toBytes("abc"), BIN.clone());

        for (final Class<?> cls : classes) {
            for (final byte[] row : rows) {
                final String label = cls.getSimpleName() + " row=" + Bytes.toStringBinary(row);
                final List<Cell> cells = List.of(new KeyValue(row, Bytes.toBytes("f"), Bytes.toBytes("payload"), 1L, Bytes.toBytes("[1, -2]")));

                final Object entity = HBaseExecutor.toEntity(Result.create(cells), cls);
                final Object id = Beans.getPropValue(entity, "id");

                assertArrayEquals(row, heldBytes(id), label);
                assertArrayEquals(row, AnyPut.create(entity).getRow(), label);
                assertArrayEquals(row, HBaseExecutor.toRowKeyBytes(id), label);
                assertArrayEquals(row, AnyDelete.of(id).getRow(), label);
                assertArrayEquals(row, AnyGet.of(id).getRow(), label);
                assertArrayEquals(new byte[] { 1, -2 }, heldBytes(Beans.getPropValue(entity, "payload")), label);
            }
        }

        final List<Cell> cells = List.of(new KeyValue(BIN.clone(), Bytes.toBytes("f"), Bytes.toBytes("payload"), 1L, BIN.clone()));
        final DeepNestedBinKey nested = HBaseExecutor.toEntity(Result.create(cells), DeepNestedBinKey.class);
        assertArrayEquals(BIN, nested.getId().get().value().get());
        assertTrue(HBaseExecutor.toEntity(Result.create(cells), HolderBinKey.class).getId() instanceof Holder);
        assertTrue(HBaseExecutor.toEntity(Result.create(cells), NullableBinKey.class).getId() instanceof u.Nullable);
    }

    // --- Wrapped binary entity properties & legacy byte[] text escaping ---

    @Test
    void entityBinaryWrapperPropertiesAndEmptyInnerWrappersRoundTrip() throws Exception {
        final BinaryBlobEntity blob = new BinaryBlobEntity();
        blob.setId(Optional.of(BIN.clone()));
        blob.setOptBytes(Optional.of(BIN.clone()));
        blob.setOptBuffer(Optional.of(ByteBuffer.wrap(BIN.clone())));
        blob.setWrappedBytes(u.Optional.of(BIN.clone()));
        blob.setNullableBuffer(u.Nullable.of(ByteBuffer.wrap(BIN.clone())));
        blob.setHolderBytes(Holder.of(BIN.clone()));
        blob.setNested(Optional.of(Optional.of(BIN.clone())));
        blob.setEmptyBytes(Optional.of(new byte[0]));
        blob.setAbsent(Optional.empty());
        blob.setText(Optional.of("t"));
        blob.setVersions(List.of(HBaseColumn.valueOf(Holder.of(BIN.clone()), 3L), HBaseColumn.valueOf(Holder.of(new byte[] { 9 }), 4L)));

        final Put put = AnyPut.create(blob).val();
        assertArrayEquals(BIN, put.getRow());

        final List<Cell> cells = new ArrayList<>();
        put.getFamilyCellMap().values().forEach(cells::addAll);
        cells.sort(CellComparator.getInstance());

        final List<String> written = new ArrayList<>();
        for (final Cell cell : cells) {
            written.add(Bytes.toString(CellUtil.cloneQualifier(cell)) + "=" + Bytes.toStringBinary(CellUtil.cloneValue(cell)));
        }

        assertEquals(List.of("emptyBytes=[]", "holderBytes=\\xFE\\x00A", "nested=\\xFE\\x00A", "nullableBuffer=\\xFE\\x00A", "optBuffer=\\xFE\\x00A",
                "optBytes=\\xFE\\x00A", "text=t", "versions=\\x09", "versions=\\xFE\\x00A", "wrappedBytes=\\xFE\\x00A"), written);

        final BinaryBlobEntity read = HBaseExecutor.toEntity(Result.create(cells), BinaryBlobEntity.class);
        assertArrayEquals(BIN, read.getId().get());
        assertArrayEquals(BIN, read.getOptBytes().get());
        assertEquals(ByteBuffer.wrap(BIN), read.getOptBuffer().get());
        assertArrayEquals(BIN, read.getWrappedBytes().get());
        assertEquals(ByteBuffer.wrap(BIN), read.getNullableBuffer().get());
        assertArrayEquals(BIN, read.getHolderBytes().value());
        assertArrayEquals(BIN, read.getNested().get().get());
        assertArrayEquals(new byte[0], read.getEmptyBytes().get());
        assertNull(read.getAbsent());
        assertEquals(Optional.of("t"), read.getText());
        assertEquals(2, read.getVersions().size());
        assertEquals(4L, read.getVersions().get(0).version());
        assertArrayEquals(new byte[] { 9 }, read.getVersions().get(0).value().value());
        assertEquals(3L, read.getVersions().get(1).version());
        assertArrayEquals(BIN, read.getVersions().get(1).value().value());

        final EmptyInnerBinaryEntity emptyInner = new EmptyInnerBinaryEntity();
        emptyInner.setId("r");
        emptyInner.setOptOfEmpty(Optional.of(Optional.empty()));
        emptyInner.setHolderOfEmpty(Holder.of(Optional.empty()));
        emptyInner.setNullVersion(HBaseColumn.valueOf(null, 5L));
        emptyInner.setEmptyArray(Optional.of(new byte[0]));
        emptyInner.setHolderOfEmptyArray(Holder.of(new byte[0]));

        final List<Cell> emptyCells = cellsOf(emptyInner);
        final List<String> emptyWritten = new ArrayList<>();
        for (final Cell cell : emptyCells) {
            emptyWritten.add(Bytes.toString(CellUtil.cloneQualifier(cell)) + "=" + Bytes.toString(CellUtil.cloneValue(cell)));
        }
        assertEquals(List.of("emptyArray=[]", "holderOfEmpty=", "holderOfEmptyArray=[]", "nullVersion=", "optOfEmpty="), emptyWritten);

        final EmptyInnerBinaryEntity readEmpty = HBaseExecutor.toEntity(Result.create(emptyCells), EmptyInnerBinaryEntity.class);
        assertEquals(Optional.of(Optional.empty()), readEmpty.getOptOfEmpty());
        assertTrue(readEmpty.getHolderOfEmpty().value().isEmpty());
        assertEquals(5L, readEmpty.getNullVersion().version());
        assertNull(readEmpty.getNullVersion().value().value());
        assertArrayEquals(new byte[0], readEmpty.getEmptyArray().get());
        assertArrayEquals(new byte[0], readEmpty.getHolderOfEmptyArray().value());

        assertEquals("[]", Bytes.toString(HBaseExecutor.toValueBytes(Optional.of(new byte[0]))));
        assertEquals(0, HBaseExecutor.toValueBytes(new byte[0]).length);
        assertEquals(0, HBaseExecutor.toValueBytes(Optional.of(ByteBuffer.allocate(0))).length);
        assertNull(HBaseExecutor.toRowKeyBytes(Optional.of(Optional.empty())));
    }

    @Test
    void wrappedByteArrayCellsRoundTripExactly() throws Exception {
        for (final Map.Entry<byte[], byte[]> entry : expectedCells().entrySet()) {
            final byte[] v = entry.getKey();
            final String label = "value=" + Bytes.toStringBinary(v);

            final List<Cell> cells = cellsOf(entityOf(v));
            final Map<String, byte[]> written = valuesByColumn(cells);

            assertEquals(ESCAPED_COLUMNS.size() + RAW_COLUMNS.size(), written.size(), label + " " + written.keySet());
            for (final String column : ESCAPED_COLUMNS) {
                assertArrayEquals(entry.getValue(), written.get(column), label + " " + column);
            }
            for (final String column : RAW_COLUMNS) {
                assertArrayEquals(v, written.get(column), label + " " + column);
            }

            final BinaryCellEntity read = HBaseExecutor.toEntity(Result.create(cells), BinaryCellEntity.class);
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
            assertArrayEquals(v, read.getBare(), label);
            assertEquals(ByteBuffer.wrap(v), read.getBuffer(), label);
            assertEquals(ByteBuffer.wrap(v), read.getOptBuffer().get(), label);
            assertArrayEquals(v, read.getBareVersion().value(), label);
            assertArrayEquals(v, read.getInner().getBare(), label);

            final Map<String, byte[]> rewritten = valuesByColumn(cellsOf(read));
            for (final String column : ESCAPED_COLUMNS) {
                assertArrayEquals(entry.getValue(), rewritten.get(column), label + " rewritten " + column);
            }
        }
    }

    @Test
    void distinctWrappedArraysWriteDistinctCells() throws Exception {
        final List<byte[]> values = new ArrayList<>(expectedCells().keySet());
        final Random random = new Random(20261121L);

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
            assertTrue(previous == null || previous.equals(value));
            assertTrue(cell.length > 0, value);
            assertArrayEquals(v, readBinaryCell("f", "opt", cell).getOpt().get(), value);
            assertArrayEquals(v, readBinaryCell("f", "nested", cell).getNested().get().value().get(), value);
        }
    }

    @Test
    void legacyByteArrayTextCellsReadBackAndNonLegacyAsciiStayRaw() throws Exception {
        assertArrayEquals(ONE_TWO, readBinaryCell("f", "opt", Bytes.toBytes("[1, 2]")).getOpt().get());
        assertArrayEquals(EMPTY, readBinaryCell("f", "opt", Bytes.toBytes("[]")).getOpt().get());
        assertArrayEquals(BIN, readBinaryCell("f", "uopt", Bytes.toBytes("[-2, 0, 65]")).getUopt().get());
        assertArrayEquals(BIN, readBinaryCell("f", "nullable", Bytes.toBytes("[-2, 0, 65]")).getNullable().get());
        assertArrayEquals(BIN, readBinaryCell("f", "holder", Bytes.toBytes("[-2, 0, 65]")).getHolder().value());
        assertArrayEquals(ONE_TWO, readBinaryCell("f", "nested", Bytes.toBytes("[1, 2]")).getNested().get().value().get());
        assertArrayEquals(ONE_TWO, readBinaryCell("f", "single", Bytes.toBytes("[1, 2]")).getSingle().value().value());
        assertArrayEquals(ONE_TWO, readBinaryCell("f", "list", Bytes.toBytes("[1, 2]")).getList().get(0).value().get());
        assertArrayEquals(ONE_TWO, readBinaryCell("f", "map", Bytes.toBytes("[1, 2]")).getMap().get(3L).value().get());
        assertArrayEquals(ONE_TWO, readBinaryCell("n", "payload", Bytes.toBytes("[1, 2]")).getInner().getPayload().get());
        assertArrayEquals(ONE_TWO, readBinaryCell("g", "value", Bytes.toBytes("[1, 2]")).getBox().getValue().get());
        assertArrayEquals(BRACKETS, readBinaryCell("f", "opt", Bytes.toBytes("[91, 93]")).getOpt().get());
        assertEquals(Optional.empty(), readBinaryCell("f", "opt", EMPTY).getOpt());
        assertFalse(readBinaryCell("f", "nested", EMPTY).getNested().get().value().isPresent());
        assertArrayEquals(TEXT_1_2, readBinaryCell("f", "bare", TEXT_1_2).getBare());
        assertEquals(ByteBuffer.wrap(TEXT_1_2), readBinaryCell("f", "optBuffer", TEXT_1_2).getOptBuffer().get());

        for (final String text : List.of("[1,2]", "[999]", "[128]", "[-129]", "[007]", "[-0]", "[ 1]", "[1, 2", "1, 2]", "[1, 2] ", "[a]", "[1,  2]", "[1, 2,]",
                "[+1]", "[1234]", "[-]", "[, 1]", "[1, , 2]", "[]]", "[[]", "[0x1]", "[10, 01]")) {
            assertArrayEquals(Bytes.toBytes(text), readBinaryCell("f", "opt", Bytes.toBytes(text)).getOpt().get(), text);
        }

        assertArrayEquals(new byte[] { -128, 0, 127, -1, 10 }, readBinaryCell("f", "opt", Bytes.toBytes("[-128, 0, 127, -1, 10]")).getOpt().get());
        final byte[] nonAscii = { '[', (byte) 0xB9, ']' };
        assertArrayEquals(nonAscii, readBinaryCell("f", "opt", nonAscii).getOpt().get());
    }

    @Test
    void largeLegacyByteArrayTextCellReadsBackAndNonCanonicalStaysRaw() throws Exception {
        final byte[] large = new byte[100_000];
        for (int i = 0; i < large.length; i++) {
            large[i] = (byte) (i * 7);
        }

        final String text = N.stringOf(large);
        assertArrayEquals(large, readBinaryCell("f", "opt", Bytes.toBytes(text)).getOpt().get());
        assertArrayEquals(new byte[100_000], readBinaryCell("f", "opt", Bytes.toBytes(N.stringOf(new byte[100_000]))).getOpt().get());

        final int separator = text.indexOf(", ", text.length() / 2);
        final String nonCanonical = text.substring(0, separator) + "," + text.substring(separator + 2);
        assertArrayEquals(Bytes.toBytes(nonCanonical), readBinaryCell("f", "opt", Bytes.toBytes(nonCanonical)).getOpt().get());
    }

    @Test
    void escapeCheckOfLargeNonTextValueAllocatesNoBuffer() {
        final byte[] payload = new byte[6 * 1024 * 1024];
        Arrays.fill(payload, (byte) 'x');
        payload[0] = '[';
        payload[payload.length - 1] = ']';

        final byte[] late = Bytes.toBytes("[" + "1, ".repeat(1024 * 1024) + "x]");

        final com.sun.management.ThreadMXBean threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        final long threadId = Thread.currentThread().threadId();

        for (int i = 0; i < 20; i++) {
            assertSame(payload, HBaseExecutor.escapeLegacyByteArrayText(payload));
            assertSame(late, HBaseExecutor.escapeLegacyByteArrayText(late));
            assertFalse(HBaseExecutor.isLegacyByteArrayText(payload));
        }

        final long before = threads.getThreadAllocatedBytes(threadId);
        for (int i = 0; i < 10; i++) {
            HBaseExecutor.escapeLegacyByteArrayText(payload);
            HBaseExecutor.escapeLegacyByteArrayText(late);
        }
        final long allocated = threads.getThreadAllocatedBytes(threadId) - before;

        assertTrue(allocated < 256 * 1024, "allocated " + allocated + " bytes");
    }

    @Test
    void legacyByteArrayParseAndCheckAgree() {
        final Random random = new Random(20261121);

        for (int n = 0; n < 300; n++) {
            final byte[] array = new byte[random.nextInt(40)];
            random.nextBytes(array);
            final byte[] text = Bytes.toBytes(N.stringOf(array));

            assertTrue(HBaseExecutor.isLegacyByteArrayText(text));
            assertArrayEquals(array, HBaseExecutor.parseLegacyByteArrayText(text));
            assertEquals(N.stringOf(text), Bytes.toString(HBaseExecutor.escapeLegacyByteArrayText(text)));

            if (text.length > 2) {
                final byte[] broken = text.clone();
                broken[1 + random.nextInt(text.length - 2)] = 'x';
                assertFalse(HBaseExecutor.isLegacyByteArrayText(broken));
                assertNull(HBaseExecutor.parseLegacyByteArrayText(broken));
                assertSame(broken, HBaseExecutor.escapeLegacyByteArrayText(broken));
            }
        }

        for (final String text : new String[] { "", "[", "]", "[ ]", "[007]", "[-0]", "[1,2]", "[1,  2]", "[999]", "[1, ]", "[, 1]", "[+1]", "[128]", "[-129]",
                "[1, 2] ", " [1, 2]", "[1, 2, ]" }) {
            assertFalse(HBaseExecutor.isLegacyByteArrayText(Bytes.toBytes(text)), text);
            assertNull(HBaseExecutor.parseLegacyByteArrayText(Bytes.toBytes(text)), text);
        }

        for (final String text : new String[] { "[]", "[0]", "[-128, 127]", "[1, -2, 127]" }) {
            assertTrue(HBaseExecutor.isLegacyByteArrayText(Bytes.toBytes(text)), text);
            assertEquals(text, N.stringOf(HBaseExecutor.parseLegacyByteArrayText(Bytes.toBytes(text))), text);
        }
    }

    @Test
    void untypedCellValuesAttributesAndRowKeys() throws Exception {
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
            final BinaryCellEntity read = HBaseExecutor.toEntity(Result.create(cells), BinaryCellEntity.class);
            assertArrayEquals(v, read.getOpt().get(), label);
            assertArrayEquals(v, read.getHolder().value(), label);

            assertArrayEquals(v, HBaseExecutor.toValueBytes(v), label);
            assertArrayEquals(v, HBaseExecutor.toValueBytes(ByteBuffer.wrap(v.clone())), label);
            assertArrayEquals(v, HBaseExecutor.toValueBytes(Optional.of(ByteBuffer.wrap(v.clone()))), label);
            assertArrayEquals(v, CellUtil.cloneValue(AnyPut.of("r").addColumn("f", "q", v.clone()).get("f", "q").get(0)), label);

            assertArrayEquals(v, AnyGet.of("r").setAttribute("k", Optional.of(v.clone())).getAttribute("k"), label);
            assertArrayEquals(v, AnyPut.of("r").setAttribute("k", Holder.of(v.clone())).getAttribute("k"), label);
            assertArrayEquals(v, HBaseExecutor.toRowKeyBytes(Optional.of(v.clone())), label);
        }

        assertNull(HBaseExecutor.toValueBytes(Optional.empty()));
        assertNull(HBaseExecutor.toRowKeyBytes(Optional.of(Optional.empty())));
        assertNotNull(HBaseExecutor.toRowKeyBytes(Optional.of(new byte[0])));
    }

    @Test
    void appendOfWrappedByteArrayAppendsRawBytesAndHasComparesAsMutationQueuesIt() {
        final List<byte[]> payloads = List.of(EMPTY, ONE_TWO, BIN, BRACKETS, TEXT_1_2, Bytes.toBytes("5:[1, 2]"), Bytes.toBytes("[\"5:[1, 2]\", \"3:[3]\"]"),
                Bytes.toBytes("{\"5\": \"5:[1, 2]\", \"3\": \"3:[3]\"}"), new byte[] { '[' }, Bytes.toBytes("3:null"));

        for (final byte[] value : payloads) {
            final String label = Bytes.toStringBinary(value);
            for (final Object wrapped : new Object[] { Optional.of(value.clone()), u.Optional.of(value.clone()), u.Nullable.of(value.clone()),
                    Holder.of(value.clone()), Optional.of(Holder.of(value.clone())), Optional.of(ByteBuffer.wrap(value.clone())), value.clone(),
                    ByteBuffer.wrap(value.clone()) }) {
                final AnyAppend append = AnyAppend.of("r1").addColumn("f", "q", wrapped);
                assertArrayEquals(value, queuedValue(append, "f", "q"), label + " " + wrapped.getClass().getSimpleName());
                assertTrue(append.has("f", "q", wrapped), label);
                assertTrue(append.has("f", "q", value), label);
                assertTrue(append.has("f", "q", Optional.of(value.clone())), label);
                assertTrue(append.has("f", "q", append.get("f", "q").get(0).getTimestamp(), Holder.of(value.clone())), label);
            }
        }

        assertEquals(0, queuedValue(AnyAppend.of("r1").addColumn("f", "q", Optional.empty()), "f", "q").length);
        assertEquals(0, queuedValue(AnyAppend.of("r1").addColumn("f", "q", (Object) null), "f", "q").length);
        assertArrayEquals(Bytes.toBytes("12345"), queuedValue(AnyAppend.of("r1").addColumn("f", "q", 12345), "f", "q"));
        assertArrayEquals(Bytes.toBytes("v;"), queuedValue(AnyAppend.of("r1").addColumn("f", "q", Optional.of("v;")), "f", "q"));

        final byte[] amountBytes = Bytes.toBytes("[11, 22]");
        final long amount = Bytes.toLong(amountBytes);
        final AnyIncrement increment = AnyIncrement.of("r1").addColumn("f", "q", amount);
        assertTrue(increment.has("f", "q", amountBytes));
        assertTrue(increment.has("f", "q", Optional.of(amountBytes.clone())));
        assertFalse(increment.has("f", "q", Optional.of(Bytes.toBytes(amount + 1))));

        final AnyDelete delete = AnyDelete.of("r1").addColumn("f", "q");
        assertTrue(delete.has("f", "q", EMPTY));
        assertTrue(delete.has("f", "q", Optional.of(new byte[0])));
        assertFalse(delete.has("f", "q", Optional.of(BRACKETS.clone())));

        final AnyPut put = AnyPut.of("r1").addColumn("f", "empty", Optional.of(new byte[0])).addColumn("f", "text", Holder.of(TEXT_1_2.clone()));
        assertArrayEquals(BRACKETS, queuedValue(put, "f", "empty"));
        assertArrayEquals(Bytes.toBytes(N.stringOf(TEXT_1_2)), queuedValue(put, "f", "text"));
        assertTrue(put.has("f", "empty", Optional.of(new byte[0])));
        assertTrue(put.has("f", "text", Optional.of(TEXT_1_2.clone())));
        assertFalse(put.has("f", "empty", EMPTY));
        assertFalse(put.has("f", "text", TEXT_1_2));
    }

    @Test
    void rawWrapperTypeNullValueTypeAndMismatchedEmptyWrapperSkipChecks() {
        final Result rawOptResult = Result
                .create(new Cell[] { new KeyValue(Bytes.toBytes("r1"), Bytes.toBytes("f"), Bytes.toBytes("q"), Bytes.toBytes("abc")) });
        final Optional<?> rawOpt = HBaseExecutor.toValue(rawOptResult, Optional.class);
        assertEquals(Optional.of("abc"), rawOpt);

        final ParserUtil.BeanInfo beanInfo = ParserUtil.getBeanInfo(BinaryCellEntity.class);
        assertNull(HBaseExecutor.legacyVersionedTextType(beanInfo, beanInfo.getPropInfo("name"), null));

        assertTrue(HBaseExecutor.isSkippedValue(Optional.of(Optional.empty()), N.typeOf(Integer.class)));
        assertTrue(HBaseExecutor.isSkippedValue(Optional.of(Optional.empty()), N.typeOf(String.class)));
        assertTrue(HBaseExecutor.isSkippedValue(Holder.of(Optional.empty()), Type.of("Holder<Holder<Integer>>")));
    }

    private static byte[] queuedValue(final AnyMutation<?> mutation, final String family, final String qualifier) {
        final List<Cell> cells = mutation.get(family, qualifier);
        assertEquals(1, cells.size());
        return CellUtil.cloneValue(cells.get(0));
    }

    // --- Helpers & Fixtures ---

    @FunctionalInterface
    private interface SliceFactory {
        Mutation create(Object rowKey, int rowOffset, int rowLength, long timestamp);
    }

    private record SliceCase(String name, SliceFactory actual, SliceFactory expected) {
    }

    private static List<SliceCase> sliceCases() {
        final List<SliceCase> result = new ArrayList<>();
        result.add(new SliceCase("AnyPut.of(Object, int, int)", (k, o, l, t) -> AnyPut.of(k, o, l).val(),
                (k, o, l, t) -> new Put(HBaseExecutor.toRowKeyBytes(k), o, l)));
        result.add(new SliceCase("AnyPut.of(Object, int, int, long)", (k, o, l, t) -> AnyPut.of(k, o, l, t).val(),
                (k, o, l, t) -> new Put(HBaseExecutor.toRowKeyBytes(k), o, l, t)));
        result.add(new SliceCase("AnyDelete.of(Object, int, int)", (k, o, l, t) -> AnyDelete.of(k, o, l).val(),
                (k, o, l, t) -> new Delete(HBaseExecutor.toRowKeyBytes(k), o, l)));
        result.add(new SliceCase("AnyDelete.of(Object, int, int, long)", (k, o, l, t) -> AnyDelete.of(k, o, l, t).val(),
                (k, o, l, t) -> new Delete(HBaseExecutor.toRowKeyBytes(k), o, l, t)));
        result.add(new SliceCase("AnyAppend.of(Object, int, int)", (k, o, l, t) -> AnyAppend.of(k, o, l).val(),
                (k, o, l, t) -> new Append(HBaseExecutor.toRowKeyBytes(k), o, l)));
        result.add(new SliceCase("AnyIncrement.of(Object, int, int)", (k, o, l, t) -> AnyIncrement.of(k, o, l).val(),
                (k, o, l, t) -> new Increment(HBaseExecutor.toRowKeyBytes(k), o, l)));
        return result;
    }

    private static byte[] content(final int n) {
        final byte[] bytes = new byte[n];
        for (int i = 0; i < n; i++) {
            bytes[i] = (byte) (i * 7 + 1);
        }
        return bytes;
    }

    private static Map<String, ByteBuffer> sampleBuffers() {
        final Map<String, ByteBuffer> result = new LinkedHashMap<>();
        result.put("heap", ByteBuffer.wrap(content(20)).position(3).limit(15));
        result.put("heapSliced", ByteBuffer.wrap(content(30)).position(5).slice().position(2).limit(14));
        result.put("heapReadOnly", ByteBuffer.wrap(content(20)).position(4).limit(16).asReadOnlyBuffer());

        final ByteBuffer direct = ByteBuffer.allocateDirect(20);
        direct.put(content(20)).position(6).limit(18);
        result.put("direct", direct);

        final ByteBuffer directRo = ByteBuffer.allocateDirect(20);
        directRo.put(content(20)).position(1).limit(13);
        result.put("directReadOnly", directRo.asReadOnlyBuffer());
        return result;
    }

    private static Object outcome(final SliceFactory factory, final Object rowKey, final int rowOffset, final int rowLength, final long timestamp) {
        try {
            final Mutation m = factory.create(rowKey, rowOffset, rowLength, timestamp);
            return List.of(new String(m.getRow(), java.nio.charset.StandardCharsets.ISO_8859_1), m.getTimestamp());
        } catch (final ArrayIndexOutOfBoundsException e) {
            return e.getClass().getName();
        } catch (final RuntimeException e) {
            return e.getClass().getName() + ": " + e.getMessage();
        }
    }

    private static void assertSameOutcome(final SliceCase c, final Object rowKey, final int rowOffset, final int rowLength, final long timestamp,
            final String label) {
        final int position = rowKey instanceof final ByteBuffer buf ? buf.position() : -1;
        final Object expected = outcome(c.expected(), rowKey, rowOffset, rowLength, timestamp);
        final Object actual = outcome(c.actual(), rowKey, rowOffset, rowLength, timestamp);

        assertEquals(expected, actual, c.name() + " " + label + " offset=" + rowOffset + " length=" + rowLength + " ts=" + timestamp);
        if (rowKey instanceof final ByteBuffer buf) {
            assertEquals(position, buf.position(), c.name() + " " + label);
        }
    }

    private static Throwable thrown(final Runnable r) {
        try {
            r.run();
        } catch (final Throwable e) {
            return e;
        }
        return fail("expected an exception");
    }

    private static Map<byte[], byte[]> expectedCells() {
        final Map<byte[], byte[]> cells = new LinkedHashMap<>();
        cells.put(EMPTY, Bytes.toBytes("[]"));
        cells.put(BRACKETS, Bytes.toBytes("[91, 93]"));
        cells.put(TEXT_1_2, Bytes.toBytes("[91, 49, 44, 32, 50, 93]"));
        cells.put(TEXT_OF_BRACKETS, Bytes.toBytes("[91, 57, 49, 44, 32, 57, 51, 93]"));
        cells.put(BIN, BIN);
        cells.put(ONE_TWO, ONE_TWO);
        cells.put(Bytes.toBytes("[1,2]"), Bytes.toBytes("[1,2]"));
        cells.put(new byte[] { '[' }, new byte[] { '[' });
        return cells;
    }

    private static final List<String> ESCAPED_COLUMNS = List.of("f:opt", "f:uopt", "f:nullable", "f:holder", "f:nested", "f:single", "f:list", "f:map",
            "n:payload", "n:version", "g:value");
    private static final List<String> RAW_COLUMNS = List.of("f:bare", "f:buffer", "f:optBuffer", "f:bareVersion", "f:optObject", "f:object", "n:bare");

    private static BinaryCellEntity entityOf(final byte[] v) {
        final BinaryCellEntity e = new BinaryCellEntity();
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

        final BinaryInner inner = new BinaryInner();
        inner.setPayload(Optional.of(v.clone()));
        inner.setVersion(HBaseColumn.valueOf(Holder.of(v.clone()), 9L));
        inner.setBare(v.clone());
        e.setInner(inner);

        final BinaryBox<Optional<byte[]>> box = new BinaryBox<>();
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

    private static BinaryCellEntity readBinaryCell(final String family, final String qualifier, final byte[] value) {
        return HBaseExecutor.toEntity(
                Result.create(List.<Cell> of(new KeyValue(Bytes.toBytes("r"), Bytes.toBytes(family), Bytes.toBytes(qualifier), 3L, value))),
                BinaryCellEntity.class);
    }

    private static byte[] heldBytes(final Object value) {
        Object held = value;
        while (!(held instanceof byte[])) {
            if (held instanceof Optional<?> optional) {
                held = optional.get();
            } else if (held instanceof u.Optional<?> optional) {
                held = optional.get();
            } else if (held instanceof u.Nullable<?> nullable) {
                held = nullable.get();
            } else if (held instanceof Holder<?> holder) {
                held = holder.value();
            } else {
                throw new AssertionError("not a wrapper of byte[]: " + held);
            }
        }
        return (byte[]) held;
    }

    public static class BinaryRow {
        @Id
        private byte[] id;
        public byte[] payload;

        public byte[] getId() {
            return id;
        }

        public void setId(final byte[] id) {
            this.id = id;
        }
    }

    @Data
    @NoArgsConstructor
    public static class OptBinKey {
        @Id
        private Optional<byte[]> id;
        @ColumnFamily("f")
        private Optional<byte[]> payload;
    }

    @Data
    @NoArgsConstructor
    public static class HolderBinKey {
        @Id
        private Holder<byte[]> id;
        @ColumnFamily("f")
        private Optional<byte[]> payload;
    }

    @Data
    @NoArgsConstructor
    public static class UOptionalBinKey {
        @Id
        private u.Optional<byte[]> id;
        @ColumnFamily("f")
        private Optional<byte[]> payload;
    }

    @Data
    @NoArgsConstructor
    public static class NullableBinKey {
        @Id
        private u.Nullable<byte[]> id;
        @ColumnFamily("f")
        private Optional<byte[]> payload;
    }

    @Data
    @NoArgsConstructor
    public static class DeepNestedBinKey {
        @Id
        private Optional<Holder<u.Optional<byte[]>>> id;
        @ColumnFamily("f")
        private Optional<byte[]> payload;
    }

    @Data
    @NoArgsConstructor
    public static class NestedBinKeyHolder {
        @Id
        private Holder<u.Optional<byte[]>> id;
        @ColumnFamily("f")
        private String name;
    }

    @Data
    @NoArgsConstructor
    public static class BufferKeyEntity {
        @Id
        private Optional<ByteBuffer> id;
        @ColumnFamily("f")
        private String name;
    }

    @Data
    @NoArgsConstructor
    public static class BinaryBlobEntity {
        @Id
        private Optional<byte[]> id;
        @ColumnFamily("f")
        private Optional<byte[]> optBytes;
        @ColumnFamily("f")
        private Optional<ByteBuffer> optBuffer;
        @ColumnFamily("f")
        private u.Optional<byte[]> wrappedBytes;
        @ColumnFamily("f")
        private u.Nullable<ByteBuffer> nullableBuffer;
        @ColumnFamily("f")
        private Holder<byte[]> holderBytes;
        @ColumnFamily("f")
        private Optional<Optional<byte[]>> nested;
        @ColumnFamily("f")
        private Optional<byte[]> emptyBytes;
        @ColumnFamily("f")
        private Optional<byte[]> absent;
        @ColumnFamily("f")
        private Optional<String> text;
        @ColumnFamily("f")
        private List<HBaseColumn<Holder<byte[]>>> versions;
    }

    @Data
    @NoArgsConstructor
    public static class EmptyInnerBinaryEntity {
        @Id
        private String id;
        @ColumnFamily("f")
        private Optional<Optional<byte[]>> optOfEmpty;
        @ColumnFamily("f")
        private Holder<Optional<byte[]>> holderOfEmpty;
        @ColumnFamily("f")
        private HBaseColumn<Holder<byte[]>> nullVersion;
        @ColumnFamily("f")
        private Optional<byte[]> emptyArray;
        @ColumnFamily("f")
        private Holder<byte[]> holderOfEmptyArray;
    }

    @Data
    @NoArgsConstructor
    public static class BinaryInner {
        private Optional<byte[]> payload;
        private HBaseColumn<Holder<byte[]>> version;
        private byte[] bare;
    }

    @Data
    @NoArgsConstructor
    public static class BinaryBox<T> {
        private T value;
    }

    @Data
    @NoArgsConstructor
    public static class BinaryCellEntity {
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
        private BinaryInner inner;
        @ColumnFamily("g")
        private BinaryBox<Optional<byte[]>> box;
    }
}
