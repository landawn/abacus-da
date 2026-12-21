package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.List;

import org.apache.hadoop.hbase.ByteBufferKeyValue;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.WrongRowIOException;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;

class HBaseCellBoundaryTest {
    private static final byte[] ROW = Bytes.toBytes("row");
    private static final byte[] FAMILY = Bytes.toBytes("payload");
    private static final byte[] VALUE = Bytes.toBytes(42L);

    @Test
    void prebuiltCellsCannotQueueNegativeTimestamps() throws Exception {
        final Cell invalid = new KeyValue(ROW, FAMILY, null, -1L, VALUE);
        final Cell invalidDelete = new KeyValue(ROW, FAMILY, null, -1L, KeyValue.Type.DeleteFamily);
        final AnyPut put = AnyPut.of(ROW);
        final AnyDelete delete = AnyDelete.of(ROW).addFamily("existing");
        final AnyIncrement increment = AnyIncrement.of(ROW);
        final AnyAppend append = AnyAppend.of(ROW);

        assertThrows(IllegalArgumentException.class, () -> put.add(invalid));
        assertThrows(IllegalArgumentException.class, () -> delete.add(invalidDelete));
        assertThrows(IllegalArgumentException.class, () -> increment.add(invalid));
        assertThrows(IllegalArgumentException.class, () -> append.add(invalid));
        assertTrue(put.isEmpty());
        assertEquals(1, delete.size());
        assertTrue(increment.isEmpty());
        assertTrue(append.isEmpty());

        assertEquals(1, put.add(new KeyValue(ROW, FAMILY, null, 0L, VALUE)).size());
        assertThrows(WrongRowIOException.class, () -> AnyPut.of("other").add(invalid));
        assertThrows(WrongRowIOException.class, () -> AnyDelete.of("other").add(invalidDelete));
        assertThrows(WrongRowIOException.class, () -> AnyIncrement.of("other").add(invalid));
    }

    @Test
    void binaryReadsCopyOnlyTheCellSlicesAndDetachFromTheDriverBuffer() {
        final KeyValue kv = new KeyValue(ROW, FAMILY, null, VALUE);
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
        final BinaryRow row = HBaseExecutor.toEntity(result, BinaryRow.class);
        final ByteBuffer value = HBaseExecutor.toEntity(result, ByteBuffer.class);
        buffer.put(cell.getRowPosition(), (byte) 0);
        buffer.put(cell.getValuePosition(), (byte) 1);

        assertArrayEquals(ROW, row.getId());
        assertArrayEquals(VALUE, row.payload);
        assertEquals(ByteBuffer.wrap(VALUE), value);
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
}
