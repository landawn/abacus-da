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

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.ClientUtil;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.TestBase;

class HBaseReview20261118Test extends TestBase {

    @Test
    public void testCreateScanFromCursorWithNullRowStartsUnbounded() {
        // HBase's Scan.createScanFromCursor leaves a null start row for a null cursor row; AnyScan normalizes it to
        // EMPTY_START_ROW (HBase's synchronous scanner tests Bytes.equals(row, EMPTY_START_ROW) for an unbounded start).
        final AnyScan scan = AnyScan.createScanFromCursor(ClientUtil.createCursor(null));

        assertNotNull(scan.getStartRow());
        assertEquals(0, scan.getStartRow().length);
        assertTrue(scan.includeStartRow());

        final byte[] row = Bytes.toBytes("r5");
        final AnyScan resumed = AnyScan.createScanFromCursor(ClientUtil.createCursor(row));
        assertArrayEquals(row, resumed.getStartRow());
        assertTrue(resumed.includeStartRow());
    }

    @Test
    public void testSlicedGetFromByteBufferRejectsBadLengthAndRange() {
        final ByteBuffer buf = ByteBuffer.wrap(Bytes.toBytes("abcdef"));

        assertThrows(IllegalArgumentException.class, () -> AnyGet.of(buf, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of(ByteBuffer.allocate(HConstants.MAX_ROW_LENGTH + 1), 0, HConstants.MAX_ROW_LENGTH + 1));
        assertThrows(NegativeArraySizeException.class, () -> AnyGet.of(buf, 0, -1));
        assertThrows(ArrayIndexOutOfBoundsException.class, () -> AnyGet.of(buf, 4, 3));
        assertThrows(ArrayIndexOutOfBoundsException.class, () -> AnyGet.of(buf, -1, 2));
        assertThrows(ArrayIndexOutOfBoundsException.class, () -> AnyGet.of(buf, 7, 1));

        // The remaining bytes, not the backing array, bound the slice.
        buf.position(3);
        assertThrows(ArrayIndexOutOfBoundsException.class, () -> AnyGet.of(buf, 1, 3));
        assertEquals(3, buf.position());
    }

    @Test
    public void testSlicedGetFromReadOnlyAndOffsetByteBuffers() {
        final byte[] bytes = Bytes.toBytes("0123456789");

        // read-only heap buffer: hasArray() is false, so the slice is read through a duplicate
        final ByteBuffer readOnly = ByteBuffer.wrap(bytes).asReadOnlyBuffer();
        readOnly.position(2);
        assertFalse(readOnly.hasArray());
        assertArrayEquals(Bytes.toBytes("345"), AnyGet.of(readOnly, 1, 3).getRow());
        assertEquals(2, readOnly.position());

        // direct buffer
        final ByteBuffer direct = ByteBuffer.allocateDirect(bytes.length).put(bytes);
        direct.position(4);
        assertArrayEquals(Bytes.toBytes("56"), AnyGet.of(direct, 1, 2).getRow());
        assertEquals(4, direct.position());

        // sliced heap buffer with a non-zero arrayOffset, read at a non-zero position
        final ByteBuffer sliced = ByteBuffer.wrap(bytes, 3, 7).slice();
        assertEquals(3, sliced.arrayOffset());
        sliced.position(1);
        assertArrayEquals(Bytes.toBytes("567"), AnyGet.of(sliced, 1, 3).getRow());
        assertEquals(1, sliced.position());

        // the whole remaining range
        assertArrayEquals(Bytes.toBytes("456789"), AnyGet.of(sliced, 0, 6).getRow());
    }

    @Test
    public void testMutationGetAndHasDoNotRewriteNullFamilyEntry() {
        final AnyPut put = AnyPut.of("r").addColumn("cf", "q", 5L, "v");
        final byte[] nf = Bytes.toBytes("nf");
        put.getFamilyCellMap().put(nf, null);

        assertFalse(put.has("nf", "q"));
        assertTrue(put.getFamilyCellMap().containsKey(nf));
        assertNull(put.getFamilyCellMap().get(nf));

        // every has(...) overload (with timestamp, value, timestamp and value; String and byte[] forms) leaves the entry as it is
        for (final java.util.function.Predicate<AnyPut> has : allHasOverloads("nf")) {
            assertFalse(has.test(put));
            assertTrue(put.getFamilyCellMap().containsKey(nf));
            assertNull(put.getFamilyCellMap().get(nf));
        }

        assertTrue(put.get("nf", "q").isEmpty());
        assertTrue(put.get(nf, Bytes.toBytes("q")).isEmpty());
        assertNull(put.getFamilyCellMap().get(nf));

        assertTrue(put.has("cf", "q"));
        assertEquals(1, put.get("cf", "q").size());

        for (final java.util.function.Predicate<AnyPut> has : allHasOverloads("cf")) {
            assertTrue(has.test(put));
        }
    }

    // Every has(...) overload of AnyMutation, each matching the cell (family, "q", ts 5, value "v") when the family holds it.
    private static List<java.util.function.Predicate<AnyPut>> allHasOverloads(final String family) {
        final byte[] f = Bytes.toBytes(family);
        final byte[] q = Bytes.toBytes("q");
        final byte[] v = Bytes.toBytes("v");

        return List.of(p -> p.has(family, "q"), p -> p.has(family, "q", 5L), p -> p.has(family, "q", (Object) "v"), p -> p.has(family, "q", 5L, (Object) "v"),
                p -> p.has(f, q), p -> p.has(f, q, 5L), p -> p.has(f, q, v), p -> p.has(f, q, 5L, v));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testMutationGetAndHasOnUnmodifiableFamilyMap() {
        final byte[] cf = Bytes.toBytes("cf");
        final byte[] q = Bytes.toBytes("q");
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        familyMap.put(cf, null);

        final Put nativePut = new Put(Bytes.toBytes("r2"));
        nativePut.setFamilyCellMap(Collections.unmodifiableNavigableMap(familyMap));
        final AnyPut wrapped = AnyPut.create(List.of(nativePut)).get(0);

        assertFalse(wrapped.has("cf", "q"));
        assertFalse(wrapped.has(cf, q));

        // every has(...) overload reads the unmodifiable map without trying to insert a cell list (UnsupportedOperationException)
        for (final java.util.function.Predicate<AnyPut> has : allHasOverloads("cf")) {
            assertFalse(has.test(wrapped));
        }

        for (final java.util.function.Predicate<AnyPut> has : allHasOverloads("other")) {
            assertFalse(has.test(wrapped));
        }

        assertTrue(wrapped.get("cf", "q").isEmpty());
        assertTrue(wrapped.get(cf, q).isEmpty());
        assertFalse(wrapped.has("other", "q"));
        assertTrue(wrapped.get("other", "q").isEmpty());
        assertNull(wrapped.getFamilyCellMap().get(cf));
    }

    @Test
    public void testAnyGetToStringNullPointerOnlyForNullColumnFamilyTimeRange() {
        final AnyGet get = AnyGet.of("row1").addFamily("cf").setColumnFamilyTimeRange("cf", 0L, 10L);
        assertTrue(get.toString().contains("row1"));

        get.getColumnFamilyTimeRange().put(Bytes.toBytes("cf2"), null);
        assertThrows(NullPointerException.class, get::toString);
    }
}
