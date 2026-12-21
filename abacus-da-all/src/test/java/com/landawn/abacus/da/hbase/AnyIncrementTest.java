/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.TestBase;

/**
 * Pure unit tests for {@link AnyIncrement} (no live HBase). Exercises factory
 * methods and the fluent builder API.
 */
public class AnyIncrementTest extends TestBase {

    // Construction and configuration

    @Test
    public void testOf_familyMapConstructorValidatesTimestampAndPreservesExistingCells() {
        final byte[] row = Bytes.toBytes("row");
        final byte[] family = Bytes.toBytes("cf");
        final Cell cell = new KeyValue(row, family, Bytes.toBytes("q"), 42L, Bytes.toBytes(1L));
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        familyMap.put(family, List.of(cell));

        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(row, -1L, familyMap));
        final AnyIncrement increment = AnyIncrement.of(row, 0L, familyMap);

        assertEquals(0L, increment.getTimestamp());
        assertSame(familyMap, increment.val().getFamilyCellMap());
        assertSame(cell, increment.val().getFamilyCellMap().get(family).get(0));
        assertEquals(42L, cell.getTimestamp());
        assertThrows(IllegalArgumentException.class, () -> increment.setTimestamp(-1L));
    }

    // Factories and insert operations

    @Test
    public void testAddColumn_byteArray() {
        AnyIncrement inc = AnyIncrement.of("row").addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), 5L);
        assertTrue(inc.hasFamilies());
    }

    @Test
    public void testAddColumn_chaining() {
        AnyIncrement inc = AnyIncrement.of("row").addColumn("cf", "q1", 1L).addColumn("cf", "q2", 2L).addColumn("cf2", "q3", 3L);
        Map<byte[], NavigableMap<byte[], Long>> map = inc.getFamilyMapOfLongs();
        assertEquals(2, map.size());
    }

    @Test
    public void testAddColumn_negativeAmount_decrement() {
        AnyIncrement inc = AnyIncrement.of("row").addColumn("cf", "q", -3L);
        assertTrue(inc.hasFamilies());
    }

    // addColumn variants

    @Test
    public void testAddColumn_string_returnsSelf() {
        AnyIncrement inc = AnyIncrement.of("row");
        AnyIncrement returned = inc.addColumn("cf", "q", 1L);
        assertSame(inc, returned);
        assertTrue(inc.hasFamilies());
    }

    @Test
    public void testHasFamilies_afterAddColumn_returnsTrue() {
        AnyIncrement inc = AnyIncrement.of("row").addColumn("cf", "q", 1L);
        assertTrue(inc.hasFamilies());
    }

    // Updates and deletes

    @Test
    public void testEquals_nonAnyIncrementObject_returnsFalse() {
        AnyIncrement inc = AnyIncrement.of("row");
        assertFalse(inc.equals("not an AnyIncrement"));
        assertFalse(inc.equals(null));
    }

    // hasFamilies and getFamilyMapOfLongs

    @Test
    public void testHasFamilies_emptyIncrement_returnsFalse() {
        AnyIncrement inc = AnyIncrement.of("row");
        assertFalse(inc.hasFamilies());
    }

    @Test
    public void testHashCode_andEquals_identityBasedOnWrappedIncrement() {
        AnyIncrement inc1 = AnyIncrement.of("row");
        AnyIncrement inc2 = AnyIncrement.of("row");
        assertEquals(System.identityHashCode(inc1.val()), inc1.hashCode());
        assertFalse(inc1.equals(inc2));
        assertTrue(inc1.equals(inc1));
    }

    @Test
    public void testOf_byteArrayWithOffsetAndLength() {
        byte[] data = Bytes.toBytes("abcdefgh");
        AnyIncrement inc = AnyIncrement.of(data, 1, 3);
        assertArrayEquals(Bytes.toBytes("bcd"), inc.getRow());
    }

    @Test
    public void testOf_copyExistingIncrement() {
        Increment original = new Increment(Bytes.toBytes("orig"));
        original.addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L);

        AnyIncrement copy = AnyIncrement.of(original);

        assertNotNull(copy);
        assertNotSame(original, copy.val());
        assertArrayEquals(Bytes.toBytes("orig"), copy.getRow());
        assertTrue(copy.hasFamilies());
    }

    @Test
    public void testOf_copyExistingIncrement_preservesAttributesPriorityAndDurability() throws IOException {
        Increment orig = new Increment(Bytes.toBytes("k"));
        orig.setDurability(Durability.SKIP_WAL);
        orig.setTTL(5L);
        orig.setTimeRange(1L, 2L);
        orig.setReturnResults(false);
        orig.setPriority(7);
        orig.setAttribute("trace", Bytes.toBytes("t"));

        AnyIncrement copy = AnyIncrement.of(orig);

        assertEquals(5L, copy.getTTL());
        assertEquals(1L, copy.getTimeRange().getMin());
        assertEquals(2L, copy.getTimeRange().getMax());
        assertFalse(copy.isReturnResults());
        assertEquals(7, copy.getPriority());
        assertArrayEquals(Bytes.toBytes("t"), copy.getAttribute("trace"));
        assertEquals(Durability.SKIP_WAL, copy.getDurability());
        copy.setDurability(Durability.SYNC_WAL);
        assertEquals(Durability.SYNC_WAL, copy.getDurability());
        assertEquals(Durability.SKIP_WAL, orig.getDurability());
    }

    // Copy independence

    @Test
    public void testOf_copyExistingIncrement_isIndependent() {
        Increment orig = new Increment(Bytes.toBytes("k"));
        orig.addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L);
        AnyIncrement copy = AnyIncrement.of(orig);
        copy.addColumn("cf2", "q2", 2L);

        assertEquals(2, copy.getFamilyMapOfLongs().size());
        // Original increment should still have only 1 family
        assertEquals(1, orig.getFamilyMapOfLongs().size());
    }

    // setAttribute

    @Test
    public void testSetAttribute_andGetter() {
        AnyIncrement inc = AnyIncrement.of("row").setAttribute("trace_id", Bytes.toBytes("trace-1"));
        assertArrayEquals(Bytes.toBytes("trace-1"), inc.getAttribute("trace_id"));
    }

    @Test
    public void testSetAttribute_nullValue_doesNotThrow() {
        AnyIncrement inc = AnyIncrement.of("row");
        inc.setAttribute("k", null);
        // After setting null, retrieved value should be null
        assertEquals(null, inc.getAttribute("k"));
    }

    // Mutation inherited: durability, timestamp, TTL

    @Test
    public void testSetDurability_andGetter() {
        AnyIncrement inc = AnyIncrement.of("row").setDurability(Durability.SKIP_WAL);
        assertEquals(Durability.SKIP_WAL, inc.getDurability());
    }

    // setReturnResults / isReturnResults

    @Test
    public void testSetReturnResults_false_andGetter() {
        AnyIncrement inc = AnyIncrement.of("row").setReturnResults(false);
        assertFalse(inc.isReturnResults());
    }

    @Test
    public void testSetReturnResults_true_andGetter() {
        AnyIncrement inc = AnyIncrement.of("row").setReturnResults(true);
        assertTrue(inc.isReturnResults());
    }

    // Time range

    @Test
    public void testSetTimeRange_andGetter() {
        AnyIncrement inc = AnyIncrement.of("row").setTimeRange(100L, 200L);
        TimeRange range = inc.getTimeRange();
        assertNotNull(range);
        assertEquals(100L, range.getMin());
        assertEquals(200L, range.getMax());
    }

    @Test
    public void testSetTimeRange_invalidRange_throws() {
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of("row").setTimeRange(200L, 100L));
    }

    @Test
    public void testSetTimestamp_andGetter() {
        AnyIncrement inc = AnyIncrement.of("row").setTimestamp(42L);
        assertEquals(42L, inc.getTimestamp());
    }

    @Test
    public void testSetTTL_andGetter() {
        AnyIncrement inc = AnyIncrement.of("row").setTTL(86_400_000L);
        assertEquals(86_400_000L, inc.getTTL());
    }

    // val()

    @Test
    public void testVal_returnsUnderlyingIncrement() {
        AnyIncrement inc = AnyIncrement.of("row");
        Increment underlying = inc.val();
        assertNotNull(underlying);
        assertArrayEquals(Bytes.toBytes("row"), underlying.getRow());
    }

    // Queries and results

    @Test
    public void testGetFamilyMapOfLongs_emptyByDefault() {
        AnyIncrement inc = AnyIncrement.of("row");
        Map<byte[], NavigableMap<byte[], Long>> map = inc.getFamilyMapOfLongs();
        assertNotNull(map);
        assertEquals(0, map.size());
    }

    @Test
    public void testGetFamilyMapOfLongs_returnsAmounts() {
        AnyIncrement inc = AnyIncrement.of("row").addColumn("cf", "q", 7L);
        Map<byte[], NavigableMap<byte[], Long>> map = inc.getFamilyMapOfLongs();
        assertEquals(1, map.size());
        NavigableMap<byte[], Long> col = map.get(Bytes.toBytes("cf"));
        assertNotNull(col);
        assertEquals(Long.valueOf(7L), col.get(Bytes.toBytes("q")));
    }

    // Resource lifecycle

    /**
     * Unlike {@code AnyAppend.add(Cell)}, the wrapped {@code Increment} reports a row mismatch with
     * an {@code IOException}; the cell is not queued.
     */
    @Test
    public void testAdd_cellWithDifferentRow_throwsIOException() {
        Cell cell = new KeyValue(Bytes.toBytes("other-row"), Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes(1L));
        AnyIncrement inc = AnyIncrement.of("row");

        assertThrows(IOException.class, () -> inc.add(cell));
        assertEquals(0, inc.size());
    }

    // Additional contracts

    @Test
    public void testAdd_cellWithEmptyFamily_throwsIae() {
        Cell cell = new KeyValue(Bytes.toBytes("row"), new byte[0], Bytes.toBytes("q"), Bytes.toBytes(1L));
        AnyIncrement inc = AnyIncrement.of("row");

        assertThrows(IllegalArgumentException.class, () -> inc.add(cell));
        assertEquals(0, inc.size());
    }

    @Test
    public void testAdd_matchingCell_returnsSelfAndQueuesAmount() throws IOException {
        Cell cell = new KeyValue(Bytes.toBytes("row"), Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes(3L));
        AnyIncrement inc = AnyIncrement.of("row");

        assertSame(inc, inc.add(cell));
        assertEquals(Long.valueOf(3L), inc.getFamilyMapOfLongs().get(Bytes.toBytes("cf")).get(Bytes.toBytes("q")));
    }

    /**
     * {@code AnyIncrement.add(Cell)} validates the cell up front, so a {@code null} cell is rejected
     * with an {@code IllegalArgumentException} -- the same contract as {@code AnyPut}/{@code AnyDelete}/
     * {@code AnyAppend.add(Cell)}.
     */
    @Test
    public void testAdd_nullCell_throwsIae() {
        AnyIncrement inc = AnyIncrement.of("row");
        assertThrows(IllegalArgumentException.class, () -> inc.add((Cell) null));
        assertEquals(0, inc.size());
    }

    // equals, hashCode, toString

    @Test
    public void testEquals_sameInstance() {
        AnyIncrement inc = AnyIncrement.of("row");
        assertEquals(inc, inc);
    }

    @Test
    public void testOf_byteArrayRowKey() {
        byte[] row = Bytes.toBytes("row-bytes");
        AnyIncrement inc = AnyIncrement.of(row);
        assertArrayEquals(row, inc.getRow());
    }

    /**
     * A {@code null} row key, family map or source {@code Increment} is rejected with an
     * {@code IllegalArgumentException} by every {@code of(...)} overload (previously some overloads
     * leaked HBase's {@code NullPointerException}).
     */
    @Test
    public void testOf_nullArguments_throwIae() {
        final java.util.NavigableMap<byte[], java.util.List<Cell>> familyMap = new java.util.TreeMap<>(Bytes.BYTES_COMPARATOR);
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((Object) null));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((byte[]) null));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((byte[]) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((Object) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((byte[]) null, 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(Bytes.toBytes("r"), 1L, null));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((org.apache.hadoop.hbase.client.Increment) null));
    }

    // Factory methods

    @Test
    public void testOf_stringRowKey() {
        AnyIncrement inc = AnyIncrement.of("row-1");
        assertNotNull(inc);
        assertArrayEquals(Bytes.toBytes("row-1"), inc.getRow());
    }

    @Test
    public void testOf_withTimestampAndFamilyMap() {
        long ts = 1L;
        NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        AnyIncrement inc = AnyIncrement.of(Bytes.toBytes("row"), ts, familyMap);
        assertArrayEquals(Bytes.toBytes("row"), inc.getRow());
        assertEquals(ts, inc.getTimestamp());
    }

    @Test
    public void testToString_notNull() {
        AnyIncrement inc = AnyIncrement.of("row").addColumn("cf", "q", 1L);
        String s = inc.toString();
        assertNotNull(s);
    }

    @Test
    public void testVal_consistentAcrossCalls() {
        AnyIncrement inc = AnyIncrement.of("row");
        assertSame(inc.val(), inc.val());
    }

    // ---- 2026-10-20 sliceF ----

    /** Pins the of(byte[]) doc: getRow() is a copy of keyBytes, not keyBytes itself. */
    @Test
    public void testOf_byteArrayRowKey_rowIsACopyOfTheArray_sliceF() {
        final byte[] keyBytes = Bytes.toBytes("counter_row_123");
        final AnyIncrement increment = AnyIncrement.of(keyBytes).addColumn("metrics", "hits", 1L);

        keyBytes[0] = 'X';

        assertNotSame(keyBytes, increment.getRow());
        assertArrayEquals(Bytes.toBytes("counter_row_123"), increment.getRow());
        assertArrayEquals(Bytes.toBytes("counter_row_123"), increment.val().getRow());
    }

    // ---- 2026-10-24 r2 sliceO ----

    /**
     * of(Object) with an empty value wrapper (no row-key bytes) failed with a NullPointerException on row.length inside
     * Increment(byte[]); it now throws IllegalArgumentException, as the sliced of(Object, int, int) already did (guard).
     */
    @Test
    public void testOf_emptyValueWrapperRowKey_throwsIllegalArgumentException_r2sliceO() {
        final Object emptyOptional = java.util.Optional.empty();

        org.junit.jupiter.api.Assertions.assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(emptyOptional)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(com.landawn.abacus.util.Holder.of(null))),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(emptyOptional, 0, 1)),
                () -> assertArrayEquals(Bytes.toBytes("k"), AnyIncrement.of(java.util.Optional.of("k")).getRow()));
    }

    // ---- 2026-10-27 sliceO ----

    /**
     * Increment.addColumn registers the family's cell list before it builds the cell, so an addColumn that failed there (a family over
     * 127 bytes) left an empty family entry behind: hasFamilies() was true without a cell, and HBase's client check that rejects an
     * increment without columns let it through. Both overloads now remove the entry the failed call added; a family that existed
     * before the call keeps its cells.
     */
    @Test
    public void testAddColumn_failedAddLeavesNoEmptyFamily_sliceO() {
        final String longFamily = "f".repeat(128);
        final AnyIncrement byString = AnyIncrement.of("r");
        final AnyIncrement byBytes = AnyIncrement.of("r");
        final AnyIncrement withOtherFamily = AnyIncrement.of("r").addColumn("cf", "q", 1L);
        final AnyIncrement withSameFamily = AnyIncrement.of("r");
        withSameFamily.getFamilyCellMap().put(Bytes.toBytes(longFamily), new java.util.ArrayList<>());

        org.junit.jupiter.api.Assertions.assertAll(() -> {
            assertThrows(IllegalArgumentException.class, () -> byString.addColumn(longFamily, "q", 1L));
            assertFalse(byString.hasFamilies());
            assertEquals(0, byString.numFamilies());
            assertTrue(byString.getFamilyMapOfLongs().isEmpty());
        }, () -> {
            assertThrows(IllegalArgumentException.class, () -> byBytes.addColumn(Bytes.toBytes(longFamily), Bytes.toBytes("q"), 1L));
            assertFalse(byBytes.hasFamilies());
            assertTrue(byBytes.isEmpty());
        }, () -> {
            assertThrows(IllegalArgumentException.class, () -> withOtherFamily.addColumn(longFamily, "q", 2L));
            assertEquals(1, withOtherFamily.numFamilies());
            assertEquals(1L, withOtherFamily.getFamilyMapOfLongs().get(Bytes.toBytes("cf")).get(Bytes.toBytes("q")));
        }, () -> {
            assertThrows(IllegalArgumentException.class, () -> withSameFamily.addColumn(longFamily, "q", 2L));
            assertTrue(withSameFamily.hasFamilies());
        }, () -> {
            final AnyIncrement nullFamily = AnyIncrement.of("r");
            assertThrows(IllegalArgumentException.class, () -> nullFamily.addColumn((String) null, "q", 1L));
            assertFalse(nullFamily.hasFamilies());
        });
    }

    /** Pins the getFamilyMapOfLongs doc: a qualifier queued twice appears once with its last amount, while size() counts both cells. */
    @Test
    public void testGetFamilyMapOfLongs_qualifierQueuedTwiceKeepsLastAmount_sliceO() {
        final AnyIncrement increment = AnyIncrement.of("r").addColumn("cf", "q", 1L).addColumn("cf", "q", 5L);
        final NavigableMap<byte[], Long> amounts = increment.getFamilyMapOfLongs().get(Bytes.toBytes("cf"));

        assertEquals(2, increment.size());
        assertEquals(1, amounts.size());
        assertEquals(5L, amounts.get(Bytes.toBytes("q")));
    }

    /**
     * Pins the of(byte[], long, NavigableMap) familyMap doc: the map is retained, so a naturally ordered map makes every later family
     * lookup (addColumn, has, get) throw ClassCastException, while a Bytes.BYTES_COMPARATOR map works.
     */
    @Test
    public void testOf_familyMapOrdering_naturalOrderThrowsClassCastException_sliceO() {
        final byte[] row = Bytes.toBytes("r");
        final AnyIncrement natural = AnyIncrement.of(row, 1L, new TreeMap<>());
        final AnyIncrement ordered = AnyIncrement.of(row, 1L, new TreeMap<>(Bytes.BYTES_COMPARATOR));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertThrows(ClassCastException.class, () -> natural.addColumn("cf", "q", 1L)),
                () -> assertThrows(ClassCastException.class, () -> natural.has("cf", "q")),
                () -> assertThrows(ClassCastException.class, () -> natural.get("cf", "q")), () -> assertEquals(1, ordered.addColumn("cf", "q", 1L).size()));
    }

    // ---- 2026-10-27 r2O ----

    /**
     * The failed-add cleanup must never throw by itself: on a naturally ordered family map (accepted by of(byte[], long,
     * NavigableMap)) a null family is still rejected by HBase's own check with IllegalArgumentException, as before the cleanup
     * existed, not with a NullPointerException from a family lookup made before the add. The cleanup also works on a family map
     * that is not a TreeMap.
     */
    @Test
    public void testAddColumn_cleanupDoesNotPreemptHBaseArgumentChecks_r2O() {
        final byte[] row = Bytes.toBytes("r");
        final AnyIncrement natural = AnyIncrement.of(row, 1L, new TreeMap<>());
        final AnyIncrement skipList = AnyIncrement.of(row, 1L, new java.util.concurrent.ConcurrentSkipListMap<>(Bytes.BYTES_COMPARATOR));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertThrows(IllegalArgumentException.class, () -> natural.addColumn((String) null, "q", 1L)),
                () -> assertThrows(IllegalArgumentException.class, () -> natural.addColumn((byte[]) null, Bytes.toBytes("q"), 1L)), () -> {
                    assertThrows(IllegalArgumentException.class, () -> skipList.addColumn("f".repeat(128), "q", 1L));
                    assertFalse(skipList.hasFamilies());
                    assertEquals(1, skipList.addColumn("cf", "q", 1L).size());
                    assertEquals(1, skipList.numFamilies());
                });
    }

    @Test
    public void testAdd_cellRejectsDeleteMarkerAndOversizedFamilyWhilePreservingWrongRowPrecedence() {
        final byte[] row = Bytes.toBytes("row");
        final AnyIncrement inc = AnyIncrement.of(row);

        final Cell deleteMarker = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, KeyValue.Type.DeleteColumn, Bytes.toBytes(1L));
        assertThrows(IllegalArgumentException.class, () -> inc.add(deleteMarker));
        assertTrue(inc.isEmpty());

        final Cell wrongRowDelete = new KeyValue(Bytes.toBytes("other"), Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, KeyValue.Type.DeleteColumn,
                Bytes.toBytes(1L));
        assertThrows(org.apache.hadoop.hbase.client.WrongRowIOException.class, () -> inc.add(wrongRowDelete));

        final Cell oversizedFamily = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, Bytes.toBytes(1L)) {
            @Override
            public byte getFamilyLength() {
                return (byte) 128;
            }
        };
        final IllegalArgumentException familyEx = assertThrows(IllegalArgumentException.class, () -> inc.add(oversizedFamily));
        assertEquals("Family > " + Byte.MAX_VALUE, familyEx.getMessage());
    }
}
