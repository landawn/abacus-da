/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.TestBase;

/**
 * Pure unit tests for {@link AnyAppend} (no live HBase). Exercises factory
 * methods, fluent builder API, and accessors inherited from {@link AnyMutation}.
 */
public class AnyAppendTest extends TestBase {

    // Construction and configuration

    @Test
    public void testOf_familyMapConstructorValidatesTimestampAndPreservesExistingCells() {
        final byte[] row = Bytes.toBytes("row");
        final byte[] family = Bytes.toBytes("cf");
        final Cell cell = new KeyValue(row, family, Bytes.toBytes("q"), 42L, Bytes.toBytes("value"));
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        familyMap.put(family, List.of(cell));

        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(row, -1L, familyMap));
        final AnyAppend append = AnyAppend.of(row, 0L, familyMap);

        assertEquals(0L, append.getTimestamp());
        assertSame(familyMap, append.val().getFamilyCellMap());
        assertSame(cell, append.val().getFamilyCellMap().get(family).get(0));
        assertEquals(42L, cell.getTimestamp());
        assertThrows(IllegalArgumentException.class, () -> append.setTimestamp(-1L));
    }

    // Factories and insert operations

    @Test
    public void testAddColumn_byteArray() {
        AnyAppend a = AnyAppend.of("row").addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        assertTrue(a.has("cf", "q"));
    }

    @Test
    public void testAddColumn_chainingAddsMultipleCells() {
        AnyAppend a = AnyAppend.of("row").addColumn("cf", "q1", "v1").addColumn("cf", "q2", "v2");
        assertEquals(2, a.size());
        assertEquals(1, a.numFamilies());
    }

    @Test
    public void testAddColumn_nonStringValue_doesNotThrow() {
        assertDoesNotThrow(() -> AnyAppend.of("row").addColumn("cf", "q", 12345));
    }

    // addColumn variants

    @Test
    public void testAddColumn_string_returnsSelf() {
        AnyAppend a = AnyAppend.of("row");
        AnyAppend returned = a.addColumn("cf", "q", "v");
        assertSame(a, returned);
        assertTrue(a.has("cf", "q"));
    }

    @Test
    public void testEquals_nonAnyAppendObject_returnsFalse() {
        AnyAppend a = AnyAppend.of("row");
        assertFalse(a.equals("not an AnyAppend"));
        assertFalse(a.equals(null));
    }

    @Test
    public void testGetFamilyCellMap_afterAddColumn() {
        AnyAppend a = AnyAppend.of("row").addColumn("cf1", "q1", "v1").addColumn("cf2", "q2", "v2");
        NavigableMap<byte[], List<Cell>> map = a.getFamilyCellMap();
        assertEquals(2, map.size());
    }

    @Test
    public void testHashCode_matchesUnderlyingAppend() {
        AnyAppend a = AnyAppend.of("row");
        assertEquals(a.val().hashCode(), a.hashCode());
    }

    @Test
    public void testOf_copyExistingAppend() {
        Append original = new Append(Bytes.toBytes("orig"));
        original.addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));

        AnyAppend copy = AnyAppend.of(original);

        assertNotNull(copy);
        assertNotSame(original, copy.val());
        assertArrayEquals(Bytes.toBytes("orig"), copy.getRow());
        assertTrue(copy.has("cf", "q"));
    }

    @Test
    public void testOf_copyExistingAppend_preservesAttributesPriorityAndDurability() {
        Append orig = new Append(Bytes.toBytes("k"));
        orig.setDurability(Durability.SKIP_WAL);
        orig.setTTL(5L);
        orig.setTimeRange(1L, 2L);
        orig.setReturnResults(false);
        orig.setPriority(7);
        orig.setAttribute("trace", Bytes.toBytes("t"));

        AnyAppend copy = AnyAppend.of(orig);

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
    public void testOf_copyExistingAppend_isIndependent() {
        Append orig = new Append(Bytes.toBytes("k"));
        orig.addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q1"), Bytes.toBytes("v1"));
        AnyAppend copy = AnyAppend.of(orig);

        copy.addColumn("cf", "q2", "v2");
        assertTrue(copy.has("cf", "q2"));
        assertFalse(orig.has(Bytes.toBytes("cf"), Bytes.toBytes("q2")));
    }

    // val()

    @Test
    public void testVal_returnsUnderlyingAppend() {
        AnyAppend a = AnyAppend.of("row");
        Append underlying = a.val();
        assertNotNull(underlying);
        assertArrayEquals(Bytes.toBytes("row"), underlying.getRow());
    }

    // Updates and deletes

    @Test
    public void testOf_byteArrayWithOffsetAndLength() {
        byte[] data = Bytes.toBytes("abcdefgh");
        AnyAppend a = AnyAppend.of(data, 1, 3);
        assertArrayEquals(Bytes.toBytes("bcd"), a.getRow());
    }

    // setAttribute

    @Test
    public void testSetAttribute_andGetter() {
        AnyAppend a = AnyAppend.of("row").setAttribute("trace_id", Bytes.toBytes("trace-1"));
        assertArrayEquals(Bytes.toBytes("trace-1"), a.getAttribute("trace_id"));
    }

    // Mutation inherited: durability, timestamp, TTL, family map

    @Test
    public void testSetDurability_andGetter() {
        AnyAppend a = AnyAppend.of("row").setDurability(Durability.SKIP_WAL);
        assertEquals(Durability.SKIP_WAL, a.getDurability());
    }

    // setReturnResults / isReturnResults

    @Test
    public void testSetReturnResults_false_andGetter() {
        AnyAppend a = AnyAppend.of("row").setReturnResults(false);
        assertFalse(a.isReturnResults());
    }

    @Test
    public void testSetReturnResults_true_andGetter() {
        AnyAppend a = AnyAppend.of("row").setReturnResults(true);
        assertTrue(a.isReturnResults());
    }

    // Time range

    @Test
    public void testSetTimeRange_andGetter() {
        AnyAppend a = AnyAppend.of("row").setTimeRange(100L, 200L);
        TimeRange range = a.getTimeRange();
        assertEquals(100L, range.getMin());
        assertEquals(200L, range.getMax());
    }

    @Test
    public void testSetTimestamp_andGetter() {
        AnyAppend a = AnyAppend.of("row").setTimestamp(42L);
        assertEquals(42L, a.getTimestamp());
    }

    @Test
    public void testSetTTL_andGetter() {
        AnyAppend a = AnyAppend.of("row").setTTL(86_400_000L);
        assertEquals(86_400_000L, a.getTTL());
    }

    // Queries and results

    @Test
    public void testGetFingerprint() {
        AnyAppend a = AnyAppend.of("row").addColumn("cf", "q", "v");
        assertNotNull(a.getFingerprint());
    }

    // Additional contracts

    // add(Cell)

    @Test
    public void testAdd_cell_returnsSelf() {
        byte[] row = Bytes.toBytes("row");
        Cell cell = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        AnyAppend a = AnyAppend.of("row");
        AnyAppend returned = a.add(cell);
        assertSame(a, returned);
        assertTrue(a.has("cf", "q"));
    }

    /**
     * A cell whose row matches but whose family is empty is rejected by the wrapped {@code Append}
     * with an {@code IllegalArgumentException} (not swallowed like the row-mismatch case).
     */
    @Test
    public void testAdd_cellWithEmptyFamily_throwsIae() {
        Cell cell = new KeyValue(Bytes.toBytes("row"), new byte[0], Bytes.toBytes("q"), Bytes.toBytes("v"));
        AnyAppend append = AnyAppend.of("row");

        assertThrows(IllegalArgumentException.class, () -> append.add(cell));
        assertEquals(0, append.size());
    }

    @Test
    public void testAdd_cellWithDifferentRow_throwsInsteadOfSilentlyDroppingCell() {
        Cell cell = new KeyValue(Bytes.toBytes("other-row"), Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        AnyAppend append = AnyAppend.of("row");

        assertThrows(IllegalArgumentException.class, () -> append.add(cell));
        assertEquals(0, append.size());
    }

    @Test
    public void testAdd_nullCell_throws() {
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of("row").add(null));
    }

    // equals, hashCode, toString

    @Test
    public void testEquals_sameInstance() {
        AnyAppend a = AnyAppend.of("row");
        assertEquals(a, a);
    }

    @Test
    public void testOf_byteArrayRowKey() {
        byte[] row = Bytes.toBytes("row-bytes");
        AnyAppend a = AnyAppend.of(row);
        assertArrayEquals(row, a.getRow());
    }

    /**
     * A {@code null} row key, family map or source {@code Append} is rejected with an
     * {@code IllegalArgumentException} by every {@code of(...)} overload (previously some overloads
     * leaked HBase's {@code NullPointerException}).
     */
    @Test
    public void testOf_nullArguments_throwIae() {
        final java.util.NavigableMap<byte[], java.util.List<Cell>> familyMap = new java.util.TreeMap<>(Bytes.BYTES_COMPARATOR);
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of((Object) null));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of((byte[]) null));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of((byte[]) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of((Object) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of((byte[]) null, 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(Bytes.toBytes("r"), 1L, null));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of((org.apache.hadoop.hbase.client.Append) null));
    }

    // Factory methods

    @Test
    public void testOf_stringRowKey() {
        AnyAppend a = AnyAppend.of("row-1");
        assertNotNull(a);
        assertArrayEquals(Bytes.toBytes("row-1"), a.getRow());
    }

    @Test
    public void testOf_withTimestampAndFamilyMap() {
        long ts = 5L;
        NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        AnyAppend a = AnyAppend.of(Bytes.toBytes("row"), ts, familyMap);
        assertArrayEquals(Bytes.toBytes("row"), a.getRow());
        assertEquals(ts, a.getTimestamp());
    }

    @Test
    public void testSize_andNumFamilies() {
        AnyAppend a = AnyAppend.of("row").addColumn("cf1", "q1", "v1").addColumn("cf2", "q2", "v2").addColumn("cf2", "q3", "v3");
        assertEquals(3, a.size());
        assertEquals(2, a.numFamilies());
    }

    @Test
    public void testToString_notNull() {
        AnyAppend a = AnyAppend.of("row").addColumn("cf", "q", "v");
        String s = a.toString();
        assertNotNull(s);
    }

    @Test
    public void testVal_consistentAcrossCalls() {
        AnyAppend a = AnyAppend.of("row");
        assertSame(a.val(), a.val());
    }

    // ---- 2026-10-20 sliceF ----

    /** Pins the of(byte[]) doc: the row is a copy of the key array, not the array itself. */
    @Test
    public void testOf_byteArrayRowKey_rowIsACopyOfTheArray_sliceF() {
        final byte[] keyBytes = Bytes.toBytes("user123");
        final AnyAppend append = AnyAppend.of(keyBytes);

        keyBytes[0] = 'X';

        assertNotSame(keyBytes, append.getRow());
        assertArrayEquals(Bytes.toBytes("user123"), append.getRow());
        assertArrayEquals(Bytes.toBytes("user123"), append.val().getRow());
    }

    // ---- 2026-10-24 r2 sliceO ----

    /**
     * of(Object) with an empty value wrapper (no row-key bytes) failed with a NullPointerException on row.length inside
     * Append(byte[]); it now throws IllegalArgumentException, as the sliced of(Object, int, int) already did (guard).
     */
    @Test
    public void testOf_emptyValueWrapperRowKey_throwsIllegalArgumentException_r2sliceO() {
        final Object emptyOptional = java.util.Optional.empty();

        org.junit.jupiter.api.Assertions.assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(emptyOptional)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(com.landawn.abacus.util.u.Nullable.of((String) null))),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(emptyOptional, 0, 1)),
                () -> assertArrayEquals(Bytes.toBytes("k"), AnyAppend.of(java.util.Optional.of("k")).getRow()));
    }

    // ---- 2026-10-27 sliceO ----

    /**
     * Pins the of(byte[], long, NavigableMap) familyMap doc: the map is retained, so a naturally ordered map makes every later family
     * lookup (addColumn, add, has, get) throw ClassCastException, while a Bytes.BYTES_COMPARATOR map works.
     */
    @Test
    public void testOf_familyMapOrdering_naturalOrderThrowsClassCastException_sliceO() {
        final byte[] row = Bytes.toBytes("r");
        final AnyAppend natural = AnyAppend.of(row, 1L, new TreeMap<>());
        final AnyAppend ordered = AnyAppend.of(row, 1L, new TreeMap<>(Bytes.BYTES_COMPARATOR));

        org.junit.jupiter.api.Assertions.assertAll(() -> assertThrows(ClassCastException.class, () -> natural.addColumn("cf", "q", "v")),
                () -> assertThrows(ClassCastException.class, () -> natural.add(new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v")))),
                () -> assertThrows(ClassCastException.class, () -> natural.has("cf", "q")),
                () -> assertThrows(ClassCastException.class, () -> natural.get("cf", "q")), () -> assertEquals(1, ordered.addColumn("cf", "q", "v").size()));
    }

    // ---- 2026-10-27 r2O ----

    /**
     * Guards why AnyAppend, unlike AnyPut, AnyIncrement and AnyDelete, needs no failed-add cleanup: Append.addColumn builds the cell
     * before it registers the family, so an add that fails (a family over 127 bytes) leaves no empty family entry behind.
     */
    @Test
    public void testAddColumn_failedAddLeavesNoEmptyFamily_r2O() {
        final String longFamily = "f".repeat(128);
        final AnyAppend byString = AnyAppend.of("r");
        final AnyAppend byBytes = AnyAppend.of("r");

        org.junit.jupiter.api.Assertions.assertAll(() -> {
            assertThrows(IllegalArgumentException.class, () -> byString.addColumn(longFamily, "q", "v"));
            assertTrue(byString.isEmpty());
            assertEquals(0, byString.numFamilies());
        }, () -> {
            assertThrows(IllegalArgumentException.class, () -> byBytes.addColumn(Bytes.toBytes(longFamily), Bytes.toBytes("q"), Bytes.toBytes("v")));
            assertTrue(byBytes.isEmpty());
            assertEquals(0, byBytes.numFamilies());
        });
    }

    @Test
    public void testAdd_cellRejectsDeleteMarkerAndOversizedFamily() {
        final byte[] row = Bytes.toBytes("row");
        final AnyAppend append = AnyAppend.of(row);

        final Cell deleteMarker = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, KeyValue.Type.DeleteColumn);
        assertThrows(IllegalArgumentException.class, () -> append.add(deleteMarker));
        assertTrue(append.isEmpty());

        final Cell oversizedFamily = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, Bytes.toBytes("v")) {
            @Override
            public byte getFamilyLength() {
                return (byte) 128;
            }
        };
        final IllegalArgumentException familyEx = assertThrows(IllegalArgumentException.class, () -> append.add(oversizedFamily));
        assertEquals("Family > " + Byte.MAX_VALUE, familyEx.getMessage());
        assertTrue(append.isEmpty());
    }

    @Test
    public void testAddColumn_validatesFamilyBeforeConvertingValue() {
        final Object explodingValue = new Object() {
            @Override
            public String toString() {
                throw new AssertionError("value should not be converted when family is invalid");
            }
        };
        final AnyAppend append = AnyAppend.of("row");
        assertThrows(IllegalArgumentException.class, () -> append.addColumn((String) null, "q", explodingValue));
        assertThrows(IllegalArgumentException.class, () -> append.addColumn("", "q", explodingValue));
        assertThrows(IllegalArgumentException.class, () -> append.addColumn("f".repeat(128), "q", explodingValue));
    }
}
