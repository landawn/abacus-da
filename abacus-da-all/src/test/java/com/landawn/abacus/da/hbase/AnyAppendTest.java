/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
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
import java.util.Optional;
import java.util.TreeMap;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.util.u.Nullable;

/**
 * Unit tests for {@link AnyAppend} (no live HBase), ordered to mirror {@code AnyAppend.java}.
 */
public class AnyAppendTest extends TestBase {

    // Factory methods: of(...)

    @Test
    public void testOf_stringRowKey() {
        AnyAppend a = AnyAppend.of("row-1");
        assertNotNull(a);
        assertArrayEquals(Bytes.toBytes("row-1"), a.getRow());
    }

    @Test
    public void testOf_byteArrayRowKey_copiesRowArray() {
        final byte[] keyBytes = Bytes.toBytes("user123");
        final AnyAppend append = AnyAppend.of(keyBytes);

        keyBytes[0] = 'X';

        assertNotSame(keyBytes, append.getRow());
        assertArrayEquals(Bytes.toBytes("user123"), append.getRow());
        assertArrayEquals(Bytes.toBytes("user123"), append.val().getRow());
    }

    @Test
    public void testOf_byteArrayWithOffsetAndLength() {
        byte[] data = Bytes.toBytes("abcdefgh");
        AnyAppend a = AnyAppend.of(data, 1, 3);
        assertArrayEquals(Bytes.toBytes("bcd"), a.getRow());
    }

    @Test
    public void testOf_emptyValueWrapperRowKey_throwsIae() {
        final Object emptyOptional = Optional.empty();

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(emptyOptional)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(Nullable.of((String) null))),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(emptyOptional, 0, 1)),
                () -> assertArrayEquals(Bytes.toBytes("k"), AnyAppend.of(Optional.of("k")).getRow()));
    }

    @Test
    public void testOf_operationAsRowKey_throwsIae() {
        final Object anyPut = AnyPut.of("r");
        final Object put = new Put(Bytes.toBytes("r"));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(put)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(anyPut, 0, 1)));
    }

    @Test
    public void testOf_withTimestampAndFamilyMap_validatesTimestampAndPreservesExistingCells() {
        final byte[] row = Bytes.toBytes("row");
        final byte[] family = Bytes.toBytes("cf");
        final Cell cell = new KeyValue(row, family, Bytes.toBytes("q"), 42L, Bytes.toBytes("value"));
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        familyMap.put(family, List.of(cell));

        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(row, -1L, familyMap));
        final AnyAppend append = AnyAppend.of(row, 0L, familyMap);

        assertArrayEquals(row, append.getRow());
        assertEquals(0L, append.getTimestamp());
        assertSame(familyMap, append.val().getFamilyCellMap());
        assertSame(cell, append.val().getFamilyCellMap().get(family).get(0));
        assertEquals(42L, cell.getTimestamp());
        assertThrows(IllegalArgumentException.class, () -> append.setTimestamp(-1L));
    }

    @Test
    public void testOf_familyMapOrdering_naturalOrderThrowsClassCastException() {
        final byte[] row = Bytes.toBytes("r");
        final AnyAppend natural = AnyAppend.of(row, 1L, new TreeMap<>());
        final AnyAppend ordered = AnyAppend.of(row, 1L, new TreeMap<>(Bytes.BYTES_COMPARATOR));

        assertAll(() -> assertThrows(ClassCastException.class, () -> natural.addColumn("cf", "q", "v")),
                () -> assertThrows(ClassCastException.class, () -> natural.add(new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v")))),
                () -> assertThrows(ClassCastException.class, () -> natural.has("cf", "q")),
                () -> assertThrows(ClassCastException.class, () -> natural.get("cf", "q")), () -> assertEquals(1, ordered.addColumn("cf", "q", "v").size()));
    }

    @Test
    public void testOf_copyExistingAppend_isIndependentAndPreservesSettings() {
        Append orig = new Append(Bytes.toBytes("orig"));
        orig.addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q1"), Bytes.toBytes("v1"));
        orig.setDurability(Durability.SKIP_WAL);
        orig.setTTL(5L);
        orig.setTimeRange(1L, 2L);
        orig.setReturnResults(false);
        orig.setPriority(7);
        orig.setAttribute("trace", Bytes.toBytes("t"));

        AnyAppend copy = AnyAppend.of(orig);

        assertNotNull(copy);
        assertNotSame(orig, copy.val());
        assertArrayEquals(Bytes.toBytes("orig"), copy.getRow());
        assertTrue(copy.has("cf", "q1"));
        assertEquals(5L, copy.getTTL());
        assertEquals(1L, copy.getTimeRange().getMin());
        assertEquals(2L, copy.getTimeRange().getMax());
        assertFalse(copy.isReturnResults());
        assertEquals(7, copy.getPriority());
        assertArrayEquals(Bytes.toBytes("t"), copy.getAttribute("trace"));
        assertEquals(Durability.SKIP_WAL, copy.getDurability());

        copy.setDurability(Durability.SYNC_WAL);
        copy.addColumn("cf", "q2", "v2");
        assertEquals(Durability.SYNC_WAL, copy.getDurability());
        assertEquals(Durability.SKIP_WAL, orig.getDurability());
        assertTrue(copy.has("cf", "q2"));
        assertFalse(orig.has(Bytes.toBytes("cf"), Bytes.toBytes("q2")));
    }

    @Test
    public void testOf_nullArguments_throwIae() {
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of((Object) null));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of((byte[]) null));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of((byte[]) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of((Object) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of((byte[]) null, 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(Bytes.toBytes("r"), 1L, null));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of((Append) null));
    }

    // val()

    @Test
    public void testVal_returnsConsistentUnderlyingAppend() {
        AnyAppend a = AnyAppend.of("row");
        Append underlying = a.val();
        assertNotNull(underlying);
        assertArrayEquals(Bytes.toBytes("row"), underlying.getRow());
        assertSame(underlying, a.val());
    }

    // Inherited setters & accessors

    @Test
    public void testInheritedMutationSettersAndAccessors() {
        AnyAppend a = AnyAppend.of("row")
                .setDurability(Durability.SKIP_WAL)
                .setTimestamp(42L)
                .setTTL(86_400_000L)
                .addColumn("cf1", "q1", "v1")
                .addColumn("cf2", "q2", "v2")
                .addColumn("cf2", "q3", "v3");

        assertEquals(Durability.SKIP_WAL, a.getDurability());
        assertEquals(42L, a.getTimestamp());
        assertEquals(86_400_000L, a.getTTL());
        assertEquals(3, a.size());
        assertEquals(2, a.numFamilies());
        assertEquals(2, a.getFamilyCellMap().size());
        assertNotNull(a.getFingerprint());
    }

    // setTimeRange / getTimeRange

    @Test
    public void testSetTimeRange_andGetter() {
        AnyAppend a = AnyAppend.of("row").setTimeRange(100L, 200L);
        TimeRange range = a.getTimeRange();
        assertEquals(100L, range.getMin());
        assertEquals(200L, range.getMax());
    }

    // setReturnResults / isReturnResults

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void testSetReturnResults_andGetter(final boolean returnResults) {
        AnyAppend a = AnyAppend.of("row").setReturnResults(returnResults);
        assertEquals(returnResults, a.isReturnResults());
    }

    // addColumn

    @Test
    public void testAddColumn_byteArray() {
        AnyAppend a = AnyAppend.of("row").addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        assertTrue(a.has("cf", "q"));
    }

    @Test
    public void testAddColumn_string_returnsSelfAndChains() {
        AnyAppend a = AnyAppend.of("row");
        AnyAppend returned = a.addColumn("cf", "q1", "v1");
        assertSame(a, returned);
        a.addColumn("cf", "q2", "v2");
        assertTrue(a.has("cf", "q1"));
        assertEquals(2, a.size());
        assertEquals(1, a.numFamilies());
        assertDoesNotThrow(() -> a.addColumn("cf", "q3", 12345));
    }

    @Test
    public void testAddColumn_failedAddLeavesNoEmptyFamily() {
        final String longFamily = "f".repeat(128);
        final AnyAppend byString = AnyAppend.of("r");
        final AnyAppend byBytes = AnyAppend.of("r");

        assertAll(() -> {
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

    @Test
    public void testAddColumn_negativeDefaultTimestampRejectedEvenThroughNativeCopy() {
        final byte[] row = Bytes.toBytes("r");
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of(row, -1L, new TreeMap<>(Bytes.BYTES_COMPARATOR)));

        final AnyAppend copied = AnyAppend.of(new Append(row, -1L, new TreeMap<>(Bytes.BYTES_COMPARATOR)));
        assertThrows(IllegalArgumentException.class, () -> copied.addColumn("cf", "q", "v"));
        assertThrows(IllegalArgumentException.class, () -> copied.addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v")));
        assertEquals(0, copied.numFamilies());
        copied.setTimestamp(5L).addColumn("cf", "q", "v");
        assertEquals(5L, copied.get("cf", "q").get(0).getTimestamp());
    }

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

    @Test
    public void testAdd_nullCellOrInvalidRowOrFamily_throwsIae() {
        final byte[] row = Bytes.toBytes("row");
        final AnyAppend append = AnyAppend.of(row);

        assertThrows(IllegalArgumentException.class, () -> append.add(null));

        final Cell differentRow = new KeyValue(Bytes.toBytes("other-row"), Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        assertThrows(IllegalArgumentException.class, () -> append.add(differentRow));

        final Cell emptyFamily = new KeyValue(row, new byte[0], Bytes.toBytes("q"), Bytes.toBytes("v"));
        assertThrows(IllegalArgumentException.class, () -> append.add(emptyFamily));

        final Cell deleteMarker = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, KeyValue.Type.DeleteColumn);
        assertThrows(IllegalArgumentException.class, () -> append.add(deleteMarker));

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

    // setAttribute(String, byte[])

    @Test
    public void testSetAttribute_byteArrayAndGetter() {
        AnyAppend a = AnyAppend.of("row").setAttribute("trace_id", Bytes.toBytes("trace-1"));
        assertArrayEquals(Bytes.toBytes("trace-1"), a.getAttribute("trace_id"));
    }

    // hashCode / equals / toString

    @Test
    public void testHashCode_equals_andToString() {
        AnyAppend a = AnyAppend.of("row").addColumn("cf", "q", "v");
        assertEquals(a.val().hashCode(), a.hashCode());
        assertEquals(a, a);
        assertFalse(a.equals("not an AnyAppend"));
        assertFalse(a.equals(null));
        assertNotNull(a.toString());
    }
}
