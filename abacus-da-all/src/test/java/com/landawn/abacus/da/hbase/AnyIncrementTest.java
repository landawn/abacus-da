/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentSkipListMap;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.WrongRowIOException;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.util.Holder;

/**
 * Unit tests for {@link AnyIncrement} (no live HBase), ordered to mirror {@code AnyIncrement.java}.
 */
public class AnyIncrementTest extends TestBase {

    // Factory methods: of(...)

    @Test
    public void testOf_stringRowKey() {
        AnyIncrement inc = AnyIncrement.of("row-1");
        assertNotNull(inc);
        assertArrayEquals(Bytes.toBytes("row-1"), inc.getRow());
    }

    @Test
    public void testOf_byteArrayRowKey_copiesRowArray() {
        final byte[] keyBytes = Bytes.toBytes("counter_row_123");
        final AnyIncrement increment = AnyIncrement.of(keyBytes).addColumn("metrics", "hits", 1L);

        keyBytes[0] = 'X';

        assertNotSame(keyBytes, increment.getRow());
        assertArrayEquals(Bytes.toBytes("counter_row_123"), increment.getRow());
        assertArrayEquals(Bytes.toBytes("counter_row_123"), increment.val().getRow());
    }

    @Test
    public void testOf_byteArrayWithOffsetAndLength() {
        byte[] data = Bytes.toBytes("abcdefgh");
        AnyIncrement inc = AnyIncrement.of(data, 1, 3);
        assertArrayEquals(Bytes.toBytes("bcd"), inc.getRow());
    }

    @Test
    public void testOf_emptyValueWrapperRowKey_throwsIae() {
        final Object emptyOptional = Optional.empty();

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(emptyOptional)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(Holder.of(null))),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(emptyOptional, 0, 1)),
                () -> assertArrayEquals(Bytes.toBytes("k"), AnyIncrement.of(Optional.of("k")).getRow()));
    }

    @Test
    public void testOf_operationAsRowKey_throwsIae() {
        final Object anyPut = AnyPut.of("r");
        final Object put = new Put(Bytes.toBytes("r"));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(put)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(anyPut, 0, 1)));
    }

    @Test
    public void testOf_withTimestampAndFamilyMap_validatesTimestampAndPreservesExistingCells() {
        final byte[] row = Bytes.toBytes("row");
        final byte[] family = Bytes.toBytes("cf");
        final Cell cell = new KeyValue(row, family, Bytes.toBytes("q"), 42L, Bytes.toBytes(1L));
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        familyMap.put(family, List.of(cell));

        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(row, -1L, familyMap));
        final AnyIncrement increment = AnyIncrement.of(row, 0L, familyMap);

        assertArrayEquals(row, increment.getRow());
        assertEquals(0L, increment.getTimestamp());
        assertSame(familyMap, increment.val().getFamilyCellMap());
        assertSame(cell, increment.val().getFamilyCellMap().get(family).get(0));
        assertEquals(42L, cell.getTimestamp());
        assertThrows(IllegalArgumentException.class, () -> increment.setTimestamp(-1L));
    }

    @Test
    public void testOf_familyMapOrdering_naturalOrderThrowsClassCastException() {
        final byte[] row = Bytes.toBytes("r");
        final AnyIncrement natural = AnyIncrement.of(row, 1L, new TreeMap<>());
        final AnyIncrement ordered = AnyIncrement.of(row, 1L, new TreeMap<>(Bytes.BYTES_COMPARATOR));

        assertAll(() -> assertThrows(ClassCastException.class, () -> natural.addColumn("cf", "q", 1L)),
                () -> assertThrows(ClassCastException.class, () -> natural.has("cf", "q")),
                () -> assertThrows(ClassCastException.class, () -> natural.get("cf", "q")), () -> assertEquals(1, ordered.addColumn("cf", "q", 1L).size()));
    }

    @Test
    public void testOf_copyExistingIncrement_isIndependentAndPreservesSettings() throws IOException {
        Increment orig = new Increment(Bytes.toBytes("orig"));
        orig.addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L);
        orig.setDurability(Durability.SKIP_WAL);
        orig.setTTL(5L);
        orig.setTimeRange(1L, 2L);
        orig.setReturnResults(false);
        orig.setPriority(7);
        orig.setAttribute("trace", Bytes.toBytes("t"));

        AnyIncrement copy = AnyIncrement.of(orig);

        assertNotNull(copy);
        assertNotSame(orig, copy.val());
        assertArrayEquals(Bytes.toBytes("orig"), copy.getRow());
        assertTrue(copy.hasFamilies());
        assertEquals(5L, copy.getTTL());
        assertEquals(1L, copy.getTimeRange().getMin());
        assertEquals(2L, copy.getTimeRange().getMax());
        assertFalse(copy.isReturnResults());
        assertEquals(7, copy.getPriority());
        assertArrayEquals(Bytes.toBytes("t"), copy.getAttribute("trace"));
        assertEquals(Durability.SKIP_WAL, copy.getDurability());

        copy.setDurability(Durability.SYNC_WAL);
        copy.addColumn("cf2", "q2", 2L);
        assertEquals(Durability.SYNC_WAL, copy.getDurability());
        assertEquals(Durability.SKIP_WAL, orig.getDurability());
        assertEquals(2, copy.getFamilyMapOfLongs().size());
        assertEquals(1, orig.getFamilyMapOfLongs().size());
    }

    @Test
    public void testOf_nullArguments_throwIae() {
        final NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((Object) null));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((byte[]) null));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((byte[]) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((Object) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((byte[]) null, 1L, familyMap));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(Bytes.toBytes("r"), 1L, null));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of((Increment) null));
    }

    // val()

    @Test
    public void testVal_returnsConsistentUnderlyingIncrement() {
        AnyIncrement inc = AnyIncrement.of("row");
        Increment underlying = inc.val();
        assertNotNull(underlying);
        assertArrayEquals(Bytes.toBytes("row"), underlying.getRow());
        assertSame(underlying, inc.val());
    }

    // Inherited setters & value encoding in has(...)

    @Test
    public void testInheritedMutationSetters() {
        AnyIncrement inc = AnyIncrement.of("row").setDurability(Durability.SKIP_WAL).setTimestamp(42L).setTTL(86_400_000L);
        assertEquals(Durability.SKIP_WAL, inc.getDurability());
        assertEquals(42L, inc.getTimestamp());
        assertEquals(86_400_000L, inc.getTTL());
    }

    @Test
    public void testHas_boxedAmountsMatchBinaryEncoding() {
        final AnyIncrement increment = AnyIncrement.of("r").addColumn("stats", "visits", 5L);
        final AnyPut put = AnyPut.of("r").addColumn("stats", "visits", 5);

        assertAll(() -> assertTrue(increment.has("stats", "visits", Long.valueOf(5))), () -> assertTrue(increment.has("stats", "visits", Integer.valueOf(5))),
                () -> assertTrue(increment.has("stats", "visits", Optional.of((short) 5))),
                () -> assertTrue(increment.has("stats", "visits", Optional.of((char) 5))),
                () -> assertFalse(increment.has("stats", "visits", Character.valueOf('5'))),
                () -> assertTrue(increment.has("stats", "visits", Bytes.toBytes(5L))),
                () -> assertTrue(increment.has("stats", "visits", HConstants.LATEST_TIMESTAMP, Long.valueOf(5))),
                () -> assertFalse(increment.has("stats", "visits", 6L, 5)),
                () -> assertTrue(increment.has("stats", "visits", HConstants.LATEST_TIMESTAMP, Bytes.toBytes(5L))),
                () -> assertFalse(increment.has("stats", "visits", 5L)), () -> assertTrue(put.has("stats", "visits", Integer.valueOf(5))),
                () -> assertFalse(put.has("stats", "visits", Bytes.toBytes(5L))));
    }

    @Test
    public void testHas_amountComparisonDoesNotMatchDecimalDigitsOfAnotherLong() {
        final long ascii = 0x3132333435363738L;
        final AnyIncrement increment = AnyIncrement.of("r").addColumn("f", "q", ascii).addColumn("f", "other", -1L);
        assertFalse(increment.has("f", "q", Integer.valueOf(12345678)));
        assertTrue(increment.has("f", "q", Long.valueOf(ascii)));
        assertTrue(increment.has("f", "other", Byte.valueOf((byte) -1)));
        assertFalse(increment.has("f", "other", Integer.valueOf(255)));
    }

    // add(Cell)

    @Test
    public void testAdd_matchingCell_returnsSelfAndQueuesAmount() throws IOException {
        Cell cell = new KeyValue(Bytes.toBytes("row"), Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes(3L));
        AnyIncrement inc = AnyIncrement.of("row");

        assertSame(inc, inc.add(cell));
        assertEquals(Long.valueOf(3L), inc.getFamilyMapOfLongs().get(Bytes.toBytes("cf")).get(Bytes.toBytes("q")));
    }

    @Test
    public void testAdd_nullOrInvalidCell_throwsExpectedException() {
        final byte[] row = Bytes.toBytes("row");
        final AnyIncrement inc = AnyIncrement.of(row);

        assertThrows(IllegalArgumentException.class, () -> inc.add((Cell) null));

        final Cell differentRow = new KeyValue(Bytes.toBytes("other-row"), Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes(1L));
        assertThrows(IOException.class, () -> inc.add(differentRow));

        final Cell emptyFamily = new KeyValue(row, new byte[0], Bytes.toBytes("q"), Bytes.toBytes(1L));
        assertThrows(IllegalArgumentException.class, () -> inc.add(emptyFamily));

        final Cell deleteMarker = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, KeyValue.Type.DeleteColumn, Bytes.toBytes(1L));
        assertThrows(IllegalArgumentException.class, () -> inc.add(deleteMarker));

        final Cell wrongRowDelete = new KeyValue(Bytes.toBytes("other"), Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, KeyValue.Type.DeleteColumn,
                Bytes.toBytes(1L));
        assertThrows(WrongRowIOException.class, () -> inc.add(wrongRowDelete));

        final Cell oversizedFamily = new KeyValue(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L, Bytes.toBytes(1L)) {
            @Override
            public byte getFamilyLength() {
                return (byte) 128;
            }
        };
        final IllegalArgumentException familyEx = assertThrows(IllegalArgumentException.class, () -> inc.add(oversizedFamily));
        assertEquals("Family > " + Byte.MAX_VALUE, familyEx.getMessage());
        assertEquals(0, inc.size());
    }

    @Test
    public void testAdd_wrongLengthAmountRejectedBeforeEnteringMutation() throws Exception {
        final AnyIncrement increment = AnyIncrement.of("r");
        for (final int length : new int[] { 0, 1, 7, 9, 16 }) {
            assertThrows(IllegalArgumentException.class, () -> increment.add(cell("stats", new byte[length])));
            assertEquals(0, increment.size());
            assertFalse(increment.hasFamilies());
        }

        assertSame(increment, increment.add(cell("stats", Bytes.toBytes(7L))));
        assertEquals(7L, increment.getFamilyMapOfLongs().get(Bytes.toBytes("stats")).get(new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> increment.add(cell("stats", Bytes.toBytes("5"))));
        assertEquals(1, increment.size());

        final AnyIncrement copied = AnyIncrement.of(new Increment(Bytes.toBytes("r")).add(cell("stats", Bytes.toBytes("5"))));
        assertThrows(IllegalArgumentException.class, copied::getFamilyMapOfLongs);
        assertThrows(IllegalArgumentException.class, copied::toString);
    }

    // addColumn

    @Test
    public void testAddColumn_byteArrayAndStringAndNegativeAmount() {
        AnyIncrement byBytes = AnyIncrement.of("row").addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), 5L);
        assertTrue(byBytes.hasFamilies());

        AnyIncrement byString = AnyIncrement.of("row");
        assertSame(byString, byString.addColumn("cf", "q1", 1L));
        byString.addColumn("cf", "q2", -3L).addColumn("cf2", "q3", 3L);
        assertEquals(2, byString.getFamilyMapOfLongs().size());
    }

    @Test
    public void testAddColumn_nullQualifierDenotesEmptyQualifier() {
        final AnyIncrement fromBytes = AnyIncrement.of("r").addColumn(Bytes.toBytes("cf"), null, 2L);
        final AnyIncrement fromString = AnyIncrement.of("r").addColumn("cf", null, 3L);

        assertAll(() -> assertEquals(2L, fromBytes.getFamilyMapOfLongs().get(Bytes.toBytes("cf")).get(new byte[0])),
                () -> assertEquals(3L, fromString.getFamilyMapOfLongs().get(Bytes.toBytes("cf")).get(new byte[0])), () -> assertTrue(fromString.has("cf", "")),
                () -> assertTrue(fromString.has(Bytes.toBytes("cf"), null)));
    }

    @Test
    public void testAddColumn_failedAddLeavesNoEmptyFamily() {
        final String longFamily = "f".repeat(128);
        final AnyIncrement byString = AnyIncrement.of("r");
        final AnyIncrement byBytes = AnyIncrement.of("r");
        final AnyIncrement withOtherFamily = AnyIncrement.of("r").addColumn("cf", "q", 1L);
        final AnyIncrement withSameFamily = AnyIncrement.of("r");
        withSameFamily.getFamilyCellMap().put(Bytes.toBytes(longFamily), new ArrayList<>());

        assertAll(() -> {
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

    @Test
    public void testAddColumn_cleanupDoesNotPreemptHBaseArgumentChecks() {
        final byte[] row = Bytes.toBytes("r");
        final AnyIncrement natural = AnyIncrement.of(row, 1L, new TreeMap<>());
        final AnyIncrement skipList = AnyIncrement.of(row, 1L, new ConcurrentSkipListMap<>(Bytes.BYTES_COMPARATOR));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> natural.addColumn((String) null, "q", 1L)),
                () -> assertThrows(IllegalArgumentException.class, () -> natural.addColumn((byte[]) null, Bytes.toBytes("q"), 1L)), () -> {
                    assertThrows(IllegalArgumentException.class, () -> skipList.addColumn("f".repeat(128), "q", 1L));
                    assertFalse(skipList.hasFamilies());
                    assertEquals(1, skipList.addColumn("cf", "q", 1L).size());
                    assertEquals(1, skipList.numFamilies());
                });
    }

    @Test
    public void testAddColumn_negativeDefaultTimestampRejectedEvenThroughNativeCopy() {
        final byte[] row = Bytes.toBytes("r");
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of(row, -1L, new TreeMap<>(Bytes.BYTES_COMPARATOR)));

        final AnyIncrement copied = AnyIncrement.of(new Increment(row, -1L, new TreeMap<>(Bytes.BYTES_COMPARATOR)));
        assertThrows(IllegalArgumentException.class, () -> copied.addColumn("cf", "q", 1L));
        assertThrows(IllegalArgumentException.class, () -> copied.addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L));
        assertEquals(0, copied.numFamilies());
        copied.setTimestamp(5L).addColumn("cf", "q", 1L);
        assertEquals(5L, copied.get("cf", "q").get(0).getTimestamp());
    }

    // getTimeRange / setTimeRange

    @Test
    public void testSetTimeRange_validAndInvalidRanges() {
        AnyIncrement inc = AnyIncrement.of("row").setTimeRange(100L, 200L);
        TimeRange range = inc.getTimeRange();
        assertNotNull(range);
        assertEquals(100L, range.getMin());
        assertEquals(200L, range.getMax());

        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of("row").setTimeRange(200L, 100L));
    }

    @Test
    public void testSetTimeRange_preservesDriverIOExceptionCause() {
        final IOException failure = new IOException("increment range");
        try (MockedConstruction<Increment> ignored = mockConstruction(Increment.class,
                (increment, context) -> when(increment.setTimeRange(10, 20)).thenThrow(failure))) {
            final AnyIncrement request = AnyIncrement.of("row");
            assertSame(failure, assertThrows(IllegalArgumentException.class, () -> request.setTimeRange(10, 20)).getCause());
        }
    }

    // setReturnResults / isReturnResults

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void testSetReturnResults_andGetter(final boolean returnResults) {
        AnyIncrement inc = AnyIncrement.of("row").setReturnResults(returnResults);
        assertEquals(returnResults, inc.isReturnResults());
    }

    // hasFamilies / getFamilyMapOfLongs

    @Test
    public void testHasFamilies_emptyAndNonEmpty() {
        AnyIncrement inc = AnyIncrement.of("row");
        assertFalse(inc.hasFamilies());
        inc.addColumn("cf", "q", 1L);
        assertTrue(inc.hasFamilies());
    }

    @Test
    public void testGetFamilyMapOfLongs_emptyAndPopulated() {
        AnyIncrement empty = AnyIncrement.of("row");
        Map<byte[], NavigableMap<byte[], Long>> emptyMap = empty.getFamilyMapOfLongs();
        assertNotNull(emptyMap);
        assertEquals(0, emptyMap.size());

        AnyIncrement inc = AnyIncrement.of("row").addColumn("cf", "q", 7L);
        Map<byte[], NavigableMap<byte[], Long>> map = inc.getFamilyMapOfLongs();
        assertEquals(1, map.size());
        NavigableMap<byte[], Long> col = map.get(Bytes.toBytes("cf"));
        assertNotNull(col);
        assertEquals(Long.valueOf(7L), col.get(Bytes.toBytes("q")));
    }

    @Test
    public void testGetFamilyMapOfLongs_qualifierQueuedTwiceKeepsLastAmount() {
        final AnyIncrement increment = AnyIncrement.of("r").addColumn("cf", "q", 1L).addColumn("cf", "q", 5L);
        final NavigableMap<byte[], Long> amounts = increment.getFamilyMapOfLongs().get(Bytes.toBytes("cf"));

        assertEquals(2, increment.size());
        assertEquals(1, amounts.size());
        assertEquals(5L, amounts.get(Bytes.toBytes("q")));
    }

    // setAttribute(String, byte[])

    @Test
    public void testSetAttribute_byteArrayAndNullValue() {
        AnyIncrement inc = AnyIncrement.of("row").setAttribute("trace_id", Bytes.toBytes("trace-1"));
        assertArrayEquals(Bytes.toBytes("trace-1"), inc.getAttribute("trace_id"));

        inc.setAttribute("trace_id", (byte[]) null);
        assertNull(inc.getAttribute("trace_id"));
    }

    // hashCode / equals / toString

    @Test
    public void testHashCode_equals_andToString() {
        AnyIncrement inc1 = AnyIncrement.of("row").addColumn("cf", "q", 1L);
        AnyIncrement inc2 = AnyIncrement.of("row");
        assertEquals(System.identityHashCode(inc1.val()), inc1.hashCode());
        assertEquals(inc1, inc1);
        assertFalse(inc1.equals(inc2));
        assertFalse(inc1.equals("not an AnyIncrement"));
        assertFalse(inc1.equals(null));
        assertNotNull(inc1.toString());
    }

    // Counter binary encoding vs. entity text mapping

    @Test
    public void testCounterCell_readAsTextByEntityMapping() {
        final byte[] counter = Bytes.toBytes(5L);
        final Counter entity = new Counter();
        entity.setId("r");
        entity.setHits(5L);

        assertAll(
                () -> assertArrayEquals(Bytes.toBytes("5"), CellUtil.cloneValue(AnyPut.create(entity)
                        .get("hits", "")
                        .get(0))),
                () -> assertArrayEquals(Bytes.toBytes("5"), CellUtil.cloneValue(AnyAppend.of("r").addColumn("cf", "q", 5L).get("cf", "q").get(0))),
                () -> assertThrows(NumberFormatException.class,
                        () -> HBaseExecutor.toEntity(Result.create(new Cell[] { cell("hits", counter) }), Counter.class)),
                () -> assertThrows(NumberFormatException.class,
                        () -> HBaseExecutor.toEntity(Result.create(new Cell[] { cell("primitiveHits", counter) }), Counter.class)),
                () -> assertEquals(5L, Bytes.toLong(HBaseExecutor.toEntity(Result.create(new Cell[] { cell("raw", counter) }), Counter.class).getRaw())),
                () -> assertEquals(5L, HBaseExecutor.toEntity(Result.create(new Cell[] { cell("hits", Bytes.toBytes("5")) }), Counter.class).getHits()));
    }

    @Test
    public void testCounterCell_whoseBytesAreAsciiDigits_decodesAsAsciiNumberInEntityMapping() {
        final byte[] counter = Bytes.toBytes(0x3132333435363738L);

        assertAll(() -> assertEquals("12345678", Bytes.toString(counter)),
                () -> assertEquals(Long.valueOf(12345678L),
                        HBaseExecutor.toEntity(Result.create(new Cell[] { cell("hits", counter) }), Counter.class).getHits()),
                () -> assertEquals(12345678L,
                        HBaseExecutor.toEntity(Result.create(new Cell[] { cell("primitiveHits", counter) }), Counter.class).getPrimitiveHits()),
                () -> assertEquals(0x3132333435363738L,
                        Bytes.toLong(HBaseExecutor.toEntity(Result.create(new Cell[] { cell("raw", counter) }), Counter.class).getRaw())));
    }

    // Helpers & Fixtures

    private static Cell cell(final String family, final byte[] value) {
        return CellUtil.createCell(Bytes.toBytes("r"), Bytes.toBytes(family), new byte[0], 1L, KeyValue.Type.Put.getCode(), value);
    }

    public static class Counter {
        private String id;
        private Long hits;
        private long primitiveHits;
        private byte[] raw;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Long getHits() {
            return hits;
        }

        public void setHits(final Long hits) {
            this.hits = hits;
        }

        public long getPrimitiveHits() {
            return primitiveHits;
        }

        public void setPrimitiveHits(final long primitiveHits) {
            this.primitiveHits = primitiveHits;
        }

        public byte[] getRaw() {
            return raw;
        }

        public void setRaw(final byte[] raw) {
            this.raw = raw;
        }
    }
}
