/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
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

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.UUID;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellScanner;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.exceptions.DeserializationException;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.visibility.CellVisibility;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.TestBase;

public class AnyMutationTest extends TestBase {

    // Construction and configuration

    @Test
    public void copyRejectsMissingDurabilityAndPreservesExplicitSync() {
        final Put source = new Put(Bytes.toBytes("row")).setDurability(Durability.FSYNC_WAL);
        assertEquals(Durability.FSYNC_WAL, AnyPut.of(source).getDurability());

        source.setDurability(null);
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of(source));
    }

    @Test
    public void hasUsesTheSameValueEncodingAsTheMutation() {
        final byte[] family = Bytes.toBytes("cf");
        final byte[] qualifier = Bytes.toBytes("q");
        final AnyAppend append = AnyAppend.of("row").setTimestamp(7).addColumn(family, qualifier, null);
        assertTrue(append.has(family, qualifier, null));
        assertTrue(append.has(family, qualifier, 7, null));
        assertFalse(append.has(family, qualifier, 8, null));
        assertTrue(append.has("cf", "q", java.util.Optional.empty()));
        assertFalse(append.has("cf", "q", "x"));

        final AnyPut put = AnyPut.of("row").addColumn("cf", "q", java.util.Optional.of(new byte[0]));
        assertFalse(put.has(family, qualifier, null));
        assertTrue(put.has("cf", "q", java.util.Optional.of(new byte[0])));
    }

    @Test
    public void testConstructor_nonNullMutation_succeeds() {
        Put p = new Put(Bytes.toBytes("row"));
        TestMutation m = new TestMutation(p);
        assertNotNull(m);
        assertArrayEquals(Bytes.toBytes("row"), m.getRow());
    }

    @Test
    public void testConstructor_nullMutation_throws() {
        assertThrows(IllegalArgumentException.class, () -> new TestMutation(null));
    }

    // Factories and insert operations

    @Test
    public void testInheritedMethods_onAnyAppend() {
        AnyAppend app = AnyAppend.of("row").addColumn("cf", "q", "v");
        assertArrayEquals(Bytes.toBytes("row"), app.getRow());
        assertTrue(app.has("cf", "q"));
        assertFalse(app.isEmpty());
        assertEquals(1, app.size());
        assertEquals(1, app.numFamilies());
    }

    // Updates and deletes

    /**
     * {@code setClusterIds}, {@code setCellVisibility} and both {@code setACL} overloads validate
     * their (always-required) arguments up front and reject {@code null} with an
     * {@code IllegalArgumentException}, leaving the mutation's attributes untouched. Null elements
     * inside the list/map are still reported by HBase with a {@code NullPointerException}.
     */
    @Test
    public void testNullArguments_onPassThroughSetters_throwIae() {
        AnyPut put = AnyPut.of("row");
        assertThrows(IllegalArgumentException.class, () -> put.setClusterIds(null));
        assertThrows(IllegalArgumentException.class, () -> put.setCellVisibility(null));
        assertThrows(IllegalArgumentException.class, () -> put.setACL(null, new Permission(Permission.Action.READ)));
        assertThrows(IllegalArgumentException.class, () -> put.setACL("alice", (Permission) null));
        assertThrows(IllegalArgumentException.class, () -> put.setACL((Map<String, Permission>) null));
        assertTrue(put.getClusterIds().isEmpty());
        assertNull(put.getACL());

        assertThrows(NullPointerException.class, () -> put.setClusterIds(java.util.Arrays.asList((java.util.UUID) null)));
    }

    @Test
    public void testGetFamilyCellMap_emptyMutation() {
        AnyPut put = AnyPut.of("row");
        NavigableMap<byte[], List<Cell>> map = put.getFamilyCellMap();
        assertNotNull(map);
        assertEquals(0, map.size());
    }

    @Test
    public void testInheritedMethods_onAnyDelete() {
        // HBase forbids setTTL on Delete; only Durability and getRow are safe here.
        AnyDelete del = AnyDelete.of("row").setDurability(Durability.ASYNC_WAL);
        assertEquals(Durability.ASYNC_WAL, del.getDurability());
        assertArrayEquals(Bytes.toBytes("row"), del.getRow());
    }

    @Test
    public void testInheritedMethods_onAnyIncrement() {
        AnyIncrement inc = AnyIncrement.of("row").addColumn("cf", "q", 5L);
        assertArrayEquals(Bytes.toBytes("row"), inc.getRow());
        assertTrue(inc.has("cf", "q"));
        assertFalse(inc.isEmpty());
        assertEquals(1, inc.size());
    }

    @Test
    public void testInspectingMissingFamily_doesNotMutateMutation() {
        AnyPut put = AnyPut.of("row");
        byte[] family = Bytes.toBytes("missing-family");
        byte[] qualifier = Bytes.toBytes("qualifier");
        byte[] value = Bytes.toBytes("value");

        assertTrue(put.get("missing-family", "qualifier").isEmpty());
        assertTrue(put.get(family, qualifier).isEmpty());
        assertFalse(put.has("missing-family", "qualifier"));
        assertFalse(put.has("missing-family", "qualifier", 1L));
        assertFalse(put.has("missing-family", "qualifier", "value"));
        assertFalse(put.has("missing-family", "qualifier", 1L, "value"));
        assertFalse(put.has(family, qualifier));
        assertFalse(put.has(family, qualifier, 1L));
        assertFalse(put.has(family, qualifier, value));
        assertFalse(put.has(family, qualifier, 1L, value));
        assertTrue(put.isEmpty());
        assertEquals(0, put.numFamilies());
    }

    @Test
    public void testSetACL_multipleUsers_returnsSelfAndStoresBytes() {
        AnyPut put = AnyPut.of("row");
        Map<String, Permission> acl = new HashMap<>();
        acl.put("alice", new Permission(Permission.Action.READ, Permission.Action.WRITE));
        acl.put("bob", new Permission(Permission.Action.READ));
        AnyPut returned = put.setACL(acl);
        assertSame(put, returned);
        assertNotNull(put.getACL());
    }

    @Test
    public void testSetACL_singleUser_returnsSelfAndStoresBytes() {
        AnyPut put = AnyPut.of("row");
        AnyPut returned = put.setACL("alice", new Permission(Permission.Action.READ));
        assertSame(put, returned);
        assertNotNull(put.getACL());
    }

    @Test
    public void testSetCellVisibility_andGetCellVisibility() throws DeserializationException {
        AnyPut put = AnyPut.of("row");
        CellVisibility vis = new CellVisibility("PUBLIC");
        AnyPut returned = put.setCellVisibility(vis);
        assertSame(put, returned);
        CellVisibility got = put.getCellVisibility();
        assertNotNull(got);
        assertEquals("PUBLIC", got.getExpression());
    }

    @Test
    public void testSetClusterIds_returnsSelfAndPersists() {
        AnyPut put = AnyPut.of("row");
        List<UUID> ids = Arrays.asList(UUID.randomUUID(), UUID.randomUUID());
        AnyPut returned = put.setClusterIds(ids);
        assertSame(put, returned);
        assertEquals(2, put.getClusterIds().size());
    }

    @Test
    public void testSetDurability_allLevels() {
        AnyDelete del = AnyDelete.of("row");
        for (Durability d : Durability.values()) {
            del.setDurability(d);
            assertEquals(d, del.getDurability());
        }
    }

    /**
     * A {@code null} durability is rejected at the call site: the wrapped HBase {@code Mutation}
     * would store it silently and only fail with a bare {@code NullPointerException} when the
     * mutation is finally encoded for the server.
     */
    @Test
    public void testSetDurability_null_throwsIAE() {
        AnyPut put = AnyPut.of("row");
        assertThrows(IllegalArgumentException.class, () -> put.setDurability(null));
        assertEquals(Durability.USE_DEFAULT, put.getDurability(), "A rejected value must not have been applied");
    }

    @Test
    public void testSetDurability_returnsSelfAndPersists() {
        AnyPut put = AnyPut.of("row");
        AnyPut returned = put.setDurability(Durability.SKIP_WAL);
        assertSame(put, returned);
        assertEquals(Durability.SKIP_WAL, put.getDurability());
    }

    @Test
    public void testSetTimestamp_returnsSelfAndPersists() {
        AnyPut put = AnyPut.of("row");
        long ts = 12345678L;
        AnyPut returned = put.setTimestamp(ts);
        assertSame(put, returned);
        assertEquals(ts, put.getTimestamp());
    }

    @Test
    public void testSetTTL_returnsSelfAndPersists() {
        AnyPut put = AnyPut.of("row");
        long ttl = 86400000L;
        AnyPut returned = put.setTTL(ttl);
        assertSame(put, returned);
        assertEquals(ttl, put.getTTL());
    }

    // Queries and results

    @Test
    public void testCellScanner_iteratesAllCellsAcrossFamilies() throws Exception {
        AnyPut put = AnyPut.of("row").addColumn("cf1", "q1", "v1").addColumn("cf1", "q2", "v2").addColumn("cf2", "q3", "v3");

        CellScanner scanner = put.cellScanner();
        assertNotNull(scanner);
        int count = 0;
        while (scanner.advance()) {
            assertNotNull(scanner.current());
            count++;
        }
        assertEquals(3, count);
    }

    @Test
    public void testGet_byteArrayFamilyQualifier_returnsCells() {
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        List<Cell> cells = put.get(Bytes.toBytes("cf"), Bytes.toBytes("q"));
        assertEquals(1, cells.size());
        assertEquals("row", Bytes.toString(org.apache.hadoop.hbase.CellUtil.cloneRow(cells.get(0))));
        assertEquals("cf", Bytes.toString(org.apache.hadoop.hbase.CellUtil.cloneFamily(cells.get(0))));
        assertEquals("q", Bytes.toString(org.apache.hadoop.hbase.CellUtil.cloneQualifier(cells.get(0))));
        assertEquals("v", Bytes.toString(org.apache.hadoop.hbase.CellUtil.cloneValue(cells.get(0))));
    }

    @Test
    public void testGet_missing_returnsEmptyList() {
        AnyPut put = AnyPut.of("row");
        List<Cell> cells = put.get("cf", "missing");
        assertNotNull(cells);
        assertEquals(0, cells.size());
    }

    @Test
    public void testGet_stringFamilyQualifier_returnsCells() {
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        List<Cell> cells = put.get("cf", "q");
        assertEquals(1, cells.size());
        assertEquals("row", Bytes.toString(org.apache.hadoop.hbase.CellUtil.cloneRow(cells.get(0))));
        assertEquals("cf", Bytes.toString(org.apache.hadoop.hbase.CellUtil.cloneFamily(cells.get(0))));
        assertEquals("q", Bytes.toString(org.apache.hadoop.hbase.CellUtil.cloneQualifier(cells.get(0))));
        assertEquals("v", Bytes.toString(org.apache.hadoop.hbase.CellUtil.cloneValue(cells.get(0))));
    }

    @Test
    public void testGetACL_initiallyNull() {
        AnyPut put = AnyPut.of("row");
        assertNull(put.getACL());
    }

    @Test
    public void testGetCellVisibility_initiallyNull() throws DeserializationException {
        AnyPut put = AnyPut.of("row");
        assertNull(put.getCellVisibility());
    }

    @Test
    public void testGetClusterIds_initiallyNullOrEmpty() {
        AnyPut put = AnyPut.of("row");
        List<UUID> ids = put.getClusterIds();
        if (ids != null) {
            assertEquals(0, ids.size());
        }
    }

    @Test
    public void testGetFamilyCellMap_twoFamilies() {
        AnyPut put = AnyPut.of("row").addColumn("cf1", "q1", "v1").addColumn("cf2", "q2", "v2");
        NavigableMap<byte[], List<Cell>> map = put.getFamilyCellMap();
        assertEquals(2, map.size());
    }

    @Test
    public void testGetFingerprint_returnsNonNullMap() {
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        Map<String, Object> fp = put.getFingerprint();
        assertNotNull(fp);
        assertTrue(fp.size() > 0);
    }

    @Test
    public void testGetRow_matchesRowKey() {
        AnyPut put = AnyPut.of("the-row");
        assertArrayEquals(Bytes.toBytes("the-row"), put.getRow());
    }

    @Test
    public void testGetTTL_default_isLongMaxValue() {
        AnyPut put = AnyPut.of("row");
        assertEquals(Long.MAX_VALUE, put.getTTL());
    }

    @Test
    public void testNumFamilies_countsDistinctFamilies() {
        AnyPut put = AnyPut.of("row").addColumn("cf1", "q1", "v1").addColumn("cf1", "q2", "v2").addColumn("cf2", "q3", "v3");
        assertEquals(2, put.numFamilies());
    }

    @Test
    public void testSize_countsAllCells() {
        AnyPut put = AnyPut.of("row").addColumn("cf1", "q1", "v1").addColumn("cf1", "q2", "v2").addColumn("cf2", "q3", "v3");
        assertEquals(3, put.size());
    }

    // Additional contracts

    @SuppressWarnings("deprecation")
    @Test
    public void testCompareTo_differentRows_returnsNonZero() {
        AnyPut a = AnyPut.of("k1");
        AnyPut b = AnyPut.of("k2");
        assertTrue(a.compareTo(b.val()) != 0);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testCompareTo_sameRow_returnsZero() {
        AnyPut a = AnyPut.of("k");
        AnyPut b = AnyPut.of("k");
        assertEquals(0, a.compareTo(b.val()));
    }

    @Test
    public void testHas_byteArrayFamilyQualifier() {
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        assertTrue(put.has(Bytes.toBytes("cf"), Bytes.toBytes("q")));
        assertFalse(put.has(Bytes.toBytes("cf"), Bytes.toBytes("missing")));
    }

    @Test
    public void testHas_byteArrayFamilyQualifierTimestamp() {
        long ts = 100L;
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", ts, "v");
        assertTrue(put.has(Bytes.toBytes("cf"), Bytes.toBytes("q"), ts));
    }

    @Test
    public void testHas_byteArrayFamilyQualifierTimestampValue() {
        long ts = 100L;
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", ts, "v");
        assertTrue(put.has(Bytes.toBytes("cf"), Bytes.toBytes("q"), ts, Bytes.toBytes("v")));
        assertFalse(put.has(Bytes.toBytes("cf"), Bytes.toBytes("q"), ts, Bytes.toBytes("other")));
    }

    @Test
    public void testHas_byteArrayFamilyQualifierValue() {
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        assertTrue(put.has(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v")));
        assertFalse(put.has(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("other")));
    }

    @Test
    public void testHas_stringFamilyQualifier_false() {
        AnyPut put = AnyPut.of("row");
        assertFalse(put.has("cf", "q"));
    }

    @Test
    public void testHas_stringFamilyQualifier_true() {
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        assertTrue(put.has("cf", "q"));
    }

    @Test
    public void testHas_stringFamilyQualifierTimestamp() {
        long ts = 7L;
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", ts, "v");
        assertTrue(put.has("cf", "q", ts));
        assertFalse(put.has("cf", "q", ts + 1));
    }

    @Test
    public void testHas_stringFamilyQualifierTimestampValue() {
        long ts = 7L;
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", ts, "v");
        assertTrue(put.has("cf", "q", ts, "v"));
        assertFalse(put.has("cf", "q", ts, "other"));
    }

    @Test
    public void testHas_stringFamilyQualifierValue() {
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        assertTrue(put.has("cf", "q", "v"));
        assertFalse(put.has("cf", "q", "other"));
    }

    @Test
    public void testHeapSize_returnsPositive() {
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        assertTrue(put.heapSize() > 0L);
    }

    @Test
    public void testIsEmpty_emptyAndNonEmpty() {
        AnyPut empty = AnyPut.of("row");
        assertTrue(empty.isEmpty());

        AnyPut nonEmpty = AnyPut.of("row").addColumn("cf", "q", "v");
        assertFalse(nonEmpty.isEmpty());
    }

    // ---- 2026-10-19 sliceP ----

    /** Pins the setCellVisibility doc: a CellVisibility with a null label expression fails with NPE during serialization. */
    @Test
    public void testSetCellVisibility_nullExpressionText_throwsNpe_sliceP() {
        AnyPut put = AnyPut.of("row");
        assertThrows(NullPointerException.class, () -> put.setCellVisibility(new CellVisibility(null)));
        assertNull(put.getAttribute(org.apache.hadoop.hbase.security.visibility.VisibilityConstants.VISIBILITY_LABELS_ATTR_KEY));
    }

    // ---- 2026-10-24 r2 sliceP ----

    @Test
    public void hasComparesEmptyWrappersUsingTheStoredEmptyValue() {
        final AnyPut put = AnyPut.of("row").addColumn("cf", "q", 5L, "v").addColumn("cf", "empty", 6L, (Object) null);
        final List<Object> emptyWrappers = Arrays.asList(null, java.util.Optional.empty(), java.util.OptionalInt.empty(),
                com.landawn.abacus.util.u.Optional.empty(), com.landawn.abacus.util.u.Nullable.empty(), com.landawn.abacus.util.Holder.of(null));

        org.junit.jupiter.api.Assertions.assertAll(emptyWrappers.stream().map(w -> (org.junit.jupiter.api.function.Executable) () -> {
            assertFalse(put.has("cf", "q", w));
            assertFalse(put.has("cf", "q", 5L, w));
            assertTrue(put.has("cf", "empty", w));
            assertFalse(put.has("cf", "empty", 5L, w));
            assertTrue(put.has("cf", "empty", 6L, w));
            assertFalse(put.has("cf", "other", w));
            assertFalse(put.has("cf", "other", 5L, w));
            assertFalse(put.has("missing", "q", w));
            assertFalse(put.has("missing", "q", 5L, w));
            assertEquals(1, put.numFamilies());
        }));

        assertTrue(put.has("cf", "q", java.util.Optional.of("v")));
        assertTrue(put.has("cf", "q", 5L, java.util.Optional.of("v")));
    }

    // ---- 2026-10-27 sliceP ----

    /**
     * Pins the has(String, String, Object) / has(String, String, long) overload note: a primitive int or long third argument
     * selects the timestamp overload, so it does not find a cell holding that number; a boxed value does.
     */
    @Test
    public void testHas_primitiveThirdArgument_isTimestampNotValue_sliceP() {
        final AnyPut counter = AnyPut.of("row").addColumn("stats", "visits", 5);
        final AnyPut stamped = AnyPut.of("row").addColumn("stats", "visits", 7L, "x");

        org.junit.jupiter.api.Assertions.assertAll(() -> assertFalse(counter.has("stats", "visits", 5)), () -> assertFalse(counter.has("stats", "visits", 5L)),
                () -> assertTrue(counter.has("stats", "visits", Integer.valueOf(5))), () -> assertTrue(counter.has("stats", "visits", (Object) 5)),
                () -> assertTrue(stamped.has("stats", "visits", 7)));
    }

    // ---- 2026-10-27 r2O ----

    /**
     * Pins the same overload note for the other primitives it names: a byte, short or char third argument also widens to the
     * timestamp overload (a char by its code: '5' is timestamp 53); the boxed values reach the value overload.
     */
    @Test
    public void testHas_primitiveByteShortCharThirdArgument_isTimestampNotValue_r2O() {
        final AnyPut counter = AnyPut.of("row").addColumn("stats", "visits", 5);
        final AnyPut stamped = AnyPut.of("row").addColumn("stats", "visits", 53L, "x");
        final byte b = 5;
        final short s = 5;
        final char c = '5';

        org.junit.jupiter.api.Assertions.assertAll(() -> assertFalse(counter.has("stats", "visits", b)), () -> assertFalse(counter.has("stats", "visits", s)),
                () -> assertFalse(counter.has("stats", "visits", c)), () -> assertTrue(counter.has("stats", "visits", Byte.valueOf(b))),
                () -> assertTrue(counter.has("stats", "visits", Short.valueOf(s))), () -> assertTrue(counter.has("stats", "visits", Character.valueOf(c))),
                () -> assertTrue(stamped.has("stats", "visits", c)));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testGetAndHas_nullFamilyOnNonEmptyMutation_returnsEmptyOrFalse_andNullFamilyMapThrowsNpe() {
        final byte[] q = Bytes.toBytes("q");
        final byte[] v = Bytes.toBytes("v");
        final AnyPut nonEmpty = AnyPut.of("row").addColumn("cf", "q", 10L, "v");

        // All 10 get/has overloads must not throw NPE when family is null on a non-empty TreeMap(BYTES_COMPARATOR).
        assertTrue(nonEmpty.get((String) null, "q").isEmpty());
        assertTrue(nonEmpty.get((byte[]) null, q).isEmpty());
        assertFalse(nonEmpty.has((String) null, "q"));
        assertFalse(nonEmpty.has((String) null, "q", 10L));
        assertFalse(nonEmpty.has((String) null, "q", "v"));
        assertFalse(nonEmpty.has((String) null, "q", 10L, "v"));
        assertFalse(nonEmpty.has((byte[]) null, q));
        assertFalse(nonEmpty.has((byte[]) null, q, 10L));
        assertFalse(nonEmpty.has((byte[]) null, q, v));
        assertFalse(nonEmpty.has((byte[]) null, q, 10L, v));

        // Preserves NPE when the underlying familyCellMap itself is null (even if family is null).
        final AnyPut nullMap = AnyPut.of("row");
        nullMap.val().setFamilyCellMap(null);
        assertThrows(NullPointerException.class, () -> nullMap.get((String) null, "q"));
        assertThrows(NullPointerException.class, () -> nullMap.get((byte[]) null, q));
        assertThrows(NullPointerException.class, () -> nullMap.has((String) null, "q"));
        assertThrows(NullPointerException.class, () -> nullMap.has((String) null, "q", 10L));
        assertThrows(NullPointerException.class, () -> nullMap.has((String) null, "q", "v"));
        assertThrows(NullPointerException.class, () -> nullMap.has((String) null, "q", 10L, "v"));
        assertThrows(NullPointerException.class, () -> nullMap.has((byte[]) null, q));
        assertThrows(NullPointerException.class, () -> nullMap.has((byte[]) null, q, 10L));
        assertThrows(NullPointerException.class, () -> nullMap.has((byte[]) null, q, v));
        assertThrows(NullPointerException.class, () -> nullMap.has((byte[]) null, q, 10L, v));
    }

    @Test
    public void testColumnFamilyAnnotationIsDocumented() {
        assertTrue(com.landawn.abacus.da.hbase.annotation.ColumnFamily.class.isAnnotationPresent(java.lang.annotation.Documented.class));
    }

    private static final class TestMutation extends AnyMutation<TestMutation> {
        protected TestMutation(final org.apache.hadoop.hbase.client.Mutation mutation) {
            super(mutation);
        }
    }
}
