/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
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
import java.util.Optional;
import java.util.OptionalInt;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.BiFunction;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellScanner;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.exceptions.DeserializationException;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.visibility.CellVisibility;
import org.apache.hadoop.hbase.security.visibility.VisibilityConstants;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;

/**
 * Unit tests for the abstract base class {@link AnyMutation}, ordered to mirror
 * {@code AnyMutation.java}.
 */
public class AnyMutationTest extends TestBase {

    private static final byte[] ROW = Bytes.toBytes("row1");
    private static final byte[] CF = Bytes.toBytes("cf");
    private static final byte[] Q = Bytes.toBytes("q");

    // Constructor & shared copy/validation helpers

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

    @Test
    public void testCopyMutation_rejectsMissingDurabilityAndPreservesExplicitSync() {
        final Put source = new Put(Bytes.toBytes("row")).setDurability(Durability.FSYNC_WAL);
        assertEquals(Durability.FSYNC_WAL, AnyPut.of(source).getDurability());

        source.setDurability(null);
        assertThrows(IllegalArgumentException.class, () -> AnyPut.of(source));
    }

    @Test
    public void testFamilyMapFactories_copyRowKeyDefensively() {
        final List<BiFunction<byte[], NavigableMap<byte[], List<Cell>>, AnyMutation<?>>> factories = List.of((row, map) -> AnyPut.of(row, 5L, map),
                (row, map) -> AnyPut.of(Optional.of(row), 5L, map), (row, map) -> AnyDelete.of(row, 5L, map),
                (row, map) -> AnyDelete.of(Optional.of(row), 5L, map), (row, map) -> AnyIncrement.of(row, 5L, map), (row, map) -> AnyAppend.of(row, 5L, map));

        for (final BiFunction<byte[], NavigableMap<byte[], List<Cell>>, AnyMutation<?>> factory : factories) {
            final byte[] row = ROW.clone();
            final AnyMutation<?> mutation = factory.apply(row, emptyFamilyMap());

            row[3] = '2';

            assertArrayEquals(ROW, mutation.getRow(), mutation.getClass().getSimpleName());
        }
    }

    // Cell.getType() throws UnsupportedOperationException for the Minimum and Maximum key markers.
    @ParameterizedTest
    @EnumSource(value = KeyValue.Type.class, mode = EnumSource.Mode.EXCLUDE, names = "Put")
    public void testAddCell_rejectsEveryCellTypeOtherThanPut(final KeyValue.Type type) {
        final Cell cell = new KeyValue(ROW, CF, Q, 1L, type, Bytes.toBytes(1L));

        assertThrows(IllegalArgumentException.class, () -> AnyPut.of("row1").add(cell));
        assertThrows(IllegalArgumentException.class, () -> AnyIncrement.of("row1").add(cell));
        assertThrows(IllegalArgumentException.class, () -> AnyAppend.of("row1").add(cell));
    }

    @Test
    public void testCleanupAddedEmptyFamily_leavesNullOrNonEmptyEntriesUntouched() {
        final NavigableMap<byte[], List<Cell>> withNull = emptyFamilyMap();
        withNull.put(CF, null);
        AnyMutation.cleanupAddedEmptyFamily(withNull, 0, CF);
        assertTrue(withNull.containsKey(CF));
        assertNull(withNull.get(CF));

        final NavigableMap<byte[], List<Cell>> withCell = emptyFamilyMap();
        withCell.put(CF, List.of(new KeyValue(ROW, CF, Q, 1L, Bytes.toBytes("v"))));
        AnyMutation.cleanupAddedEmptyFamily(withCell, 0, CF);
        assertTrue(withCell.containsKey(CF));
        assertEquals(1, withCell.get(CF).size());
    }

    @Test
    public void testCheckRowLength_allowsNullRow() {
        assertNull(AnyMutation.checkRowLength(null));
    }

    // cellScanner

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

    // getDurability / setDurability

    @ParameterizedTest
    @EnumSource(Durability.class)
    public void testSetDurability_allLevelsReturnSelfAndPersist(final Durability durability) {
        AnyPut put = AnyPut.of("row");
        assertSame(put, put.setDurability(durability));
        assertEquals(durability, put.getDurability());

        AnyDelete del = AnyDelete.of("row");
        assertSame(del, del.setDurability(durability));
        assertEquals(durability, del.getDurability());
    }

    @Test
    public void testSetDurability_null_throwsIae() {
        AnyPut put = AnyPut.of("row");
        assertThrows(IllegalArgumentException.class, () -> put.setDurability(null));
        assertEquals(Durability.USE_DEFAULT, put.getDurability(), "A rejected value must not have been applied");
    }

    // getFamilyCellMap

    @Test
    public void testGetFamilyCellMap_emptyAndTwoFamilies() {
        AnyPut put = AnyPut.of("row");
        NavigableMap<byte[], List<Cell>> emptyMap = put.getFamilyCellMap();
        assertNotNull(emptyMap);
        assertEquals(0, emptyMap.size());

        put.addColumn("cf1", "q1", "v1").addColumn("cf2", "q2", "v2");
        assertEquals(2, put.getFamilyCellMap().size());
    }

    // getTimestamp / setTimestamp

    @Test
    public void testSetTimestamp_returnsSelfAndPersists() {
        AnyPut put = AnyPut.of("row");
        long ts = 12345678L;
        AnyPut returned = put.setTimestamp(ts);
        assertSame(put, returned);
        assertEquals(ts, put.getTimestamp());
    }

    // getClusterIds / setClusterIds

    @Test
    public void testGetClusterIds_initiallyNullOrEmpty() {
        AnyPut put = AnyPut.of("row");
        List<UUID> ids = put.getClusterIds();
        if (ids != null) {
            assertEquals(0, ids.size());
        }
    }

    @Test
    public void testSetClusterIds_returnsSelfAndPersists() {
        AnyPut put = AnyPut.of("row");
        List<UUID> ids = Arrays.asList(UUID.randomUUID(), UUID.randomUUID());
        AnyPut returned = put.setClusterIds(ids);
        assertSame(put, returned);
        assertEquals(2, put.getClusterIds().size());
    }

    // getCellVisibility / setCellVisibility

    @Test
    public void testGetCellVisibility_initiallyNull() throws DeserializationException {
        AnyPut put = AnyPut.of("row");
        assertNull(put.getCellVisibility());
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
    public void testSetCellVisibility_nullExpressionText_throwsNpe() {
        AnyPut put = AnyPut.of("row");
        assertThrows(NullPointerException.class, () -> put.setCellVisibility(new CellVisibility(null)));
        assertNull(put.getAttribute(VisibilityConstants.VISIBILITY_LABELS_ATTR_KEY));
    }

    // getACL / setACL

    @Test
    public void testGetACL_initiallyNull() {
        AnyPut put = AnyPut.of("row");
        assertNull(put.getACL());
    }

    @Test
    public void testSetACL_singleUser_returnsSelfAndStoresBytes() {
        AnyPut put = AnyPut.of("row");
        AnyPut returned = put.setACL("alice", new Permission(Permission.Action.READ));
        assertSame(put, returned);
        assertNotNull(put.getACL());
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
    public void testNullArguments_onPassThroughSetters_throwIae() {
        AnyPut put = AnyPut.of("row");
        assertThrows(IllegalArgumentException.class, () -> put.setClusterIds(null));
        assertThrows(IllegalArgumentException.class, () -> put.setCellVisibility(null));
        assertThrows(IllegalArgumentException.class, () -> put.setACL(null, new Permission(Permission.Action.READ)));
        assertThrows(IllegalArgumentException.class, () -> put.setACL("alice", (Permission) null));
        assertThrows(IllegalArgumentException.class, () -> put.setACL((Map<String, Permission>) null));
        assertTrue(put.getClusterIds().isEmpty());
        assertNull(put.getACL());

        assertThrows(NullPointerException.class, () -> put.setClusterIds(Arrays.asList((UUID) null)));
    }

    // getTTL / setTTL

    @Test
    public void testGetTTL_default_isLongMaxValue() {
        AnyPut put = AnyPut.of("row");
        assertEquals(Long.MAX_VALUE, put.getTTL());
    }

    @Test
    public void testSetTTL_returnsSelfAndPersists() {
        AnyPut put = AnyPut.of("row");
        long ttl = 86400000L;
        AnyPut returned = put.setTTL(ttl);
        assertSame(put, returned);
        assertEquals(ttl, put.getTTL());
    }

    // get(String/byte[], String/byte[])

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
        assertEquals("row", Bytes.toString(CellUtil.cloneRow(cells.get(0))));
        assertEquals("cf", Bytes.toString(CellUtil.cloneFamily(cells.get(0))));
        assertEquals("q", Bytes.toString(CellUtil.cloneQualifier(cells.get(0))));
        assertEquals("v", Bytes.toString(CellUtil.cloneValue(cells.get(0))));
    }

    @Test
    public void testGet_byteArrayFamilyQualifier_returnsCells() {
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        List<Cell> cells = put.get(Bytes.toBytes("cf"), Bytes.toBytes("q"));
        assertEquals(1, cells.size());
        assertEquals("row", Bytes.toString(CellUtil.cloneRow(cells.get(0))));
        assertEquals("cf", Bytes.toString(CellUtil.cloneFamily(cells.get(0))));
        assertEquals("q", Bytes.toString(CellUtil.cloneQualifier(cells.get(0))));
        assertEquals("v", Bytes.toString(CellUtil.cloneValue(cells.get(0))));
    }

    // has(...)

    @Test
    public void testHas_stringFamilyQualifier() {
        AnyPut empty = AnyPut.of("row");
        assertFalse(empty.has("cf", "q"));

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
    public void testHas_stringFamilyQualifierValue() {
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        assertTrue(put.has("cf", "q", "v"));
        assertFalse(put.has("cf", "q", "other"));
    }

    @Test
    public void testHas_stringFamilyQualifierTimestampValue() {
        long ts = 7L;
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", ts, "v");
        assertTrue(put.has("cf", "q", ts, "v"));
        assertFalse(put.has("cf", "q", ts, "other"));
    }

    @Test
    public void testHas_byteArrayFamilyQualifierVariants() {
        long ts = 100L;
        byte[] cf = Bytes.toBytes("cf");
        byte[] q = Bytes.toBytes("q");
        byte[] v = Bytes.toBytes("v");
        byte[] other = Bytes.toBytes("other");
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", ts, "v");

        assertTrue(put.has(cf, q));
        assertFalse(put.has(cf, Bytes.toBytes("missing")));
        assertTrue(put.has(cf, q, ts));
        assertTrue(put.has(cf, q, v));
        assertFalse(put.has(cf, q, other));
        assertTrue(put.has(cf, q, ts, v));
        assertFalse(put.has(cf, q, ts, other));
    }

    @Test
    public void testHas_usesSameValueEncodingAsMutation() {
        final byte[] family = Bytes.toBytes("cf");
        final byte[] qualifier = Bytes.toBytes("q");
        final AnyAppend append = AnyAppend.of("row").setTimestamp(7).addColumn(family, qualifier, null);
        assertTrue(append.has(family, qualifier, null));
        assertTrue(append.has(family, qualifier, 7, null));
        assertFalse(append.has(family, qualifier, 8, null));
        assertTrue(append.has("cf", "q", Optional.empty()));
        assertFalse(append.has("cf", "q", "x"));

        final AnyPut put = AnyPut.of("row").addColumn("cf", "q", Optional.of(new byte[0]));
        assertFalse(put.has(family, qualifier, null));
        assertTrue(put.has("cf", "q", Optional.of(new byte[0])));
    }

    @Test
    public void testHas_comparesEmptyWrappersUsingStoredEmptyValue() {
        final AnyPut put = AnyPut.of("row").addColumn("cf", "q", 5L, "v").addColumn("cf", "empty", 6L, (Object) null);
        final List<Object> emptyWrappers = Arrays.asList(null, Optional.empty(), OptionalInt.empty(), com.landawn.abacus.util.u.Optional.empty(),
                Nullable.empty(), Holder.of(null));

        assertAll(emptyWrappers.stream().map(w -> (Executable) () -> {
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

        assertTrue(put.has("cf", "q", Optional.of("v")));
        assertTrue(put.has("cf", "q", 5L, Optional.of("v")));
    }

    @Test
    public void testHas_primitiveThirdArgumentSelectsTimestampOverload() {
        final AnyPut counter = AnyPut.of("row").addColumn("stats", "visits", 5);
        final AnyPut stampedInt = AnyPut.of("row").addColumn("stats", "visits", 7L, "x");
        final AnyPut stampedChar = AnyPut.of("row").addColumn("stats", "visits", 53L, "x");
        final byte b = 5;
        final short s = 5;
        final char c = '5';

        assertAll(() -> assertFalse(counter.has("stats", "visits", b)), () -> assertFalse(counter.has("stats", "visits", s)),
                () -> assertFalse(counter.has("stats", "visits", c)), () -> assertFalse(counter.has("stats", "visits", 5)),
                () -> assertFalse(counter.has("stats", "visits", 5L)), () -> assertTrue(counter.has("stats", "visits", Byte.valueOf(b))),
                () -> assertTrue(counter.has("stats", "visits", Short.valueOf(s))), () -> assertTrue(counter.has("stats", "visits", Character.valueOf(c))),
                () -> assertTrue(counter.has("stats", "visits", Integer.valueOf(5))), () -> assertTrue(counter.has("stats", "visits", (Object) 5)),
                () -> assertTrue(stampedInt.has("stats", "visits", 7)), () -> assertTrue(stampedChar.has("stats", "visits", c)));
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
    @SuppressWarnings("deprecation")
    public void testGetAndHas_nullFamilyOnNonEmptyMutation_returnsEmptyOrFalse_andNullFamilyMapThrowsNpe() {
        final byte[] q = Bytes.toBytes("q");
        final byte[] v = Bytes.toBytes("v");
        final AnyPut nonEmpty = AnyPut.of("row").addColumn("cf", "q", 10L, "v");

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
    public void testHas_ignoresCellStoredUnderDifferentFamilyBucket() {
        final AnyPut put = AnyPut.of("row");
        final byte[] otherFamily = Bytes.toBytes("cf2");
        final Cell mismatchedFamilyCell = new KeyValue(ROW, otherFamily, Q, 10L, Bytes.toBytes("v"));
        put.val().getFamilyCellMap().put(CF, List.of(mismatchedFamilyCell));

        assertFalse(put.has(CF, Q));
        assertFalse(put.has(CF, Q, 10L));
        assertFalse(put.has(CF, Q, Bytes.toBytes("v")));
        assertFalse(put.has(CF, Q, 10L, Bytes.toBytes("v")));
    }

    // getRow / isEmpty / size / numFamilies / heapSize / compareTo

    @Test
    public void testGetRow_matchesRowKey() {
        AnyPut put = AnyPut.of("the-row");
        assertArrayEquals(Bytes.toBytes("the-row"), put.getRow());
    }

    @Test
    public void testIsEmpty_emptyAndNonEmpty() {
        AnyPut empty = AnyPut.of("row");
        assertTrue(empty.isEmpty());

        AnyPut nonEmpty = AnyPut.of("row").addColumn("cf", "q", "v");
        assertFalse(nonEmpty.isEmpty());
    }

    @Test
    public void testSize_andNumFamilies() {
        AnyPut put = AnyPut.of("row").addColumn("cf1", "q1", "v1").addColumn("cf1", "q2", "v2").addColumn("cf2", "q3", "v3");
        assertEquals(3, put.size());
        assertEquals(2, put.numFamilies());
    }

    @Test
    public void testHeapSize_returnsPositive() {
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        assertTrue(put.heapSize() > 0L);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testCompareTo_sameAndDifferentRows() {
        AnyPut a = AnyPut.of("k1");
        AnyPut b = AnyPut.of("k2");
        assertTrue(a.compareTo(b.val()) != 0);
        assertEquals(0, a.compareTo(AnyPut.of("k1").val()));
    }

    @Test
    public void testGetFingerprint_returnsNonNullMap() {
        AnyPut put = AnyPut.of("row").addColumn("cf", "q", "v");
        Map<String, Object> fp = put.getFingerprint();
        assertNotNull(fp);
        assertTrue(fp.size() > 0);
    }

    // Inherited methods across concrete mutation subclasses

    @Test
    public void testInheritedMethods_onConcreteSubclasses() {
        AnyDelete del = AnyDelete.of("row").setDurability(Durability.ASYNC_WAL);
        assertEquals(Durability.ASYNC_WAL, del.getDurability());
        assertArrayEquals(Bytes.toBytes("row"), del.getRow());

        AnyAppend app = AnyAppend.of("row").addColumn("cf", "q", "v");
        assertArrayEquals(Bytes.toBytes("row"), app.getRow());
        assertTrue(app.has("cf", "q"));
        assertFalse(app.isEmpty());
        assertEquals(1, app.size());
        assertEquals(1, app.numFamilies());

        AnyIncrement inc = AnyIncrement.of("row").addColumn("cf", "q", 5L);
        assertArrayEquals(Bytes.toBytes("row"), inc.getRow());
        assertTrue(inc.has("cf", "q"));
        assertFalse(inc.isEmpty());
        assertEquals(1, inc.size());
    }

    // Helpers & Fixtures

    private static NavigableMap<byte[], List<Cell>> emptyFamilyMap() {
        return new TreeMap<>(Bytes.BYTES_COMPARATOR);
    }

    private static final class TestMutation extends AnyMutation<TestMutation> {
        protected TestMutation(final Mutation mutation) {
            super(mutation);
        }
    }
}
