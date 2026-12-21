/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;

import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.filter.FirstKeyOnlyFilter;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.TestBase;

/**
 * Pure unit tests for {@link AnyGet} (no live HBase). Exercises factory
 * methods, the fluent builder API, and accessors inherited from
 * {@link AnyQuery}.
 */
public class AnyGetTest extends TestBase {

    // Construction and configuration

    @Test
    public void testSetCheckExistenceOnly_defaultsFalse() {
        AnyGet get = AnyGet.of("row");
        assertFalse(get.isCheckExistenceOnly());
    }

    // Factories and insert operations

    @Test
    public void testAddColumn_byteArray() {
        AnyGet get = AnyGet.of("row").addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"));
        assertTrue(get.hasFamilies());
    }

    // addColumn variants

    @Test
    public void testAddColumn_string() {
        AnyGet get = AnyGet.of("row").addColumn("cf", "q");
        assertTrue(get.hasFamilies());
    }

    // Updates and deletes

    @Test
    public void testFamilySet() {
        AnyGet get = AnyGet.of("row").addFamily("cf1").addFamily("cf2");
        Set<byte[]> families = get.familySet();
        assertEquals(2, families.size());
    }

    @Test
    public void testOf_withOffsetAndLength() {
        AnyGet get = AnyGet.of("abcdefgh", 1, 3);
        assertArrayEquals(Bytes.toBytes("bcd"), get.getRow());
    }

    @Test
    public void testReadAllVersions_setsMaxToIntegerMax() {
        AnyGet get = AnyGet.of("row").readAllVersions();
        assertEquals(Integer.MAX_VALUE, get.getMaxVersions());
    }

    // Version control

    @Test
    public void testReadVersions_setsMaxVersions() {
        AnyGet get = AnyGet.of("row").readVersions(5);
        assertEquals(5, get.getMaxVersions());
    }

    @Test
    public void testSetCacheBlocks_andGetter() {
        AnyGet get = AnyGet.of("row").setCacheBlocks(false);
        assertFalse(get.getCacheBlocks());
        get.setCacheBlocks(true);
        assertTrue(get.getCacheBlocks());
    }

    // CheckExistenceOnly

    @Test
    public void testSetCheckExistenceOnly_andGetter() {
        AnyGet get = AnyGet.of("row");
        AnyGet returned = get.setCheckExistenceOnly(true);
        assertSame(get, returned);
        assertTrue(get.isCheckExistenceOnly());
    }

    // AnyQuery inherited: filter, consistency, isolation, replica, lcfod

    @Test
    public void testSetFilter_andGetter() {
        FirstKeyOnlyFilter filter = new FirstKeyOnlyFilter();
        AnyGet get = AnyGet.of("row").setFilter(filter);
        assertSame(filter, get.getFilter());
    }

    // Result-limiting settings

    @Test
    public void testSetMaxResultsPerColumnFamily() {
        AnyGet get = AnyGet.of("row").setMaxResultsPerColumnFamily(50);
        assertEquals(50, get.getMaxResultsPerColumnFamily());
    }

    @Test
    public void testSetReplicaId_andGetter() {
        AnyGet get = AnyGet.of("row").setReplicaId(2);
        assertEquals(2, get.getReplicaId());
    }

    @Test
    public void testSetRowOffsetPerColumnFamily() {
        AnyGet get = AnyGet.of("row").setRowOffsetPerColumnFamily(10);
        assertEquals(10, get.getRowOffsetPerColumnFamily());
    }

    // Time range / timestamp

    @Test
    public void testSetTimeRange_andGetter() {
        AnyGet get = AnyGet.of("row").setTimeRange(100L, 200L);
        TimeRange range = get.getTimeRange();
        assertNotNull(range);
        assertEquals(100L, range.getMin());
        assertEquals(200L, range.getMax());
    }

    @Test
    public void testSetTimeRange_invalidRange_throws() {
        // maxStamp < minStamp should throw IllegalArgumentException (wrapped IOException)
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of("row").setTimeRange(200L, 100L));
    }

    @Test
    public void testSetTimestamp_persists() {
        AnyGet get = AnyGet.of("row").setTimestamp(123L);
        TimeRange range = get.getTimeRange();
        assertEquals(123L, range.getMin());
    }

    // Queries and results

    @Test
    public void testEquals_identityBasedOnWrappedGet() {
        AnyGet g1 = AnyGet.of("row");
        AnyGet g2 = AnyGet.of("row");
        AnyGet alias = AnyGet.of(g1.val());
        assertFalse(g1.equals(g2));
        assertTrue(g1.equals(alias));
        assertEquals(g1.hashCode(), alias.hashCode());
    }

    @Test
    public void testEquals_nonAnyGetObject_returnsFalse() {
        AnyGet get = AnyGet.of("row");
        assertFalse(get.equals("not an AnyGet"));
        assertFalse(get.equals(null));
    }

    // Family map accessors

    @Test
    public void testGetFamilyMap() {
        AnyGet get = AnyGet.of("row").addColumn("cf1", "q1").addFamily("cf2");
        Map<byte[], NavigableSet<byte[]>> map = get.getFamilyMap();
        assertNotNull(map);
        assertEquals(2, map.size());
    }

    @Test
    public void testHasFamilies_emptyGet_returnsFalse() {
        AnyGet get = AnyGet.of("row");
        assertFalse(get.hasFamilies());
        assertEquals(0, get.numFamilies());
    }

    @Test
    public void testHashCode_identityBasedOnWrappedGet() {
        AnyGet get = AnyGet.of("row");
        assertEquals(System.identityHashCode(get.val()), get.hashCode());
        assertEquals(get.hashCode(), AnyGet.of(get.val()).hashCode());
    }

    @Test
    public void testOf_copyExistingGet() {
        Get original = new Get(Bytes.toBytes("orig"));
        original.addFamily(Bytes.toBytes("cf"));

        AnyGet copy = AnyGet.of(original);

        assertNotNull(copy);
        assertArrayEquals(Bytes.toBytes("orig"), copy.getRow());
        assertTrue(copy.hasFamilies());
    }

    @Test
    public void testOf_existingGet_wrapsSameInstance() {
        // AnyGet.of(Get) wraps the provided Get directly (does NOT deep-copy).
        Get orig = new Get(Bytes.toBytes("k"));
        orig.addFamily(Bytes.toBytes("cf1"));
        AnyGet wrapped = AnyGet.of(orig);
        wrapped.addFamily("cf2");
        // val() returns the same underlying Get
        assertSame(orig, wrapped.val());
        assertEquals(2, wrapped.numFamilies());
    }

    // toGetList(Collection) static method

    @Test
    public void testToGet_collection() {
        AnyGet g1 = AnyGet.of("r1").addFamily("cf");
        AnyGet g2 = AnyGet.of("r2");

        List<Get> gets = AnyGet.toGet(Arrays.asList(g1, g2));

        assertEquals(2, gets.size());
        assertSame(g1.val(), gets.get(0));
        assertSame(g2.val(), gets.get(1));
    }

    @Test
    public void testToGet_collectionWithNull_throws() {
        // Null elements are rejected with IllegalArgumentException (consistent with AnyDelete.toDelete / AnyPut.toPut).
        AnyGet g1 = AnyGet.of("r1");
        assertThrows(IllegalArgumentException.class, () -> AnyGet.toGet(Arrays.asList(g1, null)));
    }

    @Test
    public void testToGet_emptyCollection() {
        List<Get> gets = AnyGet.toGet(Collections.<AnyGet> emptyList());
        assertEquals(0, gets.size());
    }

    @Test
    public void testToGet_nullCollection_throws() {
        assertThrows(IllegalArgumentException.class, () -> AnyGet.toGet(null));
    }

    // val()

    @Test
    public void testVal_returnsUnderlyingGet() {
        AnyGet get = AnyGet.of("row");
        Get underlying = get.val();
        assertNotNull(underlying);
        assertArrayEquals(Bytes.toBytes("row"), underlying.getRow());
    }

    // Additional contracts

    @Test
    public void testNullQualifierDenotesTheEmptyQualifier() {
        final AnyGet get = AnyGet.of("row").addColumn("cf", null).addColumn(Bytes.toBytes("cf2"), null);
        assertEquals(2, get.numFamilies());
        get.getFamilyMap().values().forEach(qualifiers -> assertArrayEquals(new byte[0], qualifiers.first()));
    }

    @Test
    public void testNullRowKey_rejectedWithIae() {
        // HBase's own row check reports a null row key with IllegalArgumentException on every factory.
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of((Object) null));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of((Object) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of((ByteBuffer) null));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of((Get) null));
    }

    @Test
    public void testAddFamily_byteArray() {
        AnyGet get = AnyGet.of("row").addFamily(Bytes.toBytes("cf"));
        assertTrue(get.hasFamilies());
        assertEquals(1, get.numFamilies());
    }

    @Test
    public void testAddFamily_multipleFamilies() {
        AnyGet get = AnyGet.of("row").addFamily("cf1").addFamily("cf2");
        assertEquals(2, get.numFamilies());
    }

    // addFamily variants

    @Test
    public void testAddFamily_string() {
        AnyGet get = AnyGet.of("row");
        AnyGet returned = get.addFamily("cf");
        assertSame(get, returned);
        assertTrue(get.hasFamilies());
        assertEquals(1, get.numFamilies());
    }

    @Test
    public void testAddFamily_stringDoesNotShareMutableBytesAcrossOperations() {
        AnyGet first = AnyGet.of("row-1").addFamily("shared_family");
        byte[] firstFamily = first.familySet().iterator().next();
        firstFamily[0] = (byte) 'X';

        AnyGet second = AnyGet.of("row-2").addFamily("shared_family");

        assertArrayEquals(Bytes.toBytes("shared_family"), second.familySet().iterator().next());
    }

    @Test
    public void testCompareTo_differentRows() {
        AnyGet a = AnyGet.of("a");
        AnyGet b = AnyGet.of("b");
        assertTrue(a.compareTo(b) < 0);
        assertTrue(b.compareTo(a) > 0);
    }

    // compareTo

    @Test
    public void testCompareTo_sameRow_returnsZero() {
        AnyGet a = AnyGet.of("k");
        AnyGet b = AnyGet.of("k");
        assertEquals(0, a.compareTo(b));
    }

    // equals, hashCode, toString

    @Test
    public void testEquals_sameInstance() {
        AnyGet get = AnyGet.of("row");
        assertEquals(get, get);
    }

    @Test
    public void testOf_byteArrayRowKey() {
        byte[] row = Bytes.toBytes("row-bytes");
        AnyGet get = AnyGet.of(row);
        assertArrayEquals(row, get.getRow());
    }

    @Test
    public void testOf_byteBufferRowKey() {
        ByteBuffer buf = ByteBuffer.wrap(Bytes.toBytes("xxrow-bb")).position(2);
        AnyGet get = AnyGet.of(buf);
        assertArrayEquals(Bytes.toBytes("row-bb"), get.getRow());
        assertEquals(2, buf.position(), "ByteBuffer.position() must be preserved");

        ByteBuffer direct = ByteBuffer.allocateDirect(10);
        direct.put(Bytes.toBytes("abrow-dir")).flip().position(2);
        AnyGet directGet = AnyGet.of(direct);
        assertArrayEquals(Bytes.toBytes("row-dir"), directGet.getRow());
        assertEquals(2, direct.position(), "Direct ByteBuffer.position() must be preserved");
    }

    // Factory methods: of(...) variants

    @Test
    public void testOf_stringRowKey() {
        AnyGet get = AnyGet.of("row-1");
        assertNotNull(get);
        assertArrayEquals(Bytes.toBytes("row-1"), get.getRow());
    }

    @Test
    public void testReadVersions_zero_throws() {
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of("row").readVersions(0));
    }

    @Test
    public void testToString_notNull() {
        AnyGet get = AnyGet.of("row").addColumn("cf", "q");
        String s = get.toString();
        assertNotNull(s);
    }

    @Test
    public void testVal_consistentAcrossCalls() {
        AnyGet get = AnyGet.of("row");
        assertSame(get.val(), get.val());
    }

    // ---- 2026-10-20 sliceF ----

    private static org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.Get toProto(final AnyGet get) throws java.io.IOException {
        return org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil.toGet(get.val());
    }

    @Test
    public void invalidFamiliesAreRejectedBeforeChangingTheQuery() {
        final AnyGet query = AnyGet.of("row");
        for (final String name : new String[] { null, "", "f".repeat(128), "é".repeat(64) }) {
            final byte[] family = name == null ? null : Bytes.toBytes(name);
            assertThrows(IllegalArgumentException.class, () -> query.addFamily(name));
            assertThrows(IllegalArgumentException.class, () -> query.addFamily(family));
            assertThrows(IllegalArgumentException.class, () -> query.addColumn(name, "q"));
            assertThrows(IllegalArgumentException.class, () -> query.addColumn(family, Bytes.toBytes("q")));
            assertThrows(IllegalArgumentException.class, () -> query.setColumnFamilyTimeRange(name, 1L, 2L));
            assertThrows(IllegalArgumentException.class, () -> query.setColumnFamilyTimeRange(family, 1L, 2L));
        }

        assertEquals(0, query.numFamilies());
        assertTrue(query.getColumnFamilyTimeRange().isEmpty());
    }

    @Test
    public void maximumFamilyLengthAndEmptyQualifierCanBeSerialized() throws Exception {
        final String name = "é".repeat(63) + "x";
        final var wholeFamily = toProto(AnyGet.of("row").addFamily(name));
        assertEquals(127, wholeFamily.getColumn(0).getFamily().size());
        assertEquals(0, wholeFamily.getColumn(0).getQualifierCount());

        final var column = toProto(AnyGet.of("row").addColumn(Bytes.toBytes(name), null).setColumnFamilyTimeRange(name, 1L, 2L));
        assertEquals(1, column.getColumnCount());
        assertEquals(127, column.getColumn(0).getFamily().size());
        assertTrue(column.getColumn(0).getQualifier(0).isEmpty());
        assertEquals(1, column.getCfTimeRangeCount());
        assertEquals(127, column.getCfTimeRange(0).getColumnFamily().size());
    }

    // ---- 2026-10-27 sliceP ----

    /** Pins the of(Object) @throws doc: an empty value wrapper row key has no bytes and is rejected like null. */
    @Test
    public void testOf_emptyValueWrapperRowKey_throwsIae_sliceP() {
        final List<Object> emptyWrappers = Arrays.asList(java.util.Optional.empty(), java.util.OptionalInt.empty(), com.landawn.abacus.util.u.Optional.empty(),
                com.landawn.abacus.util.u.Nullable.empty(), com.landawn.abacus.util.Holder.of(null));

        org.junit.jupiter.api.Assertions.assertAll(emptyWrappers.stream().map(w -> (org.junit.jupiter.api.function.Executable) () -> {
            assertThrows(IllegalArgumentException.class, () -> AnyGet.of(w));
            assertThrows(IllegalArgumentException.class, () -> AnyGet.of(w, 0, 1));
        }));

        assertArrayEquals(Bytes.toBytes("k"), AnyGet.of(java.util.Optional.of("k")).getRow());
    }

    // ---- 2026-10-27 r2O ----

    /**
     * Pins the row-key @throws docs of both Object factories: an HBase operation or Any* wrapper is not a row-key value and is
     * rejected (HBaseExecutor.toRowKeyBytes) instead of addressing the row named by its bean JSON.
     */
    @Test
    public void testOf_operationAsRowKey_throwsIae_r2O() {
        final Object get = new Get(Bytes.toBytes("r"));
        final Object anyPut = AnyPut.of("r");

        org.junit.jupiter.api.Assertions.assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyGet.of(get)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyGet.of(get, 0, 1)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyGet.of(anyPut, 0, 1)));
    }

    @Test
    public void testSetAttribute_byteArrayAndNullNameValidation() {
        final AnyGet get = AnyGet.of("row");
        final byte[] raw = Bytes.toBytes("raw-val");
        assertSame(get, get.setAttribute("trace", raw));
        assertSame(raw, get.getAttribute("trace"));
        assertSame(get, get.setAttribute("trace", (byte[]) null));
        assertEquals(null, get.getAttribute("trace"));

        assertThrows(IllegalArgumentException.class, () -> get.setAttribute(null, raw));
        assertThrows(IllegalArgumentException.class, () -> get.setAttribute(null, (Object) "v"));
    }
}
