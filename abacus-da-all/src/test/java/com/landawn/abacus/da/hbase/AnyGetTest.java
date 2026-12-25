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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.AbstractCollection;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.filter.FirstKeyOnlyFilter;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;

/**
 * Unit tests for {@link AnyGet} (no live HBase), ordered to mirror {@code AnyGet.java}.
 */
public class AnyGetTest extends TestBase {

    // Factory methods: of(...)

    @Test
    public void testOf_stringRowKey() {
        AnyGet get = AnyGet.of("row-1");
        assertNotNull(get);
        assertArrayEquals(Bytes.toBytes("row-1"), get.getRow());
    }

    @Test
    public void testOf_byteArrayRowKey() {
        byte[] row = Bytes.toBytes("row-bytes");
        AnyGet get = AnyGet.of(row);
        assertArrayEquals(row, get.getRow());
    }

    @Test
    public void testOf_withOffsetAndLength() {
        AnyGet get = AnyGet.of("abcdefgh", 1, 3);
        assertArrayEquals(Bytes.toBytes("bcd"), get.getRow());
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

    @Test
    public void testOf_existingGet_wrapsSameInstance() {
        Get orig = new Get(Bytes.toBytes("orig"));
        orig.addFamily(Bytes.toBytes("cf1"));
        AnyGet wrapped = AnyGet.of(orig);
        assertArrayEquals(Bytes.toBytes("orig"), wrapped.getRow());
        assertTrue(wrapped.hasFamilies());
        assertSame(orig, wrapped.val());

        wrapped.addFamily("cf2");
        assertEquals(2, wrapped.numFamilies());
        assertEquals(2, orig.numFamilies());
    }

    @Test
    public void testOf_nullRowKeyOrGet_throwsIae() {
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of((Object) null));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of((Object) null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of((ByteBuffer) null));
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of((Get) null));
    }

    @Test
    public void testOf_emptyValueWrapperRowKey_throwsIae() {
        final List<Object> emptyWrappers = Arrays.asList(Optional.empty(), OptionalInt.empty(), com.landawn.abacus.util.u.Optional.empty(), Nullable.empty(),
                Holder.of(null));

        assertAll(emptyWrappers.stream().map(w -> (Executable) () -> {
            assertThrows(IllegalArgumentException.class, () -> AnyGet.of(w));
            assertThrows(IllegalArgumentException.class, () -> AnyGet.of(w, 0, 1));
        }));

        assertArrayEquals(Bytes.toBytes("k"), AnyGet.of(Optional.of("k")).getRow());
    }

    @Test
    public void testOf_operationAsRowKey_throwsIae() {
        final Object get = new Get(Bytes.toBytes("r"));
        final Object anyPut = AnyPut.of("r");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyGet.of(get)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyGet.of(get, 0, 1)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyGet.of(anyPut, 0, 1)));
    }

    // val()

    @Test
    public void testVal_returnsConsistentUnderlyingGet() {
        AnyGet get = AnyGet.of("row");
        Get underlying = get.val();
        assertNotNull(underlying);
        assertArrayEquals(Bytes.toBytes("row"), underlying.getRow());
        assertSame(underlying, get.val());
    }

    // Inherited covariant setters

    @Test
    public void testSetAttribute_byteArrayAndNullNameValidation() {
        final AnyGet get = AnyGet.of("row");
        final byte[] raw = Bytes.toBytes("raw-val");
        assertSame(get, get.setAttribute("trace", raw));
        assertSame(raw, get.getAttribute("trace"));
        assertSame(get, get.setAttribute("trace", (byte[]) null));
        assertNull(get.getAttribute("trace"));

        assertThrows(IllegalArgumentException.class, () -> get.setAttribute(null, raw));
        assertThrows(IllegalArgumentException.class, () -> get.setAttribute(null, "v"));
    }

    @Test
    public void testSetFilter_andGetter() {
        FirstKeyOnlyFilter filter = new FirstKeyOnlyFilter();
        AnyGet get = AnyGet.of("row").setFilter(filter);
        assertSame(filter, get.getFilter());
    }

    @Test
    public void testSetReplicaId_andGetter() {
        AnyGet get = AnyGet.of("row").setReplicaId(2);
        assertEquals(2, get.getReplicaId());
    }

    // addFamily / addColumn

    @Test
    public void testAddFamily_string() {
        AnyGet get = AnyGet.of("row");
        AnyGet returned = get.addFamily("cf");
        assertSame(get, returned);
        assertTrue(get.hasFamilies());
        assertEquals(1, get.numFamilies());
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

    @Test
    public void testAddFamily_stringDoesNotShareMutableBytesAcrossOperations() {
        AnyGet first = AnyGet.of("row-1").addFamily("shared_family");
        byte[] firstFamily = first.familySet().iterator().next();
        firstFamily[0] = (byte) 'X';

        AnyGet second = AnyGet.of("row-2").addFamily("shared_family");

        assertArrayEquals(Bytes.toBytes("shared_family"), second.familySet().iterator().next());
    }

    @Test
    public void testAddColumn_string() {
        AnyGet get = AnyGet.of("row").addColumn("cf", "q");
        assertTrue(get.hasFamilies());
    }

    @Test
    public void testAddColumn_byteArray() {
        AnyGet get = AnyGet.of("row").addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"));
        assertTrue(get.hasFamilies());
    }

    @Test
    public void testAddColumn_nullQualifierDenotesEmptyQualifier() {
        final AnyGet get = AnyGet.of("row").addColumn("cf", null).addColumn(Bytes.toBytes("cf2"), null);
        assertEquals(2, get.numFamilies());
        get.getFamilyMap().values().forEach(qualifiers -> assertArrayEquals(new byte[0], qualifiers.first()));
    }

    @Test
    public void testInvalidFamilies_rejectedBeforeChangingQuery() {
        final AnyGet query = AnyGet.of("row");
        for (final String name : new String[] { null, "", "f".repeat(128), "\u00e9".repeat(64) }) {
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
    public void testMaximumFamilyLengthAndEmptyQualifier_canBeSerialized() throws Exception {
        final String name = "\u00e9".repeat(63) + "x";
        final ClientProtos.Get wholeFamily = toProto(AnyGet.of("row").addFamily(name));
        assertEquals(127, wholeFamily.getColumn(0).getFamily().size());
        assertEquals(0, wholeFamily.getColumn(0).getQualifierCount());

        final ClientProtos.Get column = toProto(AnyGet.of("row").addColumn(Bytes.toBytes(name), null).setColumnFamilyTimeRange(name, 1L, 2L));
        assertEquals(1, column.getColumnCount());
        assertEquals(127, column.getColumn(0).getFamily().size());
        assertTrue(column.getColumn(0).getQualifier(0).isEmpty());
        assertEquals(1, column.getCfTimeRangeCount());
        assertEquals(127, column.getCfTimeRange(0).getColumnFamily().size());
    }

    // getFamilyMap

    @Test
    public void testGetFamilyMap() {
        AnyGet get = AnyGet.of("row").addColumn("cf1", "q1").addFamily("cf2");
        Map<byte[], NavigableSet<byte[]>> map = get.getFamilyMap();
        assertNotNull(map);
        assertEquals(2, map.size());
    }

    // isCheckExistenceOnly / setCheckExistenceOnly

    @Test
    public void testSetCheckExistenceOnly_defaultsFalseAndPersists() {
        AnyGet get = AnyGet.of("row");
        assertFalse(get.isCheckExistenceOnly());
        AnyGet returned = get.setCheckExistenceOnly(true);
        assertSame(get, returned);
        assertTrue(get.isCheckExistenceOnly());
    }

    // getTimeRange / setTimeRange / setTimestamp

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
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of("row").setTimeRange(200L, 100L));
    }

    @Test
    public void testSetTimeRange_preservesDriverIOExceptionCause() throws IOException {
        final Get driverGet = mock(Get.class);
        final IOException failure = new IOException("get range");
        when(driverGet.setTimeRange(10, 20)).thenThrow(failure);

        final AnyGet request = AnyGet.of(driverGet);
        assertSame(failure, assertThrows(IllegalArgumentException.class, () -> request.setTimeRange(10, 20)).getCause());
    }

    @Test
    public void testSetTimestamp_persists() {
        AnyGet get = AnyGet.of("row").setTimestamp(123L);
        TimeRange range = get.getTimeRange();
        assertEquals(123L, range.getMin());
    }

    // getMaxVersions / readVersions / readAllVersions

    @Test
    public void testReadVersions_setsMaxVersions() {
        AnyGet get = AnyGet.of("row").readVersions(5);
        assertEquals(5, get.getMaxVersions());
    }

    @Test
    public void testReadVersions_zero_throws() {
        assertThrows(IllegalArgumentException.class, () -> AnyGet.of("row").readVersions(0));
    }

    @Test
    public void testReadAllVersions_setsMaxToIntegerMax() {
        AnyGet get = AnyGet.of("row").readAllVersions();
        assertEquals(Integer.MAX_VALUE, get.getMaxVersions());
    }

    // getMaxResultsPerColumnFamily / setMaxResultsPerColumnFamily / getRowOffsetPerColumnFamily / setRowOffsetPerColumnFamily

    @Test
    public void testSetMaxResultsPerColumnFamily() {
        AnyGet get = AnyGet.of("row").setMaxResultsPerColumnFamily(50);
        assertEquals(50, get.getMaxResultsPerColumnFamily());
    }

    @Test
    public void testSetRowOffsetPerColumnFamily() {
        AnyGet get = AnyGet.of("row").setRowOffsetPerColumnFamily(10);
        assertEquals(10, get.getRowOffsetPerColumnFamily());
    }

    // getCacheBlocks / setCacheBlocks

    @Test
    public void testSetCacheBlocks_andGetter() {
        AnyGet get = AnyGet.of("row").setCacheBlocks(false);
        assertFalse(get.getCacheBlocks());
        get.setCacheBlocks(true);
        assertTrue(get.getCacheBlocks());
    }

    // hasFamilies / numFamilies / familySet

    @Test
    public void testHasFamilies_emptyGet_returnsFalse() {
        AnyGet get = AnyGet.of("row");
        assertFalse(get.hasFamilies());
        assertEquals(0, get.numFamilies());
    }

    @Test
    public void testFamilySet() {
        AnyGet get = AnyGet.of("row").addFamily("cf1").addFamily("cf2");
        Set<byte[]> families = get.familySet();
        assertEquals(2, families.size());
    }

    // compareTo

    @SuppressWarnings("deprecation")
    @Test
    public void testCompareTo_sameAndDifferentRows() {
        AnyGet a = AnyGet.of("a");
        AnyGet b = AnyGet.of("b");
        assertTrue(a.compareTo(b) < 0);
        assertTrue(b.compareTo(a) > 0);
        assertEquals(0, a.compareTo(AnyGet.of("a")));
    }

    // hashCode / equals / toString

    @Test
    public void testHashCode_identityBasedOnWrappedGet() {
        AnyGet get = AnyGet.of("row");
        assertEquals(System.identityHashCode(get.val()), get.hashCode());
        assertEquals(get.hashCode(), AnyGet.of(get.val()).hashCode());
    }

    @Test
    public void testEquals_identityBasedOnWrappedGet() {
        AnyGet g1 = AnyGet.of("row");
        AnyGet g2 = AnyGet.of("row");
        AnyGet alias = AnyGet.of(g1.val());
        assertEquals(g1, g1);
        assertFalse(g1.equals(g2));
        assertTrue(g1.equals(alias));
        assertEquals(g1.hashCode(), alias.hashCode());
        assertFalse(g1.equals("not an AnyGet"));
        assertFalse(g1.equals(null));
    }

    @Test
    public void testToString_notNull() {
        AnyGet get = AnyGet.of("row").addColumn("cf", "q");
        assertNotNull(get.toString());
    }

    // toGet(Collection)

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
    public void testToGet_iteratesInputOnlyOnce() {
        AnyGet first = AnyGet.of("row-1");
        AnyGet second = AnyGet.of("row-2");
        CountingCollection anyGets = new CountingCollection(Arrays.asList(first, second));

        List<Get> gets = AnyGet.toGet(anyGets);

        assertEquals(1, anyGets.iteratorCalls);
        assertEquals(2, gets.size());
        assertSame(first.val(), gets.get(0));
        assertSame(second.val(), gets.get(1));
    }

    @Test
    public void testToGet_emptyCollection() {
        List<Get> gets = AnyGet.toGet(Collections.emptyList());
        assertEquals(0, gets.size());
    }

    @Test
    public void testToGet_nullCollectionOrNullElement_throws() {
        assertThrows(IllegalArgumentException.class, () -> AnyGet.toGet(null));
        AnyGet g1 = AnyGet.of("r1");
        assertThrows(IllegalArgumentException.class, () -> AnyGet.toGet(Arrays.asList(g1, null)));
    }

    // Helpers & Fixtures

    private static ClientProtos.Get toProto(final AnyGet get) throws IOException {
        return ProtobufUtil.toGet(get.val());
    }

    private static final class CountingCollection extends AbstractCollection<AnyGet> {
        private final List<AnyGet> delegate;
        private int iteratorCalls;

        private CountingCollection(final List<AnyGet> delegate) {
            this.delegate = delegate;
        }

        @Override
        public Iterator<AnyGet> iterator() {
            iteratorCalls++;
            return delegate.iterator();
        }

        @Override
        public int size() {
            return delegate.size();
        }
    }
}
