/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.ref.WeakReference;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;

/**
 * Round-6 regressions of the driver-4 {@link CassandraExecutor}: arrays a registered driver codec decodes a collection column
 * into, and the static UDT-to-bean codec cache that kept closed sessions' driver contexts.
 */
public class CassandraExecutorFix6Test {

    public static class NumsBean {
        private List<Integer> nums;
        private List<String> texts;
        private Set<Long> longs;
        private List<byte[]> blobBytes;
        private List<java.nio.ByteBuffer> blobBuffers;
        private List<java.time.LocalDateTime> times;
        private List<int[]> intArrays;
        private List<String[]> stringArrays;
        private List<Object> objects;
        private java.nio.ByteBuffer buffer;

        public List<int[]> getIntArrays() {
            return intArrays;
        }

        public void setIntArrays(final List<int[]> intArrays) {
            this.intArrays = intArrays;
        }

        public List<String[]> getStringArrays() {
            return stringArrays;
        }

        public void setStringArrays(final List<String[]> stringArrays) {
            this.stringArrays = stringArrays;
        }

        public List<Object> getObjects() {
            return objects;
        }

        public void setObjects(final List<Object> objects) {
            this.objects = objects;
        }

        public java.nio.ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final java.nio.ByteBuffer buffer) {
            this.buffer = buffer;
        }

        public List<Integer> getNums() {
            return nums;
        }

        public void setNums(final List<Integer> nums) {
            this.nums = nums;
        }

        public List<String> getTexts() {
            return texts;
        }

        public void setTexts(final List<String> texts) {
            this.texts = texts;
        }

        public Set<Long> getLongs() {
            return longs;
        }

        public void setLongs(final Set<Long> longs) {
            this.longs = longs;
        }

        public List<byte[]> getBlobBytes() {
            return blobBytes;
        }

        public void setBlobBytes(final List<byte[]> blobBytes) {
            this.blobBytes = blobBytes;
        }

        public List<java.nio.ByteBuffer> getBlobBuffers() {
            return blobBuffers;
        }

        public void setBlobBuffers(final List<java.nio.ByteBuffer> blobBuffers) {
            this.blobBuffers = blobBuffers;
        }

        public List<java.time.LocalDateTime> getTimes() {
            return times;
        }

        public void setTimes(final List<java.time.LocalDateTime> times) {
            this.times = times;
        }
    }

    public static class PointBean {
        private Integer x;
        private String label;

        public Integer getX() {
            return x;
        }

        public void setX(final Integer x) {
            this.x = x;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    private static final java.time.Instant T1 = java.time.Instant.parse("2024-01-02T03:04:05Z");
    private static final java.time.Instant T2 = java.time.Instant.parse("2025-06-07T08:09:10Z");

    private static Row arrayRow(final ColumnDefinitions columns) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        // As registered driver codecs decode them: ExtraTypeCodecs.INT_LIST_TO_ARRAY, listToArrayOf(TEXT), LONG_LIST_TO_ARRAY for
        // a set<bigint>, BLOB_TO_ARRAY (byte[]) for the three blob columns (3, 4 and 9), listToArrayOf(TIMESTAMP) (Instant[]).
        // These byte[] blob columns are guards of a state the driver never produces: the registry returns the driver's
        // own codec for a blob column first, so a blob column always decodes as a ByteBuffer, whatever codecs are registered; a
        // byte[] reaches a row only through a custom type's codec or a collection codec's elements.
        when(row.getObject(0)).thenReturn(new int[] { 1, 2 });
        when(row.getObject(1)).thenReturn(new String[] { "a", "b" });
        when(row.getObject(2)).thenReturn(new long[] { 3, 4 });
        when(row.getObject(3)).thenReturn(new byte[] { 1, 2 });
        when(row.getObject(4)).thenReturn(new byte[] { 1, 2 });
        when(row.getObject(5)).thenReturn(new java.time.Instant[] { T1, T2 });
        when(row.getObject(6)).thenReturn(new int[] { 1, 2 });
        when(row.getObject(7)).thenReturn(new String[] { "x", "y" });
        when(row.getObject(8)).thenReturn(new String[] { "a", "b" });
        when(row.getObject(9)).thenReturn(new byte[] { 5, 6, 7 });
        return row;
    }

    private static ColumnDefinitions arrayColumns() {
        final String[] names = { "nums", "texts", "longs", "blobBytes", "blobBuffers", "times", "intArrays", "stringArrays", "objects", "buffer" };
        final DataType[] types = { DataTypes.listOf(DataTypes.INT), DataTypes.listOf(DataTypes.TEXT), DataTypes.setOf(DataTypes.BIGINT), DataTypes.BLOB,
                DataTypes.BLOB, DataTypes.listOf(DataTypes.TIMESTAMP), DataTypes.listOf(DataTypes.INT), DataTypes.listOf(DataTypes.TEXT),
                DataTypes.listOf(DataTypes.TEXT), DataTypes.BLOB };
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(types[i]);
        }

        return columns;
    }

    private static void assertArrayValues(final Object nums, final Object texts, final Object longs, final Object blobBytes, final Object blobBuffers,
            final Object times, final Object intArrays, final Object stringArrays, final Object objects, final Object buffer, final String path) {
        assertEquals(List.of(1, 2), nums, path);
        assertEquals(Integer.class, ((List<?>) nums).get(0).getClass(), path);
        assertEquals(List.of("a", "b"), texts, path);
        assertEquals(Set.of(3L, 4L), longs, path);
        assertEquals(1, ((List<?>) blobBytes).size(), path);
        org.junit.jupiter.api.Assertions.assertArrayEquals(new byte[] { 1, 2 }, (byte[]) ((List<?>) blobBytes).get(0), path);
        assertEquals(List.of(java.nio.ByteBuffer.wrap(new byte[] { 1, 2 })), blobBuffers, path);
        final java.time.ZoneId zone = java.time.ZoneId.systemDefault();
        assertEquals(List.of(java.time.LocalDateTime.ofInstant(T1, zone), java.time.LocalDateTime.ofInstant(T2, zone)), times, path);
        // An array of the element type itself is the one element, not split: List<int[]> [[1, 2]], List<String[]> [[x, y]] ...
        assertEquals(1, ((List<?>) intArrays).size(), path);
        org.junit.jupiter.api.Assertions.assertArrayEquals(new int[] { 1, 2 }, (int[]) ((List<?>) intArrays).get(0), path);
        assertEquals(1, ((List<?>) stringArrays).size(), path);
        org.junit.jupiter.api.Assertions.assertArrayEquals(new String[] { "x", "y" }, (String[]) ((List<?>) stringArrays).get(0), path);
        // ... while a List<Object> (an element type the array is an instance of, but not an array type) takes its elements.
        assertEquals(List.of("a", "b"), objects, path);
        // A byte[] into a ByteBuffer property is a readable buffer of its bytes on both paths (toEntity's was exhausted).
        final java.nio.ByteBuffer bytes = (java.nio.ByteBuffer) buffer;
        assertEquals(0, bytes.position(), path);
        assertEquals(3, bytes.remaining(), path);
        assertEquals(java.nio.ByteBuffer.wrap(new byte[] { 5, 6, 7 }), bytes, path);
    }

    // An array value for a collection property was taken as ONE element (isSingleElementOf): an int[] into
    // a List<Integer> failed with NumberFormatException "[1, 2] is not a valid Integer" and a String[] into a List<String> became
    // [[a, b]], on toEntity and on extractData. An array (not byte[]) is now converted as the driver collection of its elements, so
    // its elements also get the CQL element rules (an Instant[] of timestamps into a List<LocalDateTime>: the JVM default zone;
    // N.convert alone failed). A byte[] (a blob) stays the one element: List<byte[]> [[1, 2]], List<ByteBuffer> [its buffer], not
    // split byte by byte. (Driver 4 decodes a CQL time as LocalTime, so the 3.x time-nanoseconds rule has no 4.x array analogue.)
    @Test
    public void testArrayDriverValueGetsTheCollectionElementRulesAndByteArrayStaysOneBlob() {
        final ColumnDefinitions columns = arrayColumns();
        final NumsBean bean = CassandraExecutor.toEntity(arrayRow(columns), NumsBean.class);

        assertArrayValues(bean.getNums(), bean.getTexts(), bean.getLongs(), bean.getBlobBytes(), bean.getBlobBuffers(), bean.getTimes(), bean.getIntArrays(),
                bean.getStringArrays(), bean.getObjects(), bean.getBuffer(), "toEntity");

        final Row secondRow = arrayRow(columns); // created before stubbing another mock
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getColumnDefinitions()).thenReturn(columns);
        when(resultSet.iterator()).thenReturn(List.of(secondRow).iterator());
        final com.landawn.abacus.util.Dataset dataset = CassandraExecutor.extractData(resultSet, NumsBean.class);

        assertArrayValues(dataset.getColumn("nums").get(0), dataset.getColumn("texts").get(0), dataset.getColumn("longs").get(0),
                dataset.getColumn("blobBytes").get(0), dataset.getColumn("blobBuffers").get(0), dataset.getColumn("times").get(0),
                dataset.getColumn("intArrays").get(0), dataset.getColumn("stringArrays").get(0), dataset.getColumn("objects").get(0),
                dataset.getColumn("buffer").get(0), "extractData");
    }

    // The static UDT-to-bean codec cache keyed on (and its codecs held) the driver's UserDefinedType, whose
    // AttachmentPoint is the session's driver context, so a closed session's context stayed reachable (up to 1024 entries).
    // The cache now holds only session-independent data (field names, bean binding).
    @Test
    public void test_udtBeanReadDoesNotRetainTheUserTypesAttachmentPoint() throws Exception {
        final WeakReference<AttachmentPoint> attachment = readPointThroughDetachableUdt();

        for (int i = 0; i < 50 && attachment.get() != null; i++) {
            System.gc();
            Thread.sleep(20);
        }

        assertNull(attachment.get(), "the struct-bean codec cache keeps the user type's AttachmentPoint (driver context) reachable");
    }

    private static WeakReference<AttachmentPoint> readPointThroughDetachableUdt() throws Exception {
        final CodecRegistry registry = new DefaultCodecRegistry("fix6-retention");
        AttachmentPoint attachment = new AttachmentPoint() {
            @Override
            public ProtocolVersion getProtocolVersion() {
                return ProtocolVersion.V4;
            }

            @Override
            public CodecRegistry getCodecRegistry() {
                return registry;
            }
        };

        UserDefinedType udt = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("point"), false,
                List.of(CqlIdentifier.fromInternal("x"), CqlIdentifier.fromInternal("label")), List.of(DataTypes.INT, DataTypes.TEXT), attachment);
        UdtValue value = udt.newValue().setInt(0, 7).setString(1, "p");

        final Method toElementValue = CassandraExecutor.class.getDeclaredMethod("toElementValue", Type.class, Object.class);
        toElementValue.setAccessible(true);
        final PointBean bean = (PointBean) toElementValue.invoke(null, TypeFactory.getType(PointBean.class), value);
        assertEquals(7, bean.getX());
        assertEquals("p", bean.getLabel());

        // The cached binding still serves an equal user type of another attachment point (a reconnected session).
        final UserDefinedType other = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("point"), false,
                List.of(CqlIdentifier.fromInternal("x"), CqlIdentifier.fromInternal("label")), List.of(DataTypes.INT, DataTypes.TEXT), new AttachmentPoint() {
                    @Override
                    public ProtocolVersion getProtocolVersion() {
                        return ProtocolVersion.V4;
                    }

                    @Override
                    public CodecRegistry getCodecRegistry() {
                        return CodecRegistry.DEFAULT;
                    }
                });
        final PointBean second = (PointBean) toElementValue.invoke(null, TypeFactory.getType(PointBean.class), other.newValue().setInt(0, 8));
        assertEquals(8, second.getX());
        assertNull(second.getLabel());

        final WeakReference<AttachmentPoint> result = new WeakReference<>(attachment);
        attachment = null;
        udt = null;
        value = null;

        return result;
    }
}
