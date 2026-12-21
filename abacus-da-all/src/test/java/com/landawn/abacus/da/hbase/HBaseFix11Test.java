/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.junit.jupiter.api.Test;

class HBaseFix11Test {

    private static final long TS = 1234L;

    /** Builds the mutation through an {@code Any*} sliced row-key factory. */
    @FunctionalInterface
    private interface Factory {
        Mutation create(Object rowKey, int rowOffset, int rowLength, long timestamp);
    }

    /** One sliced factory and the plain conversion-then-slice construction it must match. */
    private record Case(String name, Factory actual, Factory expected) {
    }

    private static List<Case> cases() {
        final List<Case> result = new ArrayList<>();
        result.add(new Case("AnyPut.of(Object, int, int)", (k, o, l, t) -> AnyPut.of(k, o, l).val(),
                (k, o, l, t) -> new Put(HBaseExecutor.toRowKeyBytes(k), o, l)));
        result.add(new Case("AnyPut.of(Object, int, int, long)", (k, o, l, t) -> AnyPut.of(k, o, l, t).val(),
                (k, o, l, t) -> new Put(HBaseExecutor.toRowKeyBytes(k), o, l, t)));
        result.add(new Case("AnyDelete.of(Object, int, int)", (k, o, l, t) -> AnyDelete.of(k, o, l).val(),
                (k, o, l, t) -> new Delete(HBaseExecutor.toRowKeyBytes(k), o, l)));
        result.add(new Case("AnyDelete.of(Object, int, int, long)", (k, o, l, t) -> AnyDelete.of(k, o, l, t).val(),
                (k, o, l, t) -> new Delete(HBaseExecutor.toRowKeyBytes(k), o, l, t)));
        result.add(new Case("AnyAppend.of(Object, int, int)", (k, o, l, t) -> AnyAppend.of(k, o, l).val(),
                (k, o, l, t) -> new Append(HBaseExecutor.toRowKeyBytes(k), o, l)));
        result.add(new Case("AnyIncrement.of(Object, int, int)", (k, o, l, t) -> AnyIncrement.of(k, o, l).val(),
                (k, o, l, t) -> new Increment(HBaseExecutor.toRowKeyBytes(k), o, l)));
        return result;
    }

    private static byte[] content(final int n) {
        final byte[] bytes = new byte[n];

        for (int i = 0; i < n; i++) {
            bytes[i] = (byte) (i * 7 + 1);
        }

        return bytes;
    }

    // Each buffer has 12 remaining bytes that start past a non-zero position (and, for the sliced one, a non-zero arrayOffset).
    private static Map<String, ByteBuffer> buffers() {
        final Map<String, ByteBuffer> result = new LinkedHashMap<>();
        result.put("heap", ByteBuffer.wrap(content(20)).position(3).limit(15));
        result.put("heapSliced", ByteBuffer.wrap(content(30)).position(5).slice().position(2).limit(14));
        result.put("heapReadOnly", ByteBuffer.wrap(content(20)).position(4).limit(16).asReadOnlyBuffer());

        final ByteBuffer direct = ByteBuffer.allocateDirect(20);
        direct.put(content(20)).position(6).limit(18);
        result.put("direct", direct);

        final ByteBuffer directRo = ByteBuffer.allocateDirect(20);
        directRo.put(content(20)).position(1).limit(13);
        result.put("directReadOnly", directRo.asReadOnlyBuffer());
        return result;
    }

    private static Object outcome(final Factory factory, final Object rowKey, final int rowOffset, final int rowLength, final long timestamp) {
        try {
            final Mutation m = factory.create(rowKey, rowOffset, rowLength, timestamp);
            return List.of(new String(m.getRow(), java.nio.charset.StandardCharsets.ISO_8859_1), m.getTimestamp());
        } catch (final ArrayIndexOutOfBoundsException e) {
            // ByteBuffer slicing validates bounds before copying the buffer, producing a portable
            // slice message rather than JVM-internal System.arraycopy text.
            return e.getClass().getName();
        } catch (final RuntimeException e) {
            return e.getClass().getName() + ": " + e.getMessage();
        }
    }

    private static void assertSameOutcome(final Case c, final Object rowKey, final int rowOffset, final int rowLength, final long timestamp,
            final String label) {
        final int position = rowKey instanceof final ByteBuffer buf ? buf.position() : -1;
        final Object expected = outcome(c.expected(), rowKey, rowOffset, rowLength, timestamp);
        final Object actual = outcome(c.actual(), rowKey, rowOffset, rowLength, timestamp);

        assertEquals(expected, actual, c.name() + " " + label + " offset=" + rowOffset + " length=" + rowLength + " ts=" + timestamp);

        if (rowKey instanceof final ByteBuffer buf) {
            assertEquals(position, buf.position(), c.name() + " " + label + ": the buffer position must not move");
        }
    }

    /**
     * A valid slice of a heap, sliced (non-zero arrayOffset), read-only or direct ByteBuffer row key, positioned past its start,
     * yields the same row bytes (and timestamp) as converting the buffer's remaining bytes and slicing them, and leaves the
     * buffer's position where it was.
     */
    @Test
    void testByteBufferSliceMatchesConvertThenSlice() {
        final int[][] slices = { { 0, 1 }, { 0, 12 }, { 2, 3 }, { 11, 1 }, { 5, 7 } };

        for (final Case c : cases()) {
            for (final Map.Entry<String, ByteBuffer> e : buffers().entrySet()) {
                for (final int[] s : slices) {
                    assertSameOutcome(c, e.getValue(), s[0], s[1], TS, e.getKey());
                }
            }
        }

        // Row bytes are the buffer's bytes at position + offset, not at the start of the backing array.
        final ByteBuffer buf = ByteBuffer.wrap(content(20)).position(3);
        final byte[] expectedRow = { content(20)[5], content(20)[6], content(20)[7] };
        assertArrayEquals(expectedRow, AnyPut.of(buf, 2, 3).getRow());
        assertArrayEquals(expectedRow, AnyPut.of(buf, 2, 3, TS).getRow());
        assertArrayEquals(expectedRow, AnyDelete.of(buf, 2, 3).getRow());
        assertArrayEquals(expectedRow, AnyDelete.of(buf, 2, 3, TS).getRow());
        assertArrayEquals(expectedRow, AnyAppend.of(buf, 2, 3).getRow());
        assertArrayEquals(expectedRow, AnyIncrement.of(buf, 2, 3).getRow());
        assertEquals(3, buf.position());
    }

    /**
     * An invalid slice of a ByteBuffer row key (zero, negative or oversized length, negative offset, a range past the remaining
     * bytes, int overflow of offset + length, an empty buffer) and a negative timestamp fail with the same exception type and
     * message, in the same precedence, as converting the buffer and calling the HBase sliced constructor.
     */
    @Test
    void testByteBufferInvalidSliceFailsAsConvertThenSlice() {
        final int[][] slices = { { 0, 0 }, { -1, 0 }, { -1, 2 }, { 0, -1 }, { -1, -1 }, { 12, 1 }, { 1, 12 }, { 0, 13 }, { 0, 32768 }, { 0, 32767 },
                { 5, Integer.MAX_VALUE }, { Integer.MAX_VALUE, 1 }, { Integer.MIN_VALUE, 1 }, { 1, Integer.MIN_VALUE } };

        for (final Case c : cases()) {
            for (final Map.Entry<String, ByteBuffer> e : buffers().entrySet()) {
                for (final int[] s : slices) {
                    assertSameOutcome(c, e.getValue(), s[0], s[1], TS, e.getKey());
                    assertSameOutcome(c, e.getValue(), s[0], s[1], -1L, e.getKey() + " negative ts");
                }

                // A valid slice with a negative timestamp.
                assertSameOutcome(c, e.getValue(), 2, 3, -1L, e.getKey() + " negative ts");
            }

            final ByteBuffer empty = ByteBuffer.allocate(4).position(4);
            assertSameOutcome(c, empty, 0, 0, TS, "empty");
            assertSameOutcome(c, empty, 0, 1, TS, "empty");
            assertSameOutcome(c, ByteBuffer.allocateDirect(0), 0, 1, TS, "empty direct");
        }

        // The documented exception types themselves.
        final ByteBuffer buf = ByteBuffer.wrap(content(8)).position(2);
        assertEquals(IllegalArgumentException.class, thrown(() -> AnyPut.of(buf, 0, 0)).getClass());
        assertEquals(NegativeArraySizeException.class, thrown(() -> AnyDelete.of(buf, 0, -1)).getClass());
        assertEquals(ArrayIndexOutOfBoundsException.class, thrown(() -> AnyAppend.of(buf, -1, 2)).getClass());
        assertEquals(ArrayIndexOutOfBoundsException.class, thrown(() -> AnyIncrement.of(buf, 4, 3)).getClass());
        assertEquals(IllegalArgumentException.class, thrown(() -> AnyPut.of(buf, 0, 2, -1L)).getClass());
        assertEquals(2, buf.position());
    }

    /**
     * Other key types, including wrapped buffers, must match the HBase sliced constructor applied to the converted bytes.
     */
    @Test
    void testNonByteBufferRowKeysUnchanged() {
        final List<Object> keys = new ArrayList<>();
        keys.add(null);
        keys.add("prefix:user123:suffix");
        keys.add(content(10));
        keys.add(Optional.of(ByteBuffer.wrap(content(20)).position(3)));
        keys.add(Optional.empty());
        keys.add(12345L);
        keys.add(new Put(content(4)));

        final int[][] slices = { { 0, 1 }, { 2, 5 }, { 0, 0 }, { -1, 2 }, { 0, -1 }, { 1, 100 } };

        for (final Case c : cases()) {
            for (final Object key : keys) {
                for (final int[] s : slices) {
                    assertSameOutcome(c, key, s[0], s[1], TS, String.valueOf(key));
                }
            }
        }
    }

    /**
     * A short slice of a large ByteBuffer row key copies only the slice: building it allocates far less than the buffer's remaining
     * bytes (an 8-byte key in an 8 MB buffer would cost an 8 MB copy per call if the remaining bytes were materialized), for heap
     * and direct buffers alike.
     */
    @Test
    void testByteBufferSliceDoesNotCopyRemainingBytes() {
        final java.lang.management.ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        assumeTrue(bean instanceof com.sun.management.ThreadMXBean);
        final com.sun.management.ThreadMXBean mx = (com.sun.management.ThreadMXBean) bean;
        assumeTrue(mx.isThreadAllocatedMemorySupported() && mx.isThreadAllocatedMemoryEnabled());

        final int size = 8 << 20;
        final ByteBuffer heap = ByteBuffer.allocate(size).position(1);
        final ByteBuffer direct = ByteBuffer.allocateDirect(size).position(1);
        final long threadId = Thread.currentThread().threadId();
        final List<String> tooLarge = new ArrayList<>();

        final Map<String, Function<Object, byte[]>> factories = new LinkedHashMap<>();
        factories.put("AnyGet", key -> AnyGet.of(key, 2, 8).getRow());
        cases().forEach(c -> factories.put(c.name(), key -> c.actual().create(key, 2, 8, TS).getRow()));

        factories.forEach((name, slice) -> {
            for (final ByteBuffer buf : List.of(heap, direct)) {
                // Warm up (class loading and lambda linkage allocate on first use).
                assertNotNull(slice.apply(ByteBuffer.wrap(content(16)).position(1)));
                buf.put(3, (byte) 27);
                for (final Object key : List.of(buf, Optional.of(Optional.of(buf.asReadOnlyBuffer())))) {
                    final long before = mx.getThreadAllocatedBytes(threadId);
                    final byte[] row = slice.apply(key);
                    final long allocated = mx.getThreadAllocatedBytes(threadId) - before;

                    assertArrayEquals(new byte[] { 27, 0, 0, 0, 0, 0, 0, 0 }, row);
                    assertEquals(1, buf.position());

                    if (allocated >= (1 << 20)) {
                        tooLarge.add(name + " " + key.getClass().getSimpleName() + " allocated " + allocated + " bytes");
                    }
                }
            }
        });

        assertTrue(tooLarge.isEmpty(), tooLarge.toString());
    }

    /**
     * An invalid slice of a large ByteBuffer row key must fail before copying the buffer's remaining bytes
     * or allocating a slice array of {@code rowLength} bytes.
     */
    @Test
    void testByteBufferInvalidSliceDoesNotCopyRemainingBytes() {
        final java.lang.management.ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        assumeTrue(bean instanceof com.sun.management.ThreadMXBean);
        final com.sun.management.ThreadMXBean mx = (com.sun.management.ThreadMXBean) bean;
        assumeTrue(mx.isThreadAllocatedMemorySupported() && mx.isThreadAllocatedMemoryEnabled());

        final int size = 8 << 20;
        final ByteBuffer heap = ByteBuffer.allocate(size).position(1);
        final ByteBuffer direct = ByteBuffer.allocateDirect(size).position(1);
        final long threadId = Thread.currentThread().threadId();
        final List<String> tooLarge = new ArrayList<>();
        final int[][] invalidSlices = { { 0, 0 }, { 0, -1 }, { 0, 32768 }, { -1, 16 }, { size, 8 } };

        for (final ByteBuffer buf : List.of(heap, direct)) {
            for (final int[] s : invalidSlices) {
                for (final Object key : List.of(buf, Optional.of(buf))) {
                    // Warm up each path once on a tiny buffer.
                    thrown(() -> AnyGet.of(ByteBuffer.wrap(content(4)), s[0], s[1]));
                    thrown(() -> AnyPut.of(ByteBuffer.wrap(content(4)), s[0], s[1]));
                    thrown(() -> AnyDelete.of(ByteBuffer.wrap(content(4)), s[0], s[1]));
                    thrown(() -> AnyAppend.of(ByteBuffer.wrap(content(4)), s[0], s[1]));
                    thrown(() -> AnyIncrement.of(ByteBuffer.wrap(content(4)), s[0], s[1]));

                    final long before = mx.getThreadAllocatedBytes(threadId);
                    thrown(() -> AnyGet.of(key, s[0], s[1]));
                    thrown(() -> AnyPut.of(key, s[0], s[1]));
                    thrown(() -> AnyPut.of(key, s[0], s[1], TS));
                    thrown(() -> AnyDelete.of(key, s[0], s[1]));
                    thrown(() -> AnyDelete.of(key, s[0], s[1], TS));
                    thrown(() -> AnyAppend.of(key, s[0], s[1]));
                    thrown(() -> AnyIncrement.of(key, s[0], s[1]));
                    final long allocated = mx.getThreadAllocatedBytes(threadId) - before;

                    assertEquals(1, buf.position());
                    if (allocated >= (1 << 20)) {
                        tooLarge.add("slice=[" + s[0] + "," + s[1] + "] allocated " + allocated + " bytes");
                    }
                }
            }
        }

        assertTrue(tooLarge.isEmpty(), tooLarge.toString());
    }

    private static Throwable thrown(final Runnable r) {
        try {
            r.run();
        } catch (final Throwable e) {
            return e;
        }

        return fail("expected an exception");
    }
}
