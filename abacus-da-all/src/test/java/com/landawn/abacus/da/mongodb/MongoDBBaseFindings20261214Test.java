package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.Date;
import java.util.List;
import java.util.Set;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.mongodb.MongoDBBaseFix20261214Test.BufferListBean;
import com.landawn.abacus.da.mongodb.MongoDBBaseFix20261214Test.DateBean;

/**
 * The base64 text earlier versions wrote for a buffer, stored as a single value for a {@code List<ByteBuffer>} property, and a
 * number of a {@link Number} class this library does not know, stored for a date-time property.
 */
public class MongoDBBaseFindings20261214Test {

    /** A {@link Number} class unknown to the epoch check, holding a floating value ({@code longValue()} saturates). */
    @SuppressWarnings("serial")
    static final class FloatingNumber extends Number {
        private final double value;

        FloatingNumber(final double value) {
            this.value = value;
        }

        @Override
        public int intValue() {
            return (int) value;
        }

        @Override
        public long longValue() {
            return (long) value;
        }

        @Override
        public float floatValue() {
            return (float) value;
        }

        @Override
        public double doubleValue() {
            return value;
        }

        @Override
        public String toString() {
            return String.valueOf(value);
        }
    }

    /**
     * A single base64 text stored for a {@code List<ByteBuffer>} property is read as one buffer ready for reading: it came back
     * positioned after its bytes, with nothing remaining.
     */
    @Test
    public void singleBase64TextForAListOfBuffers_isReadyForReading() {
        final ByteBuffer expected = ByteBuffer.wrap(new byte[] { 1, 2 });
        final List<ByteBuffer> buffers = MongoDBBase.toEntity(new Document("buffers", "AQI="), BufferListBean.class).getBuffers();

        final Set<ByteBuffer> bufferSet = MongoDBBase.toEntity(new Document("bufferSet", "AQI="), BufferSetBean.class).getBufferSet();

        assertAll(() -> assertEquals(1, buffers.size()), () -> assertEquals(0, buffers.get(0).position()), () -> assertEquals(2, buffers.get(0).remaining()),
                () -> assertEquals(expected, buffers.get(0)),
                // a Set holds the buffer ready for reading, and finds it by its bytes
                () -> assertEquals(1, bufferSet.size()), () -> assertEquals(2, bufferSet.iterator().next().remaining()),
                () -> assertTrue(bufferSet.contains(expected)));
    }

    public static class BufferSetBean {
        private Set<ByteBuffer> bufferSet;

        public Set<ByteBuffer> getBufferSet() {
            return bufferSet;
        }

        public void setBufferSet(final Set<ByteBuffer> bufferSet) {
            this.bufferSet = bufferSet;
        }
    }

    /**
     * A number of a class the epoch check does not know is checked by its value: one no long holds (1e300, NaN, an infinity) is
     * rejected, where it was read as an integral number and saturated to the millisecond {@code Long.MAX_VALUE}.
     */
    @Test
    public void epochNumberOfAnUnknownClass_isCheckedByItsValue() {
        for (final double value : new double[] { 1e300, -1e300, Double.NaN, Double.POSITIVE_INFINITY }) {
            final FloatingNumber number = new FloatingNumber(value);
            final IllegalArgumentException single = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(number, Date.class));
            assertTrue(single.getMessage().contains("epoch milliseconds"), single.getMessage());

            final IllegalArgumentException property = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.toEntity(new Document("date", number), DateBean.class));
            assertTrue(property.getMessage().contains("epoch milliseconds"), property.getMessage());
        }

        assertEquals(1L, MongoDBBase.convertBsonValue(new FloatingNumber(1.5), Date.class).getTime());
        assertEquals(new Date(86400000L), MongoDBBase.toEntity(new Document("date", new FloatingNumber(86400000.0)), DateBean.class).getDate());
    }
}
