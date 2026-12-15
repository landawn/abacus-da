package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.TimeZone;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.mongodb.MongoDBBaseFindings20261214Test.BufferSetBean;
import com.landawn.abacus.da.mongodb.MongoDBBaseFix20261214Test.BufferListBean;
import com.landawn.abacus.util.Holder;

/**
 * Base64 text stored for buffers inside wrappers and blank text for buffer collections, epoch numbers for nested wrappers of a
 * date-time class, and the JSON array text of epoch numbers for a {@code List<LocalDate>}.
 */
public class MongoDBBaseReviewFindings20261214Test {

    /** Blank text stored for a {@code List<ByteBuffer>} or {@code Set<ByteBuffer>} property is read as {@code null}: it threw a NullPointerException. */
    @Test
    public void blankTextForACollectionOfBuffers_isNull() {
        for (final String blank : new String[] { "", " ", " \t " }) {
            assertAll(blank, () -> assertNull(MongoDBBase.toEntity(new Document("buffers", blank), BufferListBean.class).getBuffers()),
                    () -> assertNull(MongoDBBase.toEntity(new Document("bufferSet", blank), BufferSetBean.class).getBufferSet()));
        }
    }

    /**
     * A single base64 text stored for an {@code Optional<List<ByteBuffer>>} or {@code List<Optional<ByteBuffer>>} property is read
     * as one buffer ready for reading, as for a {@code List<ByteBuffer>}: it came back positioned after its bytes.
     */
    @Test
    public void base64TextForBuffersInsideWrappers_isReadyForReading() {
        final ByteBuffer expected = ByteBuffer.wrap(new byte[] { 1, 2 });
        final Optional<List<ByteBuffer>> optionalList = MongoDBBase.toEntity(new Document("buffers", "AQI="), OptionalBufferListBean.class).getBuffers();
        final List<Optional<ByteBuffer>> listOfOptionals = MongoDBBase.toEntity(new Document("buffers", "AQI="), BufferOptionalListBean.class).getBuffers();

        assertAll(() -> assertEquals(1, optionalList.get().size()), () -> assertEquals(0, optionalList.get().get(0).position()),
                () -> assertEquals(expected, optionalList.get().get(0)), () -> assertEquals(1, listOfOptionals.size()),
                () -> assertEquals(0, listOfOptionals.get(0).get().position()), () -> assertEquals(expected, listOfOptionals.get(0).get()));
    }

    /**
     * A number no long holds (NaN, 1e300, an infinity), stored for a date-time class inside nested wrappers
     * ({@code Optional<Optional<Instant>>}, {@code Holder<Optional<Instant>>}), is rejected as for one wrapper: it was read as the
     * epoch or saturated to {@code Long.MAX_VALUE} milliseconds.
     */
    @Test
    public void epochNumberForANestedWrapperOfADateTime_isChecked() {
        for (final double value : new double[] { Double.NaN, 1e300, Double.NEGATIVE_INFINITY }) {
            assertAll(String.valueOf(value), () -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("at", value), NestedOptionalInstantBean.class));
                assertTrue(e.getMessage().contains("epoch milliseconds"), e.getMessage());
            }, () -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("at", value), HolderOptionalInstantBean.class));
                assertTrue(e.getMessage().contains("epoch milliseconds"), e.getMessage());
            });
        }

        assertAll(
                () -> assertEquals(Instant.ofEpochMilli(86_400_000L),
                        MongoDBBase.toEntity(new Document("at", 86_400_000L), NestedOptionalInstantBean.class).getAt().get().get()),
                () -> assertEquals(Instant.ofEpochMilli(86_400_000L),
                        MongoDBBase.toEntity(new Document("at", 86_400_000.0), HolderOptionalInstantBean.class).getAt().value().get()));
    }

    /**
     * The JSON array text of epoch numbers stored for a {@code List<LocalDate>} property is read in UTC, like a BSON date and like
     * the same text for a subclass of {@code ArrayList<LocalDate>}: in a zone west of UTC it read 1969-12-31.
     */
    @Test
    public void epochNumbersTextForAListOfLocalDates_isReadInUtc() {
        final TimeZone original = TimeZone.getDefault();

        try {
            for (final String zone : new String[] { "America/Los_Angeles", "Asia/Tokyo", "UTC" }) {
                TimeZone.setDefault(TimeZone.getTimeZone(zone));

                assertAll(zone,
                        () -> assertEquals(List.of(LocalDate.of(1970, 1, 1), LocalDate.of(1970, 1, 2)),
                                MongoDBBase.toEntity(new Document("dates", "[0, 86400000]"), LocalDateListBean.class).getDates()),
                        () -> assertEquals(List.of(LocalDate.of(1970, 1, 1), LocalDate.of(1970, 1, 2)),
                                MongoDBBase.toEntity(new Document("dates", "[0, 86400000]"), LocalDateSubclassBean.class).getDates()),
                        // text dates are not affected
                        () -> assertEquals(List.of(LocalDate.of(2024, 1, 2)),
                                MongoDBBase.toEntity(new Document("dates", "[\"2024-01-02\"]"), LocalDateListBean.class).getDates()));
            }
        } finally {
            TimeZone.setDefault(original);
        }
    }

    public static class OptionalBufferListBean {
        private Optional<List<ByteBuffer>> buffers;

        public Optional<List<ByteBuffer>> getBuffers() {
            return buffers;
        }

        public void setBuffers(final Optional<List<ByteBuffer>> buffers) {
            this.buffers = buffers;
        }
    }

    public static class BufferOptionalListBean {
        private List<Optional<ByteBuffer>> buffers;

        public List<Optional<ByteBuffer>> getBuffers() {
            return buffers;
        }

        public void setBuffers(final List<Optional<ByteBuffer>> buffers) {
            this.buffers = buffers;
        }
    }

    public static class NestedOptionalInstantBean {
        private Optional<Optional<Instant>> at;

        public Optional<Optional<Instant>> getAt() {
            return at;
        }

        public void setAt(final Optional<Optional<Instant>> at) {
            this.at = at;
        }
    }

    public static class HolderOptionalInstantBean {
        private Holder<Optional<Instant>> at;

        public Holder<Optional<Instant>> getAt() {
            return at;
        }

        public void setAt(final Holder<Optional<Instant>> at) {
            this.at = at;
        }
    }

    public static class LocalDateListBean {
        private List<LocalDate> dates;

        public List<LocalDate> getDates() {
            return dates;
        }

        public void setDates(final List<LocalDate> dates) {
            this.dates = dates;
        }
    }

    @SuppressWarnings("serial")
    public static class LocalDates extends ArrayList<LocalDate> {
    }

    public static class LocalDateSubclassBean {
        private LocalDates dates;

        public LocalDates getDates() {
            return dates;
        }

        public void setDates(final LocalDates dates) {
            this.dates = dates;
        }
    }

    public static class IntKeyMapBean {
        private java.util.Map<Integer, String> names;

        public java.util.Map<Integer, String> getNames() {
            return names;
        }

        public void setNames(final java.util.Map<Integer, String> names) {
            this.names = names;
        }
    }

    /**
     * Two keys of a stored map that are read as the same key of the declared key type ({@code "1"} and {@code "01"} as the
     * {@code Integer} 1) are rejected with an IllegalArgumentException naming both and the map type: the later entry silently replaced the earlier
     * one. Distinct keys, and a document read into a bean, are read as before.
     */
    @Test
    public void mapKeysReadAsTheSameKey_areRejected() {
        final Document twoOnes = new Document("names", new Document("1", "one").append("01", "leading zero"));
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(twoOnes, IntKeyMapBean.class));

        assertAll(() -> assertTrue(e.getMessage().contains("\"1\"") && e.getMessage().contains("\"01\""), e.getMessage()),
                () -> assertTrue(e.getMessage().contains("Map<Integer, String>"), e.getMessage()),
                () -> assertEquals(java.util.Map.of(1, "one", 2, "two"),
                        MongoDBBase.toEntity(new Document("names", new Document("1", "one").append("2", "two")), IntKeyMapBean.class).getNames()),
                // an unchanged key next to a converted one that equals it: also both named
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("names", new Document("1", "one").append(" 1", "space")), IntKeyMapBean.class)));
    }
}
