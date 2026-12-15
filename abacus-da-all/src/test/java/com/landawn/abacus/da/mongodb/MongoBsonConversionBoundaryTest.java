package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetTime;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Stream;

import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import lombok.Data;

class MongoBsonConversionBoundaryTest {

    @ParameterizedTest
    @MethodSource("validEpochs")
    void exactDecimalEpochsPreserveTheMillisecond(final Number number, final long millis) {
        assertEquals(Instant.ofEpochMilli(millis), MongoDBBase.convertBsonValue(number, Instant.class));
    }

    static Stream<Arguments> validEpochs() {
        return Stream.of(Arguments.of(Decimal128.NEGATIVE_ZERO, 0L), Arguments.of(new Decimal128(123L), 123L),
                Arguments.of(BigDecimal.valueOf(Long.MIN_VALUE), Long.MIN_VALUE), Arguments.of(BigDecimal.valueOf(Long.MAX_VALUE), Long.MAX_VALUE));
    }

    @Test
    void outOfRangeAndNonFiniteEpochsAreRejectedBeforeNarrowing() {
        final BigDecimal below = BigDecimal.valueOf(Long.MIN_VALUE).subtract(BigDecimal.ONE);
        final BigDecimal above = BigDecimal.valueOf(Long.MAX_VALUE).add(BigDecimal.ONE);
        for (final Number number : List.of(below, above, new Decimal128(below), new Decimal128(above), Decimal128.NaN, Decimal128.POSITIVE_INFINITY,
                Decimal128.NEGATIVE_INFINITY)) {
            final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(number, Instant.class), number::toString);
            assertTrue(error.getMessage().contains("not a number of epoch milliseconds a long can hold"), error::getMessage);
        }
    }

    @Test
    void integralEpochValuesKeepTheirPrecisionAcrossNumericContainers() {
        final LongAdder counter = new LongAdder();
        counter.add(Long.MAX_VALUE);
        for (final Number number : List.of((byte) -1, (short) 42, new AtomicInteger(7), new AtomicLong(Long.MAX_VALUE),
                new LongAccumulator(Long::sum, Long.MIN_VALUE), counter, java.math.BigInteger.valueOf(Long.MAX_VALUE))) {
            assertEquals(Instant.ofEpochMilli(number.longValue()), MongoDBBase.convertBsonValue(number, Instant.class), number::toString);
        }
    }

    @Test
    void timeZoneRequiresAValidIdOrALegacyDocumentWithBothFields() {
        assertEquals("Asia/Tokyo", MongoDBBase.convertBsonValue("{\"ID\":\"Asia/Tokyo\",\"rawOffset\":32400000}", TimeZone.class).getID());
        for (final String invalid : List.of("{", "{\"ID\":\"Asia/Tokyo\"}", "{\"rawOffset\":0}", "{\"ID\":3,\"rawOffset\":0}")) {
            final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(invalid, TimeZone.class));
            assertTrue(error.getMessage().contains("Not the id or the JSON text of a time zone"), error::getMessage);
        }
    }

    @Test
    void malformedBitSetTextIsRejectedInsteadOfReturningAPartialSet() {
        assertEquals(BitSet.valueOf(new long[] { 5 }), MongoDBBase.convertBsonValue("{0, 2}", BitSet.class));
        for (final String invalid : List.of("", "[1]", "{1", "{1, -1}")) {
            final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(invalid, BitSet.class));
            assertTrue(error.getMessage().contains("not the text of a BitSet"), error::getMessage);
        }
    }

    @Test
    void temporalArrayTextAcceptsAnArrayOrOneElement() {
        final OffsetTime time = OffsetTime.parse("07:30-05:00");
        assertEquals(List.of(time), List.of(MongoDBBase.convertBsonValue("07:30-05:00", OffsetTime[].class)));
        assertEquals(List.of(time, time), List.of(MongoDBBase.convertBsonValue("[\"07:30-05:00\",\"07:30-05:00\"]", OffsetTime[].class)));
        assertEquals(List.of(Instant.EPOCH), List.of(MongoDBBase.convertBsonValue("[0]", Instant[].class)));
    }

    @Test
    void invalidDateTextPreservesTheParseFailureForArraysAndBoundCollections() {
        for (final Class<?> target : List.of(LocalDate[].class, Dates.class)) {
            final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue("2025-02-29", target));
            assertTrue(error.getMessage().contains("2025-02-29"), error::getMessage);
            assertInstanceOf(DateTimeException.class, error.getCause());
        }
    }

    @Test
    void binaryPropertiesKeepTheDeclaredContainerAndLeaveTheSourceDocumentAlone() {
        final Binary a = new Binary(new byte[] { 1 });
        final Binary b = new Binary(new byte[] { 2 });
        final List<Binary> source = List.of(b, a, b);
        final Document byKey = new Document("second", b).append("first", a);
        final Document doc = new Document("unique", source).append("sequence", source).append("sorted", byKey);
        final Payload payload = MongoDBBase.toEntity(doc, Payload.class);
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 2 });

        assertEquals(List.of(second, first), List.copyOf(payload.getUnique()));
        assertEquals(List.of(second, first, second), payload.getSequence());
        assertEquals(List.of("first", "second"), List.copyOf(payload.getSorted().keySet()));
        assertEquals(Map.of("first", first, "second", second), payload.getSorted());
        assertSame(b, source.getFirst());
        assertSame(a, byKey.get("first"));
        assertSame(source, doc.get("sequence"));
    }

    @Test
    void convertingALaterMapValueRetainsEarlierColumnsAndSourceTypes() {
        final Document doc = new Document("a", 7L).append("b", 8).append("c", 9L);
        final var dataset = MongoDBBase.extractData(List.of(doc), LongValues.class);

        assertEquals(List.of(7L), dataset.getColumn("a"));
        assertEquals(List.of(8L), dataset.getColumn("b"));
        assertEquals(List.of(9L), dataset.getColumn("c"));
        assertEquals(8, doc.get("b"));
    }

    @Test
    void literalFieldNamesAndEmptyDottedSegmentsArePreserved() {
        assertEquals(List.of("name"), MongoDBBase.splitPath("name"));
        assertEquals(List.of("", "a", "", "b", ""), MongoDBBase.splitPath(".a..b."));
    }

    public static class Dates extends ArrayList<LocalDate> {
        private static final long serialVersionUID = 1L;
    }

    public static class LongValues extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    @Data
    public static class Payload {
        private Set<ByteBuffer> unique;
        private LinkedList<ByteBuffer> sequence;
        private TreeMap<String, ByteBuffer> sorted;
    }
}
