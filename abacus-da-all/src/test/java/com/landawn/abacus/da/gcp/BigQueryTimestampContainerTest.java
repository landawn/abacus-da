/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.AbstractList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

import org.junit.jupiter.api.Test;

import com.alibaba.fastjson2.annotation.JSONField;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.google.cloud.Timestamp;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.annotation.JsonXmlConfig;
import com.landawn.abacus.annotation.JsonXmlField;

/** A scalar TIMESTAMP cell holds epoch seconds, also when it becomes the only element of a collection or array. */
class BigQueryTimestampContainerTest extends BigQueryExecutorTestSupport {
    private static final Field EVENT = Field.of("event", StandardSQLTypeName.TIMESTAMP);
    private static final FieldList SCALAR = FieldList.of(Field.of("values", StandardSQLTypeName.TIMESTAMP));
    private static final FieldList STRUCT = FieldList.of(fixBq2Struct("values", FieldList.of(EVENT)));
    private static final FieldList REPEATED = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.TIMESTAMP));
    // Whole seconds, a fraction down to microseconds, an exponent and a time before the epoch.
    private static final Map<String, Instant> CELLS = Map.of("1700000000", Instant.ofEpochSecond(1_700_000_000L), "1700000000.000001",
            Instant.ofEpochSecond(1_700_000_000L, 1_000), "1.7E9", Instant.ofEpochSecond(1_700_000_000L), "-1.5", Instant.ofEpochSecond(-2, 500_000_000));

    public record Scalar(Instant values) {
    }

    public record NestedIterable(List<Iterable<Instant>> values) {
    }

    public record Matrix(Instant[][] values) {
    }

    public record Instants(List<Instant> values) {
    }

    public record InstantSet(Set<Instant> values) {
    }

    public record SortedInstants(TreeSet<Instant> values) {
    }

    public record InstantArray(Instant[] values) {
    }

    public record Nested(List<List<Instant>> values) {
    }

    public record Wrapped(Optional<List<Optional<Instant>>> values) {
    }

    public record Dates(List<Date> values) {
    }

    public record ClientValues(List<Timestamp> values) {
    }

    public record Numbers(List<Long> values) {
    }

    public record InstantByName(Map<String, Instant> values) {
    }

    public record SortedByName(Map<String, TreeSet<Instant>> values) {
    }

    public record OptionalInstants(List<Optional<Instant>> values) {
    }

    public record InstantsByName(Map<String, List<Instant>> values) {
    }

    public record ArraysByName(Map<String, Instant[]> values) {
    }

    public record IterablesByName(Map<String, Iterable<Instant>> values) {
    }

    public record Event(List<Instant> event) {
    }

    public record EventHolder(Event values) {
    }

    public record NestedByName(Map<String, List<List<Instant>>> values) {
    }

    public record WrappedNested(List<Optional<List<Instant>>> values) {
    }

    public record InstantMaps(List<Map<String, List<Instant>>> values) {
    }

    private static FieldValue verifyRaw(final Object value) {
        return FieldValue.of(FieldValue.Attribute.PRIMITIVE, value);
    }

    private static <T> T read(final FieldList schema, final FieldValue cell, final Class<T> type) {
        return BigQueryExecutor.toEntity(schema, FieldValueList.of(List.of(cell), schema), type);
    }

    @Test
    void scalarCellBecomesTheOnlyElement() {
        CELLS.forEach((text, expected) -> {
            final FieldValue cell = verifyCell(text);
            assertEquals(List.of(expected), read(SCALAR, cell, Instants.class).values(), text);
            assertEquals(Set.of(expected), read(SCALAR, cell, InstantSet.class).values(), text);
            assertArrayEquals(new Instant[] { expected }, read(SCALAR, cell, InstantArray.class).values(), text);
            assertEquals(List.of(List.of(expected)), read(SCALAR, cell, Nested.class).values(), text);
            assertEquals(Optional.of(List.of(Optional.of(expected))), read(SCALAR, cell, Wrapped.class).values(), text);
            assertEquals(List.of(Date.from(expected)), read(SCALAR, cell, Dates.class).values(), text);
            assertEquals(List.of(Timestamp.ofTimeSecondsAndNanos(expected.getEpochSecond(), expected.getNano())),
                    read(SCALAR, cell, ClientValues.class).values(), text);
        });
    }

    @Test
    void topLevelArraysUseTheRowMapper() throws Exception {
        for (final var entry : CELLS.entrySet()) {
            fixBqStubResult(SCALAR, FieldValueList.of(List.of(verifyCell(entry.getKey())), SCALAR));
            assertArrayEquals(new Instant[] { entry.getValue() }, BigQueryExecutor.toList(mockTableResult, Instant[].class).getFirst(), entry.getKey());
        }
    }

    @Test
    void structMemberIsReadAlikeFromAClientCellAndEncodedText() {
        CELLS.forEach((text, expected) -> {
            for (final FieldValue cell : List.of(fixBqRecord(verifyCell(text)), verifyCell("{\"event\": \"" + text + "\"}"))) {
                assertEquals(Map.of("event", List.of(expected)), read(STRUCT, cell, InstantsByName.class).values(), text);
                assertArrayEquals(new Instant[] { expected }, read(STRUCT, cell, ArraysByName.class).values().get("event"), text);
                assertEquals(List.of(expected), read(STRUCT, cell, EventHolder.class).values().event(), text);
            }
            for (final FieldValue cell : List.of(fixBqRecord(verifyCell(text)), verifyCell("[\"" + text + "\"]"))) {
                assertEquals(List.of(List.of(expected)), read(STRUCT, cell, Nested.class).values(), text);
            }
        });
    }

    @Test
    void encodedTimestampMapsRequireSchemaNamesForEveryEntry() {
        final FieldValue known = verifyCell("{\"event\":\"1700000000\"}");
        final Instant expected = Instant.ofEpochSecond(1_700_000_000L);
        assertEquals(Map.of("event", expected), read(STRUCT, known, InstantByName.class).values());
        assertEquals(Map.of("event", List.of(expected)), read(STRUCT, known, InstantsByName.class).values());

        // An unknown name has no schema to distinguish timestamp seconds from ordinary JSON milliseconds.
        for (final String value : List.of("1500", "\"1700000000\"", "null")) {
            final FieldValue extra = verifyCell("{\"event\":\"1700000000\",\"x\":" + value + "}");
            assertThrows(IllegalArgumentException.class, () -> read(STRUCT, extra, InstantByName.class));
            assertThrows(IllegalArgumentException.class, () -> read(STRUCT, extra, InstantsByName.class));
        }
    }

    @Test
    void iterableRequiresAnArrayOrRepeatedFieldInBothRepresentations() {
        for (final FieldValue cell : List.of(fixBqRecord(verifyCell("1.5")), verifyCell("{\"event\":\"1.5\"}"), verifyCell("{\"event\":1500}"))) {
            assertThrows(IllegalArgumentException.class, () -> read(STRUCT, cell, IterablesByName.class));
        }
        assertThrows(IllegalArgumentException.class, () -> read(SCALAR, verifyCell("1.5"), NestedIterable.class));
        assertThrows(IllegalArgumentException.class, () -> read(REPEATED, fixBqRepeated(verifyCell("1.5")), NestedIterable.class));
        final String array = "[\"1.5\",2000]";
        for (final FieldValue cell : List.of(fixBqRecord(verifyCell(array)), verifyCell("{\"event\":" + array + "}"))) {
            assertEquals(List.of(Instant.ofEpochMilli(1500), Instant.ofEpochSecond(2)), read(STRUCT, cell, IterablesByName.class).values().get("event"));
        }
        final FieldList fields = FieldList.of(fixBq2Struct("values", FieldList.of(fixBqRepeatedField("event", StandardSQLTypeName.TIMESTAMP))));
        final FieldValue row = fixBqRecord(fixBqRepeated(verifyCell("1.5")));
        assertEquals(List.of(Instant.ofEpochMilli(1500)), read(fields, row, IterablesByName.class).values().get("event"));
    }

    @Test
    void timestampRoundingAndRangeAreCheckedBeforeConversion() {
        assertEquals(Instant.EPOCH.plusNanos(1000), read(SCALAR, verifyCell("0.0000005"), Scalar.class).values());
        assertEquals(Instant.EPOCH.minusNanos(1000), read(SCALAR, verifyCell("-5e-7"), Scalar.class).values());
        assertEquals(Instant.EPOCH, read(SCALAR, verifyCell("1e-1000000000"), Scalar.class).values());
        for (final long micros : new long[] { Long.MIN_VALUE, Long.MAX_VALUE }) {
            final Instant expected = Instant.ofEpochSecond(micros / 1_000_000, (micros % 1_000_000) * 1000);
            final FieldValue cell = FieldValue.of(FieldValue.Attribute.PRIMITIVE, Long.toString(micros), true);
            assertEquals(expected, read(SCALAR, cell, Scalar.class).values());
            final String seconds = java.math.BigDecimal.valueOf(micros, 6).toPlainString();
            assertEquals(expected, read(SCALAR, verifyCell(seconds), Scalar.class).values());
        }
        for (final String text : List.of("18446744073709.551616", "-18446744073709.551616", "9223372036854.7758075", "-9223372036854.7758085",
                "1e1000000000")) {
            assertThrows(ArithmeticException.class, () -> read(SCALAR, verifyCell(text), Scalar.class), text);
            assertThrows(ArithmeticException.class, () -> read(SCALAR, verifyCell(text), Instants.class), text);
            assertThrows(IllegalArgumentException.class, () -> read(REPEATED, fixBqRepeated(verifyCell(text)), Nested.class), text);
        }
        for (final String text : List.of("9223372036854775808", "-9223372036854775809")) {
            final FieldValue micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, text, true);
            assertThrows(NumberFormatException.class, () -> read(SCALAR, micros, Scalar.class), text);
        }
    }

    @Test
    void sequentialAndMixedRepeatedCellsRetainTheirOwnTimestampUnits() {
        final Instant epoch = Instant.ofEpochSecond(1_700_000_000L);
        final FieldValue seconds = verifyCell("1700000000");
        final FieldValue micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of("1000001"), true);
        final Instant supplied = Instant.ofEpochMilli(1500);
        final List<?> mixed = List.of(seconds, supplied, Optional.of(seconds), micros, List.of(supplied.toString()), 1500L);
        final List<List<Instant>> expected = List.of(List.of(epoch), List.of(supplied), List.of(epoch), List.of(Instant.ofEpochSecond(1, 1000)),
                List.of(supplied), List.of(supplied));
        final FieldValue cells = FieldValue.of(FieldValue.Attribute.REPEATED, mixed);
        assertEquals(expected, read(REPEATED, cells, Nested.class).values());
        assertEquals(expected.stream().map(Optional::of).toList(), read(REPEATED, cells, WrappedNested.class).values());

        final List<FieldValue> sequential = new AbstractList<>() {
            private final Iterator<FieldValue> iterator = List.of(seconds, verifyCell("1.5")).iterator();

            @Override
            public Iterator<FieldValue> iterator() {
                return iterator;
            }

            @Override
            public FieldValue get(final int index) {
                throw new AssertionError("Indexed access on a sequential column");
            }

            @Override
            public int size() {
                return 2;
            }
        };
        final FieldValue column = FieldValue.of(FieldValue.Attribute.REPEATED, sequential);
        assertArrayEquals(new Instant[][] { { epoch }, { supplied } }, read(REPEATED, column, Matrix.class).values());
    }

    @Test
    void repeatedCellsCanBeSingletonContainers() {
        final FieldValue cell = fixBqRepeated(verifyCell("1700000000"), verifyCell("1.5"));
        final List<List<Instant>> expected = List.of(List.of(Instant.ofEpochSecond(1_700_000_000L)), List.of(Instant.ofEpochMilli(1500)));
        assertEquals(expected, read(REPEATED, cell, Nested.class).values());
        assertEquals(expected, read(REPEATED, verifyCell("[\"1700000000\", \"1.5\"]"), Nested.class).values());
        final FieldValue mixed = verifyCell("[\"-0.000001\", 1500, \"1970-01-01T00:00:02Z\"]");
        assertEquals(List.of(Instant.ofEpochSecond(-1, 999_999_000), Instant.ofEpochMilli(1500), Instant.ofEpochSecond(2)),
                read(REPEATED, mixed, Instants.class).values());
    }

    @Test
    void suppliedAndNullElementsOfARepeatedColumn() {
        final Instant when = Instant.ofEpochMilli(1500);
        final List<List<Instant>> expected = List.of(List.of(when));
        for (final Object element : List.of("1.5", when, List.of(when), List.of(when.toString()))) {
            assertEquals(expected, read(REPEATED, verifyRaw(List.of(element)), Nested.class).values(), () -> "element " + element);
        }

        // A NULL cell stays null, or empty in a wrapper.
        final FieldValue partial = fixBqRepeated(verifyCell(null), verifyCell("1.5"));
        assertEquals(Arrays.asList(null, List.of(when)), read(REPEATED, partial, Nested.class).values());
        assertEquals(List.of(Optional.empty(), Optional.of(List.of(when))), read(REPEATED, partial, WrappedNested.class).values());
    }

    @Test
    void repeatedMembersAndRepeatedStructsDecodeEpochSeconds() {
        final Instant when = Instant.ofEpochMilli(1500);
        final FieldList repeatedMember = FieldList.of(fixBq2Struct("values", FieldList.of(fixBqRepeatedField("event", StandardSQLTypeName.TIMESTAMP))));
        for (final FieldValue cell : List.of(fixBqRecord(fixBqRepeated(verifyCell("1.5"))), verifyCell("{\"event\": [\"1.5\"]}"))) {
            assertEquals(Map.of("event", List.of(List.of(when))), read(repeatedMember, cell, NestedByName.class).values());
        }

        final FieldList repeatedStruct = FieldList.of(verifyRepeatedStruct("values", FieldList.of(EVENT)));
        final FieldValue cells = fixBqRepeated(fixBqRecord(verifyCell("1.5")), verifyCell("{\"event\": \"1.5\"}"));
        final Map<String, List<Instant>> expected = Map.of("event", List.of(when));
        assertEquals(List.of(expected, expected), read(repeatedStruct, cells, InstantMaps.class).values());
        assertEquals(List.of(expected), read(repeatedStruct, verifyRaw(List.of(Map.of("event", "1.5"))), InstantMaps.class).values());
    }

    @Test
    void suppliedStructMembersThatAreNoCellTextKeepTheirConversion() {
        final Instant when = Instant.ofEpochMilli(1500);
        for (final Object member : List.of(when, Date.from(when), List.of(when), List.of(when.toString()))) {
            assertEquals(Map.of("event", List.of(when)), read(STRUCT, fixBqRecord(verifyRaw(member)), InstantsByName.class).values(), () -> "member " + member);
        }
    }

    public record Formatted(@JsonXmlField(dateFormat = "yyyy-MM-dd", timeZone = "UTC") Date event) {
    }

    public record FormattedHolder(Formatted values) {
    }

    public record FormattedOptional(@JsonXmlField(dateFormat = "yyyy-MM-dd", timeZone = "UTC") Optional<Date> event) {
    }

    public record FormattedOptionalHolder(FormattedOptional values) {
    }

    public record FormattedList(@JsonXmlField(dateFormat = "yyyy-MM-dd", timeZone = "UTC") List<Date> event) {
    }

    public record FormattedListHolder(FormattedList values) {
    }

    public record CompactDay(@JsonXmlField(dateFormat = "yyyyMMdd", timeZone = "UTC") Date event) {
    }

    public record CompactDayHolder(CompactDay values) {
    }

    public record Millis(@JsonXmlField(dateFormat = "long", timeZone = "UTC") Date event) {
    }

    public record MillisHolder(Millis values) {
    }

    @Test
    void digitOnlyDateFormatsApplyToStringsWhileTimestampCellsKeepTheirUnits() {
        final FieldList strings = FieldList.of(fixBq2Struct("values", FieldList.of(Field.of("event", StandardSQLTypeName.STRING))));
        for (final FieldValue row : List.of(fixBqRecord(verifyCell("20240102")), verifyCell("{\"event\":\"20240102\"}"))) {
            assertEquals(Date.from(Instant.ofEpochSecond(20_240_102)), read(STRUCT, row, CompactDayHolder.class).values().event());
            assertEquals(Date.from(Instant.parse("2024-01-02T00:00:00Z")), read(strings, row, CompactDayHolder.class).values().event());
        }

        // "long" accepts any integer. Trying that format first would silently move valid seconds into 1970.
        for (final long epoch : new long[] { 1_700_000_000L, 1_700_000_000_000L }) {
            final FieldValue encoded = verifyCell("{\"event\":\"" + epoch + "\"}");
            for (final FieldValue row : List.of(fixBqRecord(verifyCell(Long.toString(epoch))), encoded)) {
                assertEquals(Date.from(Instant.ofEpochSecond(epoch)), read(STRUCT, row, MillisHolder.class).values().event());
                assertEquals(new Date(epoch), read(strings, row, MillisHolder.class).values().event());
            }
            assertEquals(new Date(epoch), read(STRUCT, verifyCell("{\"event\":" + epoch + "}"), MillisHolder.class).values().event());
        }
    }

    @Test
    void aDateFormatDoesNotRejectEpochSecondsInEncodedStructs() {
        CELLS.forEach((text, expected) -> {
            final Date date = Date.from(expected);
            for (final FieldValue cell : List.of(fixBqRecord(verifyCell(text)), verifyCell("{\"event\": \"" + text + "\"}"))) {
                assertEquals(date, read(STRUCT, cell, FormattedHolder.class).values().event(), text);
                assertEquals(Optional.of(date), read(STRUCT, cell, FormattedOptionalHolder.class).values().event(), text);
                assertEquals(List.of(date), read(STRUCT, cell, FormattedListHolder.class).values().event(), text);
            }
        });

        final FieldValue bare = verifyCell("{\"event\":1500}");
        final Date millis = new Date(1500);
        assertEquals(millis, read(STRUCT, bare, FormattedHolder.class).values().event());
        assertEquals(Optional.of(millis), read(STRUCT, bare, FormattedOptionalHolder.class).values().event());
        assertEquals(List.of(millis), read(STRUCT, bare, FormattedListHolder.class).values().event());

        // Other text still uses the format.
        final FieldValue day = verifyCell("{\"event\": \"2024-01-02\"}");
        final Date expected = Date.from(Instant.parse("2024-01-02T00:00:00Z"));
        assertEquals(expected, read(STRUCT, day, FormattedHolder.class).values().event());
        // Only a TIMESTAMP field holds epoch seconds: in a STRING field, digits are text for the format to read.
        final FieldList strings = FieldList.of(fixBq2Struct("values", FieldList.of(Field.of("event", StandardSQLTypeName.STRING))));
        assertThrows(RuntimeException.class, () -> read(strings, verifyCell("{\"event\": \"1.5\"}"), FormattedHolder.class));
    }

    @Test
    void blankStructMembersAreAbsentBeforeAnyContainerIsBuilt() {
        for (final String value : List.of("\"\"", "\" \"", "\"\\t\"", "null")) {
            final FieldValue row = verifyCell("{\"event\":" + value + "}");
            final Map<String, Object> expected = Collections.singletonMap("event", null);
            assertEquals(expected, read(STRUCT, row, InstantsByName.class).values());
            assertEquals(expected, read(STRUCT, row, SortedByName.class).values());
            assertEquals(expected, read(STRUCT, row, ArraysByName.class).values());
            assertNull(read(STRUCT, row, EventHolder.class).values().event());
            assertNull(read(STRUCT, row, FormattedListHolder.class).values().event());
        }
    }

    @Test
    void aJsonNullElementKeepsItsOptionalWhileASqlNullHasNoContainer() {
        assertNull(read(SCALAR, verifyCell(null), OptionalInstants.class).values());
        for (final String text : List.of("null", " null ", "[null]")) {
            final FieldValue cell = verifyCell(text);
            assertEquals(List.of(Optional.empty()), read(SCALAR, cell, OptionalInstants.class).values());
            assertArrayEquals(new Instant[] { null }, read(SCALAR, cell, InstantArray.class).values());
            assertThrows(IllegalArgumentException.class, () -> read(SCALAR, cell, SortedInstants.class));
        }
    }

    @Test
    void quotedTimestampCellsAndArrayElementsKeepTheClientsUnits() {
        for (final String text : List.of("\"1700000000\"", " \"1700000000\" ", "[\"1700000000\"]")) {
            final FieldValue cell = verifyCell(text);
            final Instant expected = Instant.ofEpochSecond(1_700_000_000L);
            assertEquals(List.of(expected), read(SCALAR, cell, Instants.class).values());
            assertArrayEquals(new Instant[] { expected }, read(SCALAR, cell, InstantArray.class).values());
            assertEquals(List.of(List.of(expected)), read(SCALAR, cell, Nested.class).values());
            assertEquals(Optional.of(List.of(Optional.of(expected))), read(SCALAR, cell, Wrapped.class).values());
        }
        for (final String text : List.of("1000001", "\"1000001\"", "[\"1000001\"]")) {
            final FieldValue micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, text, true);
            assertEquals(List.of(Instant.ofEpochSecond(1, 1000)), read(SCALAR, micros, Instants.class).values());
        }
        final FieldValue mixed = FieldValue.of(FieldValue.Attribute.PRIMITIVE, "[\"1000001\",1500]", true);
        assertEquals(List.of(Instant.ofEpochSecond(1, 1000), Instant.ofEpochMilli(1500)), read(SCALAR, mixed, Instants.class).values());
        assertThrows(ArithmeticException.class, () -> read(SCALAR, verifyCell("\"18446744073709.551616\""), Instants.class));
    }

    public record PacificDates(@JsonXmlField(dateFormat = "dd/MM/yyyy", timeZone = "America/Los_Angeles") Date[] values) {
    }

    public record WrappedDates(@JsonXmlField(dateFormat = "dd/MM/yyyy", timeZone = "UTC") Optional<List<Optional<Date>>> values) {
    }

    public record FormattedInstants(@JsonXmlField(dateFormat = "yyyy-MM-dd HH:mm:ss", timeZone = "America/Los_Angeles") List<Instant> values) {
    }

    public record FormattedNestedInstants(@JsonXmlField(dateFormat = "yyyy-MM-dd HH:mm:ss", timeZone = "UTC") List<List<Instant>> values) {
    }

    public record UnsupportedFormat(@JsonXmlField(dateFormat = "HH:mm:ss", timeZone = "UTC") List<java.time.LocalTime> values) {
    }

    @Test
    void wrappersAndRepeatedTimestampCellsRetainThePropertyFormat() {
        final Optional<Date> day = Optional.of(Date.from(Instant.parse("2024-01-02T00:00:00Z")));
        final var expected = Optional.of(List.of(day, Optional.empty(), Optional.of(new Date(1500))));
        final FieldValue json = verifyCell("[\"02/01/2024\",null,\"1.5\"]");
        final FieldValue cells = fixBqRepeated(verifyCell("02/01/2024"), verifyCell(null), verifyCell("1.5"));
        assertEquals(expected, read(SCALAR, json, WrappedDates.class).values());
        assertEquals(expected, read(REPEATED, cells, WrappedDates.class).values());
        assertEquals(Optional.empty(), read(SCALAR, verifyCell(" "), WrappedDates.class).values());

        final FieldValue time = verifyCell("2024-07-02 00:00:00");
        assertEquals(List.of(Instant.parse("2024-07-02T07:00:00Z")), read(SCALAR, time, FormattedInstants.class).values());
        assertThrows(IllegalArgumentException.class, () -> read(SCALAR, verifyCell("12:34:56"), UnsupportedFormat.class));
    }

    @Test
    void invalidFormattedTimestampReportsTheRepeatedElementIndexAndCause() {
        final FieldValue cells = fixBqRepeated(verifyCell("2024-01-02 00:00:00"), verifyCell("bad-date"));
        final var failure = assertThrows(IllegalArgumentException.class, () -> read(REPEATED, cells, FormattedNestedInstants.class));
        assertTrue(failure.getMessage().startsWith("Cannot decode values[1] as "), failure::getMessage);
        final var cause = assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        assertTrue(cause.getMessage().contains("bad-date"), cause::getMessage);
    }

    @Test
    void overflowingEpochInAFormattedWrapperKeepsTheArithmeticCause() {
        final FieldValue cells = fixBqRepeated(verifyCell("18446744073709.551616"));
        final var failure = assertThrows(IllegalArgumentException.class, () -> read(REPEATED, cells, WrappedDates.class));
        assertTrue(failure.getMessage().startsWith("Cannot decode values[0] as "), failure::getMessage);
        assertInstanceOf(ArithmeticException.class, failure.getCause());
    }

    public record JacksonDates(@JsonFormat(pattern = "dd/MM/yyyy", timezone = "America/Los_Angeles") List<Date> values) {
    }

    // Jackson's marker for an omitted zone must not be taken for a zone ID.
    @JsonXmlConfig(timeZone = "Asia/Tokyo")
    public record JacksonClassZone(@JsonFormat(pattern = "dd/MM/yyyy") List<Date> values) {
    }

    @JsonXmlConfig(timeZone = "Asia/Tokyo")
    public record FastjsonDates(@JSONField(format = "dd/MM/yyyy") Optional<Date[]> values) {
    }

    // The field's own pattern and zone win over those of another library.
    public record MixedDates(@JsonXmlField(dateFormat = "dd/MM/yyyy", timeZone = "UTC") @JsonFormat(pattern = "MM/dd/yyyy", timezone = "Asia/Tokyo") //
    List<Date> values) {
    }

    public record NumberFormatted(@JsonXmlField(numberFormat = "#.##") List<Instant> values) {
    }

    public record NumberFormattedMember(@JsonXmlField(numberFormat = "#.##") List<Instant> event) {
    }

    public record NumberFormattedHolder(NumberFormattedMember values) {
    }

    @Test
    void timestampElementsUseThePatternsOfTheOptionalJsonLibraries() {
        final Date pacific = Date.from(Instant.parse("2024-01-02T08:00:00Z"));
        final Date tokyo = Date.from(Instant.parse("2024-01-01T15:00:00Z"));
        final Date utc = Date.from(Instant.parse("2024-01-02T00:00:00Z"));
        for (final String text : List.of("02/01/2024", "\"02/01/2024\"", "[\"02/01/2024\"]")) {
            final FieldValue cell = verifyCell(text);
            assertEquals(List.of(pacific), read(SCALAR, cell, JacksonDates.class).values(), text);
            assertEquals(List.of(tokyo), read(SCALAR, cell, JacksonClassZone.class).values(), text);
            assertArrayEquals(new Date[] { tokyo }, read(SCALAR, cell, FastjsonDates.class).values().orElseThrow(), text);
            assertEquals(List.of(utc), read(SCALAR, cell, MixedDates.class).values(), text);
        }
        final FieldValue repeated = fixBqRepeated(verifyCell("02/01/2024"), verifyCell("1.5"));
        assertEquals(List.of(pacific, new Date(1500)), read(REPEATED, repeated, JacksonDates.class).values());
        assertArrayEquals(new Date[] { tokyo, new Date(1500) }, read(REPEATED, repeated, FastjsonDates.class).values().orElseThrow());
    }

    @Test
    void aNumberFormatDoesNotChangeHowTimestampElementsAreRead() {
        final Instant iso = Instant.parse("2024-01-02T03:04:05Z");
        final Instant epoch = Instant.ofEpochSecond(1_700_000_000L);
        assertEquals(List.of(iso), read(SCALAR, verifyCell(iso.toString()), NumberFormatted.class).values());
        assertEquals(List.of(epoch), read(SCALAR, verifyCell("1700000000"), NumberFormatted.class).values());
        assertEquals(List.of(epoch), read(REPEATED, fixBqRepeated(verifyCell("1700000000")), NumberFormatted.class).values());
        assertNull(read(SCALAR, verifyCell(" "), NumberFormatted.class).values());
        // An encoded member must not reach the number parser either.
        for (final FieldValue row : List.of(fixBqRecord(verifyCell("1700000000")), verifyCell("{\"event\":\"1700000000\"}"))) {
            assertEquals(List.of(epoch), read(STRUCT, row, NumberFormattedHolder.class).values().event());
        }
        assertEquals(List.of(iso), read(STRUCT, verifyCell("{\"event\":\"" + iso + "\"}"), NumberFormattedHolder.class).values().event());
    }

    @Test
    void formattedTimestampElementsUseThePropertyTimeZone() {
        final Date midnight = Date.from(Instant.parse("2024-01-02T00:00:00Z"));
        for (final String text : List.of("2024-01-02", "\"2024-01-02\"", "[\"2024-01-02\"]")) {
            assertEquals(List.of(midnight), read(STRUCT, fixBqRecord(verifyCell(text)), FormattedListHolder.class).values().event());
        }
        for (final String text : List.of("{\"event\":\"2024-01-02\"}", "{\"event\":[\"2024-01-02\"]}")) {
            assertEquals(List.of(midnight), read(STRUCT, verifyCell(text), FormattedListHolder.class).values().event());
        }
        // A non-ISO pattern and two different offsets catch use of the JVM's default time zone.
        final Date winter = Date.from(Instant.parse("2024-01-02T08:00:00Z"));
        final Date summer = Date.from(Instant.parse("2024-07-02T07:00:00Z"));
        assertArrayEquals(new Date[] { winter }, read(SCALAR, verifyCell("02/01/2024"), PacificDates.class).values());
        final FieldValue mixed = verifyCell("[\"02/01/2024\",\"02/07/2024\",\"1.5\",1500]");
        assertArrayEquals(new Date[] { winter, summer, new Date(1500), new Date(1500) }, read(SCALAR, mixed, PacificDates.class).values());
        final FieldValue micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, "\"1500000\"", true);
        final FieldValue repeated = fixBqRepeated(verifyCell("02/01/2024"), verifyCell("\"02/07/2024\""), micros, verifyCell(null));
        assertArrayEquals(new Date[] { winter, summer, new Date(1500), null }, read(REPEATED, repeated, PacificDates.class).values());
        assertThrows(IllegalArgumentException.class, () -> read(SCALAR, verifyCell("31/02/2024"), PacificDates.class));
    }

    @Test
    void blankTimestampCellsDoNotCreateContainersWithANullElement() {
        for (final String text : List.of("", " ", " \t\n", "\"\"", "\" \"")) {
            final FieldValue cell = verifyCell(text);
            assertNull(read(SCALAR, cell, Instants.class).values());
            assertNull(read(SCALAR, cell, InstantArray.class).values());
            assertNull(read(SCALAR, cell, PacificDates.class).values());
            assertNull(read(STRUCT, fixBqRecord(cell), FormattedListHolder.class).values().event());
            assertNull(read(SCALAR, cell, SortedInstants.class).values());
            assertEquals(Optional.empty(), read(SCALAR, cell, Wrapped.class).values());
        }
    }

    @Test
    void quotedIsoTextSuppliesAnElementAtEveryContainerLevel() {
        final Instant instant = Instant.parse("2024-01-02T00:00:00Z");
        for (final String text : List.of("\"2024-01-02T00:00:00Z\"", "  \"2024-01-02T00:00:00Z\"  ")) {
            final FieldValue cell = verifyCell(text);
            assertEquals(List.of(instant), read(SCALAR, cell, Instants.class).values());
            assertArrayEquals(new Instant[] { instant }, read(SCALAR, cell, InstantArray.class).values());
            assertEquals(List.of(List.of(instant)), read(SCALAR, cell, Nested.class).values());
            assertEquals(Set.of(instant), read(SCALAR, cell, SortedInstants.class).values());
            assertEquals(Optional.of(List.of(Optional.of(instant))), read(SCALAR, cell, Wrapped.class).values());
        }
    }

    @Test
    void otherTextAndTargetsKeepTheirRules() {
        final Instant iso = Instant.parse("2023-11-14T22:13:20Z");
        assertEquals(List.of(iso), read(SCALAR, verifyCell("2023-11-14T22:13:20Z"), Instants.class).values());
        for (final FieldValue cell : List.of(fixBqRecord(verifyCell(iso.toString())), verifyCell("{\"event\": \"" + iso + "\"}"))) {
            assertEquals(Map.of("event", List.of(iso)), read(STRUCT, cell, InstantsByName.class).values());
        }

        // A bare JSON number is an epoch in milliseconds, only the quoted form is a client cell.
        assertEquals(Map.of("event", List.of(Instant.ofEpochMilli(1500))), read(STRUCT, verifyCell("{\"event\": 1500}"), InstantsByName.class).values());
        assertEquals(List.of(1_700_000_000L), read(SCALAR, verifyCell("1700000000"), Numbers.class).values());
        assertNull(read(SCALAR, verifyCell(null), Instants.class).values());
        assertThrows(RuntimeException.class, () -> read(SCALAR, verifyCell("noon"), Instants.class));
    }
}
