package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.DoubleAdder;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.Range;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;

class BigQuerySuppliedRecordTest extends BigQueryExecutorTestSupport {
    private static final Field DATA = Field.of("data", StandardSQLTypeName.BYTES);
    private static final Field EVENT = Field.of("event", StandardSQLTypeName.TIMESTAMP);
    private static final Field COUNT = Field.of("n", StandardSQLTypeName.INT64);
    private static final Field TOTAL = Field.of("total", StandardSQLTypeName.INT64);
    private static final FieldList TWO_COLUMNS = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(COUNT, TOTAL)));
    private static final FieldList SCHEMA = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(DATA, EVENT, COUNT)));
    private static final Instant WHEN = Instant.ofEpochSecond(1, 1_000);
    private static final ByteBuffer BYTES = ByteBuffer.wrap(new byte[] { 1, 2 }).asReadOnlyBuffer();

    public record Member<T>(ByteBuffer data, T event, @Column(name = "n") long count) {
    }

    public record Members(List<Member<Instant>> rows) {
    }

    public record Wrapped(List<Optional<Member<Instant>>> rows) {
    }

    private static FieldValueList records(final Object... records) {
        return FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(records))));
    }

    @Test
    void sdkRecordsMapsAndPositionsUseTheSameGenericPropertyConversions() throws Exception {
        final var nativeCell = fixBqRecord(verifyCell("AQI="), verifyCell("1.000001"), verifyCell("7"));
        final var manuallySupplied = Map.of("event", "1.000001", "data", "AQI=", "n", "7");
        final var item = new Member<>(BYTES, WHEN, 7);
        final var iterator = List.of("AQI=", "1.000001", "7").iterator();
        final Iterable<String> once = () -> iterator;
        final var row = records(nativeCell, manuallySupplied, List.of("AQI=", "1.000001", "7"), Map.of("data", BYTES, "event", WHEN, "n", 7L), item,
                Map.of("data", verifyCell("AQI="), "event", verifyCell("1.000001"), "n", verifyCell("7")));
        final var expected = new Members(List.of(item, item, item, item, item, item));
        final var result = BigQueryExecutor.toEntity(SCHEMA, row, Members.class);
        assertEquals(expected, result);
        assertSame(item, result.rows().get(4));
        assertSame(BYTES, result.rows().get(3).data());
        assertEquals(List.of(item), BigQueryExecutor.toEntity(SCHEMA, records(once), Members.class).rows());
        fixBqStubResult(SCHEMA, row);
        assertEquals(List.of(expected), BigQueryExecutor.toList(mockTableResult, Members.class));
        assertEquals(List.of(expected.rows()), BigQueryExecutor.extractData(mockTableResult, Members.class).getColumn("rows"));
    }

    @Test
    void wrappedAndPartialRecordsKeepEmptyWrappersAndReadableBuffers() {
        final var supplied = Map.of("data", "AQI=");
        final var ready = Optional.of(new Member<>(BYTES, WHEN, 3L));
        final var row = records(Optional.empty(), Optional.of(supplied), supplied, ready, new Object[] { "AQI=", "1.000001", 3L });
        final var partial = Optional.of(new Member<Instant>(BYTES, null, 0));
        final var result = BigQueryExecutor.toEntity(SCHEMA, row, Wrapped.class);
        assertEquals(List.of(Optional.empty(), partial, partial, ready, ready), result.rows());
        assertSame(ready, result.rows().get(3));
    }

    @Test
    void extraWrappersOnBeanRowsAndPropertiesKeepClientMetadataAndAliases() {
        final var instant = FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1000001", true);
        final var data = verifyCell("AQI=");
        final var count = verifyCell("7");
        final var cell = fixBqRecord(data, instant, count);
        final var named = Map.of("data", Optional.of(data), "event", Holder.of(instant), "n", Optional.of(7));
        final var ready = new Member<>(BYTES, WHEN, 7);
        final var rows = records(cell, Optional.of(cell), Holder.of(cell.getValue()), Holder.of(Optional.of(named)),
                List.of(Holder.of("AQI="), Optional.of(instant), Holder.of(count)), Holder.of(ready), Holder.of(verifyCell(null)));
        final var result = BigQueryExecutor.toEntity(SCHEMA, rows, Members.class).rows();
        assertEquals(Arrays.asList(ready, ready, ready, ready, ready, ready, null), result);
        assertSame(ready, result.get(5));
        final var wrapped = BigQueryExecutor.toEntity(SCHEMA, rows, Wrapped.class).rows();
        assertEquals(result.stream().map(Optional::ofNullable).toList(), wrapped);
        assertSame(ready, wrapped.get(5).orElseThrow());
    }

    public record Amount(Long n, @JsonXmlField(numberFormat = "#,##0.00") Number total) {
    }

    public record Amounts(List<Amount> rows) {
    }

    @Test
    void boxedNumbersAndWrappedFormattedTextUseTheBeanPropertyReader() {
        final var text = "1,234.00";
        final var first = fixBqRecord(verifyCell("7"), verifyCell(text));
        final var supplied = records(first, Map.of("n", 7, "total", Holder.of(text)), List.of(Holder.of(7), Optional.of(verifyCell(text))),
                Optional.of(List.of(7, 1234L)));
        assertEquals(Collections.nCopies(4, new Amount(7L, 1234L)), BigQueryExecutor.toEntity(TWO_COLUMNS, supplied, Amounts.class).rows());
    }

    public record Counts(List<Values<List<Long>>> rows) {
    }

    public record CountMaps(List<Map<String, List<Long>>> rows) {
    }

    @Test
    void repeatedMembersConvertNumbersAndUnwrapTheirCellsInNamedAndBeanRows() {
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.INT64))));
        final var first = fixBqRecord(fixBqRepeated(verifyCell("7"), verifyCell("11"), verifyCell(null)));
        final var supplied = Map.of("values", Arrays.asList(7, 11, null));
        final var mixed = List.of(Optional.of(verifyCell("7")), Holder.of(11), Optional.empty());
        final var ready = Arrays.asList(7L, 11L, null);
        final var input = records(first, supplied, Map.of("values", Holder.of(mixed)), Map.of("values", ready));
        assertEquals(Collections.nCopies(4, Map.of("values", ready)), BigQueryExecutor.toEntity(schema, input, CountMaps.class).rows());
        final var beans = BigQueryExecutor.toEntity(schema, input, Counts.class).rows();
        assertEquals(Collections.nCopies(4, new Values<>(ready)), beans);
        assertSame(ready, beans.getLast().values());
    }

    public record Nested(Member<Instant> child, List<ByteBuffer> chunks) {
    }

    public record NestedRows(List<Nested> rows) {
    }

    public record BufferMaps(List<Map<String, List<ByteBuffer>>> rows) {
    }

    @Test
    void nestedManualRecordAndRawRepeatedPayloadFollowTheEnclosingFieldSchema() {
        final var chunks = fixBqRepeatedField("chunks", StandardSQLTypeName.BYTES);
        final var payload = FieldValueList.of(List.of(verifyCell("AQI=")));
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("child", StandardSQLTypeName.STRUCT, DATA, EVENT, COUNT), chunks)));
        final var child = Map.of("event", "1.000001", "data", "AQI=", "n", "1");
        final var row = records(Map.of("child", child, "chunks", payload), Map.of("child", child, "chunks", List.of("AQI=")));
        final var expected = new Nested(new Member<>(BYTES, WHEN, 1), List.of(BYTES));
        assertEquals(List.of(expected, expected), BigQueryExecutor.toEntity(schema, row, NestedRows.class).rows());
        final var maps = BigQueryExecutor.toEntity(FieldList.of(verifyRepeatedStruct("rows", FieldList.of(chunks))), records(Map.of("chunks", payload)),
                BufferMaps.class);
        assertEquals(List.of(Map.of("chunks", List.of(BYTES))), maps.rows());
    }

    public record RawPayload(FieldValueList data, Optional<FieldValueList> copy) {
    }

    public record Values<T>(T values) {
    }

    public record RawValues(List<Values<Object>> rows) {
    }

    public record WrappedValues(List<Values<Optional<Object>>> rows) {
    }

    public record HeldCounts(List<Values<Holder<Long>>> rows) {
    }

    public record Lists(List<Values<List<Object>>> rows) {
    }

    public record ArraysOfValues(List<Values<Object[]>> rows) {
    }

    public record Maps(List<Values<Map<String, Object>>> rows) {
    }

    public record WrappedMaps(List<Values<Map<String, Optional<Object>>>> rows) {
    }

    public record TimeMaps(List<Map<Long, Instant>> rows) {
    }

    public record OptionalTimeMaps(List<Map<Long, Optional<Instant>>> rows) {
    }

    public record BinaryMaps(List<Map<Long, ByteBuffer>> rows) {
    }

    public record NumericMaps(List<Values<Map<Long, Object>>> rows) {
    }

    public record RepeatedTimes(List<Map<Long, Iterable<Instant>>> rows) {
    }

    @Test
    void clientCellsInsideUntypedSequencesKeepTheSameValuesAsSdkRows() {
        final Field field = fixBqRepeatedField("values", StandardSQLTypeName.INT64);
        final FieldList fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(field)));
        final var cells = List.of(verifyCell("7"), verifyCell(null));
        final var sdk = fixBqRecord(FieldValue.of(FieldValue.Attribute.REPEATED, cells));
        final var manual = Map.of("values", cells);
        final var expected = Arrays.asList("7", null);
        final var lists = BigQueryExecutor.toEntity(fields, records(sdk, manual), Lists.class);
        assertEquals(expected, lists.rows().getFirst().values());
        assertEquals(lists.rows().getFirst(), lists.rows().getLast());

        final Object opaque = new Object();
        final var ready = List.of(opaque, BYTES);
        final var raw = BigQueryExecutor.toEntity(fields, records(sdk, manual, Map.of("values", ready)), RawValues.class);
        assertEquals(expected, raw.rows().get(1).values());
        assertSame(ready, raw.rows().getLast().values());
    }

    @Test
    void untypedRepeatedFieldsDecodeArraysAndSetsWithoutReplacingAlreadyDecodedValues() {
        final var field = fixBqRepeatedField("values", StandardSQLTypeName.INT64);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(field)));
        final var cells = new FieldValue[] { verifyCell("7"), verifyCell(null) };
        final var mixed = new Object[] { cells[0], null, BYTES };
        final var ready = new Object[] { new Object(), BYTES };
        final var readySet = new LinkedHashSet<>(List.of(ready));
        final var iterator = readySet.iterator();
        final Iterable<Object> once = () -> iterator;
        final var input = records(fixBqRecord(fixBqRepeated(cells)), Map.of("values", cells), Map.of("values", new LinkedHashSet<>(List.of(cells))),
                Map.of("values", mixed), Map.of("values", ready), Map.of("values", readySet), Map.of("values", once));
        final var rows = BigQueryExecutor.toEntity(fields, input, RawValues.class).rows();
        assertEquals(Arrays.asList("7", null), rows.getFirst().values());
        assertEquals(rows.getFirst(), rows.get(1));
        assertEquals(rows.getFirst(), rows.get(2));
        assertEquals(Arrays.asList("7", null, BYTES), rows.get(3).values());
        assertSame(cells[0], mixed[0]);
        assertSame(ready, rows.get(4).values());
        assertSame(readySet, rows.get(5).values());
        assertEquals(List.of(ready), rows.getLast().values());
    }

    @Test
    void optionalObjectKeepsManualSequencesDistinctFromSerializedClientCells() {
        final var field = fixBqRepeatedField("values", StandardSQLTypeName.INT64);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(field)));
        final var cells = new FieldValue[] { verifyCell("7"), verifyCell(null) };
        final var repeated = fixBqRepeated(cells);
        final var ready = Optional.of(new Object[] { 7L, null });
        final var input = records(fixBqRecord(repeated), Map.of("values", repeated), Map.of("values", cells), Map.of("values", Optional.of(cells)),
                Map.of("values", ready), Map.of("values", Optional.empty()));
        final var rows = BigQueryExecutor.toEntity(fields, input, WrappedValues.class).rows();
        assertTrue(rows.getFirst().values().orElseThrow() instanceof String);
        assertEquals(rows.getFirst(), rows.get(1));
        assertEquals(Optional.of(Arrays.asList("7", null)), rows.get(2).values());
        assertEquals(rows.get(2), rows.get(3));
        assertSame(ready, rows.get(4).values());
        assertEquals(Optional.empty(), rows.get(5).values());
    }

    @Test
    void aClientNullInsideAManualWrapperUsesTheDeclaredNullRepresentation() {
        final var field = Field.of("values", StandardSQLTypeName.INT64);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(field)));
        final var empty = verifyCell(null);
        final var optionals = records(fixBqRecord(empty), Map.of("values", Optional.of(empty)));
        final var wrapped = BigQueryExecutor.toEntity(fields, optionals, WrappedValues.class).rows();
        assertEquals(Optional.empty(), wrapped.getFirst().values());
        assertEquals(wrapped.getFirst(), wrapped.getLast());

        final var supplied = Holder.of(empty);
        final var holders = records(fixBqRecord(empty), Map.of("values", supplied), Map.of("values", Holder.of(verifyCell("7"))));
        final var held = BigQueryExecutor.toEntity(fields, holders, HeldCounts.class).rows();
        assertNull(held.getFirst().values().value());
        assertNull(held.get(1).values().value());
        assertEquals(7L, held.getLast().values().value());
        assertSame(empty, supplied.value());
    }

    @Test
    void suppliedStructMapsRejectInvalidOrDuplicateNamesBeforeAValueCanBeLost() {
        final var struct = Field.of("values", StandardSQLTypeName.STRUCT, COUNT);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(struct)));
        final var duplicate = new IdentityHashMap<String, Object>();
        duplicate.put("n", verifyCell(null));
        duplicate.put(new String("n"), verifyCell("7"));
        final var sdk = fixBqRecord(fixBqRecord(verifyCell("1")));
        for (final var invalid : List.of(duplicate, Map.of(1, "not a field name"))) {
            final var input = records(sdk, Map.of("values", invalid));
            final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, input, Maps.class));
            assertTrue(error.getMessage().contains("rows[1]"), error.getMessage());
            final var diagnostic = invalid == duplicate ? "Duplicate field names" : "Unexpected key type";
            assertTrue(error.getCause().getMessage().contains(diagnostic), error.getCause().getMessage());
        }
    }

    @Test
    void preconvertedKeysStillLocateTheTimestampAndBinaryFieldCodecs() {
        final var micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1000001", true);
        final var ready = Map.of(1L, WHEN);
        for (final String name : List.of("1", "01")) {
            final var time = Field.of(name, StandardSQLTypeName.TIMESTAMP);
            final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(time)));
            final var input = records(fixBqRecord(micros), Map.of(name, micros), Map.of(1L, micros), ready);
            final var times = BigQueryExecutor.toEntity(fields, input, TimeMaps.class).rows();
            assertEquals(List.of(ready, ready, ready, ready), times);
            assertSame(ready, times.getLast());

            final var bytes = Field.of(name, StandardSQLTypeName.BYTES);
            final var binary = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(bytes)));
            final var buffers = records(Map.of(1L, verifyCell("AQI=")), Map.of(1L, "AQI="), Map.of(1L, BYTES));
            final var values = BigQueryExecutor.toEntity(binary, buffers, BinaryMaps.class).rows();
            assertEquals(List.of(Map.of(1L, BYTES), Map.of(1L, BYTES), Map.of(1L, BYTES)), values);
            assertSame(BYTES, values.getLast().get(1L));
        }
    }

    @Test
    void preconvertedKeysDoNotRequireSchemaForEmptyOrAlreadyDecodedWrapperValues() {
        final var absent = FieldList.of(Field.of("2", StandardSQLTypeName.TIMESTAMP));
        final var ambiguous = FieldList.of(Field.of("1", StandardSQLTypeName.STRING), Field.of("01", StandardSQLTypeName.TIMESTAMP));
        final var ready = Map.of(1L, Optional.of(WHEN));
        final var empty = Map.of(1L, Optional.<Instant> empty());
        final var input = records(ready, empty, Map.of(1L, WHEN), Collections.singletonMap(1L, null), Map.of(1L, verifyCell(null)),
                Map.of(1L, Optional.of(verifyCell(null))));
        for (final FieldList members : List.of(absent, ambiguous)) {
            final var fields = FieldList.of(verifyRepeatedStruct("rows", members));
            final var times = BigQueryExecutor.toEntity(fields, input, OptionalTimeMaps.class).rows();
            assertEquals(List.of(ready, empty, ready, empty, empty, empty), times);
            assertSame(ready, times.getFirst());
            assertSame(empty, times.get(1));
        }
    }

    @Test
    void preconvertedKeysRequireAUniqueFieldForRawCellsButExactNamesDisambiguateThem() {
        final var absent = FieldList.of(Field.of("2", StandardSQLTypeName.TIMESTAMP));
        final var ambiguous = FieldList.of(Field.of("1", StandardSQLTypeName.STRING), Field.of("01", StandardSQLTypeName.TIMESTAMP));
        final var micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1000001", true);
        for (final FieldList members : List.of(absent, ambiguous)) {
            final var fields = FieldList.of(verifyRepeatedStruct("rows", members));
            for (final var value : List.of(micros, Optional.of(micros), "1.000001", Optional.of("1.000001"))) {
                final var input = records(Map.of(1L, value));
                final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, input, OptionalTimeMaps.class));
                assertTrue(error.getCause().getMessage().contains("No unique field"), error.getCause().getMessage());
            }
            // String keys are literal schema names, even if they would convert to a valid numeric key.
            for (final var value : List.of(micros, Optional.of(WHEN))) {
                final var unknown = records(Map.of("001", value));
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, unknown, OptionalTimeMaps.class));
            }
        }
        final var fields = FieldList.of(verifyRepeatedStruct("rows", ambiguous));
        final var names = records(Map.of("01", micros), Map.of("01", Optional.of(micros)));
        final var expected = Map.of(1L, Optional.of(WHEN));
        assertEquals(List.of(expected, expected), BigQueryExecutor.toEntity(fields, names, OptionalTimeMaps.class).rows());
    }

    @Test
    void preconvertedKeysLookThroughAdditionalWrapperLayersBeforeDecidingWhetherAFieldIsNeeded() {
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("01", StandardSQLTypeName.TIMESTAMP))));
        final var micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1000001", true);
        final var raw = records(Map.of(1L, Holder.of(micros)), Map.of(1L, Optional.of(Holder.of("1.000001"))));
        final var expected = Map.of(1L, Optional.of(WHEN));
        assertEquals(List.of(expected, expected), BigQueryExecutor.toEntity(fields, raw, OptionalTimeMaps.class).rows());
        assertEquals(Collections.nCopies(2, Map.of(1L, WHEN)), BigQueryExecutor.toEntity(fields, raw, TimeMaps.class).rows());

        final var duplicate = Field.of("1", StandardSQLTypeName.STRING);
        final var ambiguous = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(duplicate, Field.of("01", StandardSQLTypeName.TIMESTAMP))));
        final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(ambiguous, raw, TimeMaps.class));
        assertTrue(error.getCause().getMessage().contains("No unique field"), error.getCause().getMessage());

        // No field is needed to retain a decoded value or a null.
        final var ready = records(Map.of(1L, Holder.of(WHEN)), Map.of(1L, Holder.of(verifyCell(null))), Map.of(1L, Holder.of(Optional.empty())));
        final var empty = Map.of(1L, Optional.empty());
        assertEquals(List.of(expected, empty, empty), BigQueryExecutor.toEntity(ambiguous, ready, OptionalTimeMaps.class).rows());
    }

    @Test
    void preconvertedKeysRetainRepeatedFieldsAndRejectAmbiguousSchemaNames() {
        final var repeated = fixBqRepeatedField("01", StandardSQLTypeName.INT64);
        final var struct = Field.of("values", StandardSQLTypeName.STRUCT, COUNT, repeated);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(struct)));
        // A partial manual record can omit a field whose name is not a number.
        final var input = records(Map.of("values", Map.of(1L, new FieldValue[] { verifyCell("7"), verifyCell(null) })));
        final var decoded = BigQueryExecutor.toEntity(fields, input, NumericMaps.class).rows();
        assertEquals(Map.of(1L, Arrays.asList("7", null)), decoded.getFirst().values());

        final var collision = Field.of("values", StandardSQLTypeName.STRUCT, Field.of("1", StandardSQLTypeName.STRING), repeated);
        final var ambiguous = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(collision)));
        final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(ambiguous, input, NumericMaps.class));
        assertTrue(error.getMessage().contains("rows[0]"), error.getMessage());
    }

    @Test
    void preconvertedKeysPreserveTimestampUnitsInsideOneShotIterables() {
        final var field = fixBqRepeatedField("01", StandardSQLTypeName.TIMESTAMP);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(field)));
        final var micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1000001", true);
        final var iterator = List.of(micros).iterator();
        final Iterable<FieldValue> once = () -> iterator;
        final var input = records(fixBqRecord(fixBqRepeated(micros)), Map.of(1L, once), Map.of(1L, fixBqRepeated(micros)));
        for (final var row : BigQueryExecutor.toEntity(fields, input, RepeatedTimes.class).rows()) {
            assertEquals(Map.of(1L, List.of(WHEN)), row);
        }
    }

    @Test
    void repeatedRecordMapValuesUnwrapCellsOnceAndKeepOpaqueElements() {
        final var children = verifyRepeatedStruct("children", FieldList.of(COUNT));
        final var struct = Field.of("values", StandardSQLTypeName.STRUCT, children);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(struct)));
        final var record = fixBqRecord(verifyCell("7"));
        final var sdk = fixBqRecord(fixBqRecord(fixBqRepeated(record, verifyCell(null))));
        final var supplied = Map.of("values", Map.of("children", new Object[] { record.getValue(), null }));
        final var child = Map.of("n", "7");
        final var ready = List.of(BYTES);
        final var calls = new AtomicInteger();
        final Iterable<Object> once = () -> {
            assertEquals(1, calls.incrementAndGet());
            return Arrays.asList(record, record.getValue(), ready, null).iterator();
        };
        final var input = records(sdk, supplied, Map.of("values", Map.of("children", once)));
        final var rows = BigQueryExecutor.toEntity(fields, input, Maps.class).rows();
        assertEquals(1, calls.get());
        assertEquals(Map.of("children", Arrays.asList(child, null)), rows.getFirst().values());
        assertEquals(rows.getFirst(), rows.get(1));
        final var decoded = (List<?>) rows.getLast().values().get("children");
        assertEquals(Arrays.asList(child, child, ready, null), decoded);
        assertSame(ready, decoded.get(2));
        final var wrapped = BigQueryExecutor.toEntity(fields, records(sdk, supplied), WrappedMaps.class).rows();
        assertEquals(Optional.of(Arrays.asList(child, null)), wrapped.getFirst().values().get("children"));
        assertEquals(wrapped.getFirst(), wrapped.getLast());
    }

    @Test
    void repeatedChildrenOfPositionalRowsKeepTheirRecordMaps() {
        final var children = verifyRepeatedStruct("children", FieldList.of(COUNT));
        final var struct = Field.of("values", StandardSQLTypeName.STRUCT, children);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(struct)));
        final var record = fixBqRecord(verifyCell("7"));
        final var sdk = fixBqRecord(fixBqRecord(fixBqRepeated(record, verifyCell(null))));
        final var manual = Map.of("values", new Object[] { new FieldValue[] { record, verifyCell(null) } });
        final var input = records(sdk, manual);
        final var lists = BigQueryExecutor.toEntity(fields, input, Lists.class).rows();
        final var arrays = BigQueryExecutor.toEntity(fields, input, ArraysOfValues.class).rows();
        final var expected = Arrays.asList(Map.of("n", "7"), null);
        assertEquals(List.of(expected), lists.getFirst().values());
        assertEquals(lists.getFirst(), lists.getLast());
        assertArrayEquals(new Object[] { expected }, arrays.getFirst().values());
        assertArrayEquals(arrays.getFirst().values(), arrays.getLast().values());
    }

    @Test
    void objectElementsAndMapValuesUnwrapNestedRecordsWithTheEnclosingSchema() {
        final var record = fixBqRecord(verifyCell("7"));
        final var payload = (FieldValueList) record.getValue();
        final var repeated = verifyRepeatedStruct("values", FieldList.of(COUNT));
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(repeated)));
        final var cells = List.of(record, payload);
        final var rows = records(fixBqRecord(FieldValue.of(FieldValue.Attribute.REPEATED, cells)), Map.of("values", cells));
        final var lists = BigQueryExecutor.toEntity(fields, rows, Lists.class);
        assertEquals(List.of(Map.of("n", "7"), Map.of("n", "7")), lists.rows().getFirst().values());
        assertEquals(lists.rows().getFirst(), lists.rows().getLast());

        final var child = Field.of("child", StandardSQLTypeName.STRUCT, COUNT);
        final var struct = Field.of("values", StandardSQLTypeName.STRUCT, COUNT, child);
        final var mapSchema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(struct)));
        final var nested = fixBqRecord(verifyCell("1"), record);
        final var manual = Map.of("values", Map.of("n", verifyCell("1"), "child", payload));
        final var maps = BigQueryExecutor.toEntity(mapSchema, records(fixBqRecord(nested), manual), Maps.class);
        assertEquals(Map.of("n", "1", "child", Map.of("n", "7")), maps.rows().getFirst().values());
        assertEquals(maps.rows().getFirst(), maps.rows().getLast());
        assertSame(nested.getValue(), BigQueryExecutor.toEntity(mapSchema, records(Map.of("values", nested)), RawValues.class).rows().getFirst().values());
    }

    @Test
    void positionalObjectFieldsKeepTheShapeOfTheRequestedRow() {
        final var child = Field.of("child", StandardSQLTypeName.STRUCT, COUNT);
        final var struct = Field.of("values", StandardSQLTypeName.STRUCT, COUNT, child);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(struct)));
        final var number = verifyCell("1");
        final var record = fixBqRecord(verifyCell("7"));
        final var nested = fixBqRecord(number, record);
        final var rows = records(fixBqRecord(nested), Map.of("values", List.of(number, record)));
        final var lists = BigQueryExecutor.toEntity(fields, rows, Lists.class).rows();
        assertEquals(List.of("1", List.of("7")), lists.getFirst().values());
        assertEquals(lists.getFirst(), lists.getLast());
        final var arrays = BigQueryExecutor.toEntity(fields, rows, ArraysOfValues.class).rows();
        assertArrayEquals(new Object[] { "1", new Object[] { "7" } }, arrays.getFirst().values());
        assertArrayEquals(arrays.getFirst().values(), arrays.getLast().values());
    }

    public record NumberLists(List<List<Long>> rows) {
    }

    public record NumberArrays(List<Long[]> rows) {
    }

    public record PrimitiveLists(List<long[]> rows) {
    }

    public record ByteRows(List<byte[]> rows) {
    }

    public record BinarySequences(List<byte[]> bytes, List<Object> untyped, List<ByteBuffer> buffers, Optional<List<byte[]>> wrapped,
            List<Optional<byte[]>> elements, byte[][] array) {
    }

    @Test
    void oneSuppliedBinaryValueKeepsItsContentsAndCardinality() {
        for (final Field.Mode mode : List.of(Field.Mode.NULLABLE, Field.Mode.REPEATED)) {
            final FieldList fields = FieldList.of(List.of("bytes", "untyped", "buffers", "wrapped", "elements", "array")
                    .stream()
                    .map(name -> Field.newBuilder(name, StandardSQLTypeName.BYTES).setMode(mode).build())
                    .toList());
            for (final byte[] bytes : List.of(new byte[0], new byte[] { 1, 2, -1 })) {
                final FieldValue scalar = FieldValue.of(FieldValue.Attribute.PRIMITIVE, bytes);
                for (final FieldValue value : List.of(scalar, FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of(bytes)),
                        FieldValue.of(FieldValue.Attribute.REPEATED, List.of(scalar)))) {
                    final FieldValueList row = FieldValueList.of(Collections.nCopies(fields.size(), value), fields);
                    final BinarySequences result = BigQueryExecutor.toEntity(fields, row, BinarySequences.class);
                    assertEquals(1, result.bytes().size());
                    assertArrayEquals(bytes, result.bytes().getFirst());
                    assertEquals(1, result.untyped().size());
                    assertArrayEquals(bytes, (byte[]) result.untyped().getFirst());
                    assertEquals(List.of(ByteBuffer.wrap(bytes)), result.buffers());
                    assertEquals(1, result.wrapped().orElseThrow().size());
                    assertArrayEquals(bytes, result.wrapped().orElseThrow().getFirst());
                    assertEquals(1, result.elements().size());
                    assertArrayEquals(bytes, result.elements().getFirst().orElseThrow());
                    assertEquals(1, result.array().length);
                    assertArrayEquals(bytes, result.array()[0]);
                }
            }
        }
    }

    public record SingletonLists(List<List<List<Long>>> rows) {
    }

    public record OptionalLists(List<Optional<List<Long>>> rows) {
    }

    public record NumberMaps(List<Map<String, Long>> rows) {
    }

    public record BareIterables(List<Iterable<Long>> rows) {
    }

    public record NestedIterables(List<Values<Iterable<Long>>> rows) {
    }

    @Test
    void positionalRecordsMustMatchTheSchemaEvenForUntypedMembers() {
        final var struct = Field.of("values", StandardSQLTypeName.STRUCT, COUNT, TOTAL);
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(struct)));
        final var first = fixBqRecord(fixBqRecord(verifyCell("7"), verifyCell("11")));

        for (final var type : List.of(Lists.class, ArraysOfValues.class)) {
            for (final var input : List.of(List.of(), List.of("7"), List.of(7L, 11L, 13L))) {
                final Iterable<Object> sequence = () -> new ArrayList<Object>(input).iterator();
                for (final Object values : List.of(input, input.toArray(), sequence)) {
                    final var error = assertThrows(IllegalArgumentException.class,
                            () -> BigQueryExecutor.toEntity(schema, records(first, Map.of("values", values)), type));
                    assertTrue(error.getMessage().contains("rows[1]"), error.getMessage());
                    assertTrue(error.getCause() instanceof IllegalArgumentException, error::toString);
                }
            }
        }
    }

    @Test
    void repeatedStructsApplyTheSameWidthRuleToEachManualAndClientElement() {
        final var first = fixBqRecord(verifyCell("7"), verifyCell("11"));
        for (final var type : List.of(NumberLists.class, NumberArrays.class, OptionalLists.class, PrimitiveLists.class, ByteRows.class)) {
            for (final Object input : List.of(List.of(), List.of(7L), new Long[] { 7L, 11L, 13L }, Optional.of(List.of("7")), new int[] { 7 }, new long[3])) {
                final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(first, input), type));
                assertTrue(error.getMessage().contains("rows[1]"), error.getMessage());
            }
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(first, fixBqRecord(verifyCell("7"))), type));
        }
    }

    public record NumberSets(List<Set<Long>> rows) {
    }

    public record IntegralRow(Long n, long total) {
    }

    public record IntegralBeans(List<IntegralRow> rows) {
    }

    public record FloatingRows(List<List<Double>> rows) {
    }

    @Test
    void suppliedInt64MembersRequireAnExactIntegerBeforeConversion() {
        final var first = fixBqRecord(verifyCell("7"), verifyCell("11"));
        final var sum = new DoubleAdder();
        sum.add(1.5);
        for (final Number invalid : List.of(new BigDecimal("1.5"), new BigDecimal("7.00000000000000001"), 1.25f, -1.75, sum, Fraction.of("1/2"),
                new BigDecimal("9223372036854775808.0"), new BigDecimal("-9223372036854775809.0"), (double) Long.MAX_VALUE, Double.NaN,
                Double.NEGATIVE_INFINITY)) {
            for (final var target : List.of(IntegralBeans.class, NumberLists.class, PrimitiveLists.class, NumberArrays.class, OptionalLists.class,
                    NumberMaps.class)) {
                final Object row = target == NumberMaps.class ? Map.of("n", invalid) : List.of(1, Holder.of(invalid));
                final var failure = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(first, row), target),
                        () -> target + " accepted " + invalid);
                assertTrue(failure.getMessage().contains("rows[1]"), failure::getMessage);
                assertTrue(failure.getCause() instanceof ArithmeticException, failure::toString);
            }
        }
        for (final var target : List.of(NumberLists.class, PrimitiveLists.class)) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(new double[] { 1, 1.25 }), target));
        }
    }

    @Test
    void exactDecimalInt64BoundariesKeepTheirPrecisionWithoutRetypingFloatingPointMembers() {
        final var min = new BigDecimal("-9223372036854775808.0");
        final var max = new BigDecimal("9223372036854775807.0");
        final var input = records(List.of(min, max), List.of((double) Long.MIN_VALUE, max), List.of(new BigDecimal("1.0"), 2.0f), List.of("1", verifyCell("2")),
                List.of(new AtomicInteger(1), Fraction.of("2/1")));
        final var limits = new IntegralRow(Long.MIN_VALUE, Long.MAX_VALUE);
        final var small = new IntegralRow(1L, 2);
        assertEquals(List.of(limits, limits, small, small, small), BigQueryExecutor.toEntity(TWO_COLUMNS, input, IntegralBeans.class).rows());
        final var arrays = BigQueryExecutor.toEntity(TWO_COLUMNS, input, PrimitiveLists.class).rows();
        assertArrayEquals(new long[] { Long.MIN_VALUE, Long.MAX_VALUE }, arrays.getFirst());
        assertArrayEquals(arrays.getFirst(), arrays.get(1));
        assertArrayEquals(new long[] { 1, 2 }, arrays.get(2));
        assertArrayEquals(arrays.get(2), arrays.getLast());
        final var fractional = new BigDecimal("1.25");
        final var numbers = records(List.of(fractional, 2.5));
        assertSame(fractional, BigQueryExecutor.toEntity(TWO_COLUMNS, numbers, PlainNumbers.class).rows().getFirst().getFirst());
        assertEquals(List.of(List.of(1.25, 2.5)), BigQueryExecutor.toEntity(TWO_COLUMNS, numbers, FloatingRows.class).rows());
    }

    @Test
    void repeatedInt64MembersValidateBareAndClientWrappedNumbers() {
        final var field = fixBqRepeatedField("values", StandardSQLTypeName.INT64);
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(field)));
        final var valid = List.of(new BigDecimal("1.0"), 2.0);
        final var validInput = records(Map.of("values", valid));
        assertEquals(List.of(new Values<>(List.of(1L, 2L))), BigQueryExecutor.toEntity(schema, validInput, Counts.class).rows());
        for (final Object invalid : List.of(new BigDecimal("1.5"), Holder.of(1.25f), FieldValue.of(FieldValue.Attribute.PRIMITIVE, 1.25d))) {
            final var items = List.of(1, invalid);
            final var named = records(Map.of("values", items));
            final var wrapped = records(fixBqRecord(FieldValue.of(FieldValue.Attribute.REPEATED, items)));
            for (final var type : List.of(Counts.class, CountMaps.class)) {
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, named, type));
                assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(schema, wrapped, type));
            }
        }
    }

    @Test
    void encodedPositionalRecordsValidateTheirSourceWidthBeforeSetInsertion() {
        final var first = fixBqRecord(verifyCell("7"), verifyCell("11"));
        for (final var type : List.of(NumberLists.class, NumberSets.class, NumberArrays.class, OptionalLists.class, PrimitiveLists.class, ByteRows.class)) {
            for (final Object input : List.of(7, "7", "[]", " [7] ", verifyCell("[7,11,13]"), Optional.of("[7]"), Holder.of(verifyCell("[7,7,11]")))) {
                final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(first, input), type));
                assertTrue(error.getMessage().contains("rows[1]"), error::getMessage);
            }
        }
        final var duplicates = records(first, "[7,7]", verifyCell("[7,7]"));
        assertEquals(List.of(Set.of(7L, 11L), Set.of(7L), Set.of(7L)), BigQueryExecutor.toEntity(TWO_COLUMNS, duplicates, NumberSets.class).rows());
    }

    @Test
    void nestedEncodedRowsAreCheckedBeforeTheBeanPropertyReaderRuns() {
        final var struct = Field.of("values", StandardSQLTypeName.STRUCT, COUNT, TOTAL);
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(struct)));
        final var first = fixBqRecord(fixBqRecord(verifyCell("7"), verifyCell("11")));
        final var input = records(first, Map.of("values", Holder.of("[7,11]")));
        assertEquals(Collections.nCopies(2, new Values<>(List.of(7L, 11L))), BigQueryExecutor.toEntity(schema, input, Counts.class).rows());
        for (final Object invalid : List.of("[7]", Optional.of(verifyCell("[7,11,13]")))) {
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> BigQueryExecutor.toEntity(schema, records(first, Map.of("values", invalid)), Counts.class));
            assertTrue(error.getMessage().contains("rows[1]"), error::getMessage);
        }
    }

    @Test
    void repeatedStructsDecodeCellsAndPositionalValuesBeforeWrappingAndCollectionInsertion() {
        final var a = verifyCell("7");
        final var b = verifyCell("11");
        final var nativeRow = fixBqRecord(a, b);
        final var calls = new AtomicInteger();
        final Iterable<Object> once = () -> {
            assertEquals(1, calls.incrementAndGet());
            return List.<Object> of(a, "11").iterator();
        };
        final var input = records(nativeRow, nativeRow.getValue(), List.of(a, b), new Object[] { "7", 11L }, Optional.of(List.of("7", "11")));
        final var expected = List.of(7L, 11L);
        assertEquals(Collections.nCopies(5, expected), BigQueryExecutor.toEntity(TWO_COLUMNS, input, NumberLists.class).rows());
        assertEquals(Collections.nCopies(5, Optional.of(expected)), BigQueryExecutor.toEntity(TWO_COLUMNS, input, OptionalLists.class).rows());
        for (final Long[] row : BigQueryExecutor.toEntity(TWO_COLUMNS, input, NumberArrays.class).rows()) {
            assertArrayEquals(new Long[] { 7L, 11L }, row);
        }
        final var mixed = BigQueryExecutor.toEntity(TWO_COLUMNS, records(verifyCell(null), once, Optional.empty()), OptionalLists.class);
        assertEquals(List.of(Optional.empty(), Optional.of(expected), Optional.empty()), mixed.rows());
        assertEquals(1, calls.get());
    }

    @Test
    void integerFieldsKeepFullPrecisionAndNullsAndRejectMalformedText() {
        final var min = verifyCell("-9223372036854775808");
        final var max = verifyCell("9223372036854775807");
        final var row = fixBqRecord(min, max);
        final var input = records(row, List.of(min, max), Holder.of(List.of(min, max)), fixBqRecord(verifyCell(null), max));
        final var limits = List.of(Long.MIN_VALUE, Long.MAX_VALUE);
        assertEquals(List.of(limits, limits, limits, Arrays.asList(null, Long.MAX_VALUE)),
                BigQueryExecutor.toEntity(TWO_COLUMNS, input, NumberLists.class).rows());
        for (final String invalid : List.of("-9223372036854775809", "9223372036854775808", "1.25", "n/a")) {
            final var cell = verifyCell(invalid);
            assertThrows(NumberFormatException.class, () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(row, fixBqRecord(cell, max)), NumberLists.class));
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(row, List.of(cell, max)), NumberLists.class));
            assertTrue(error.getMessage().contains("rows[1]"), error.getMessage());
            assertTrue(error.getCause() instanceof NumberFormatException, error::toString);
        }
    }

    @Test
    void suppliedNumbersAndEncodedRowsKeepTheirRecordConversions() {
        final var input = records(List.of(7, 11), new int[] { 7, 11 }, "[7,11]", verifyCell("[7,11]"));
        assertEquals(Collections.nCopies(4, List.of(7L, 11L)), BigQueryExecutor.toEntity(TWO_COLUMNS, input, NumberLists.class).rows());
        assertEquals(List.of(List.of(List.of(7L), List.of(11L))), BigQueryExecutor.toEntity(TWO_COLUMNS, records(List.of(7, 11)), SingletonLists.class).rows());
        assertEquals(List.of(Map.of("n", 7L, "total", 11L)),
                BigQueryExecutor.toEntity(TWO_COLUMNS, records(Holder.of(Map.of("n", 7, "total", 11))), NumberMaps.class).rows());
    }

    @Test
    void primitiveRecordsValidateWidthAndDecodeEachCellBeforeNarrowing() {
        final var a = verifyCell("-128");
        final var b = verifyCell("127");
        final var first = fixBqRecord(a, b);
        final var input = records(first, List.of(a, b), new long[] { -128, 127 }, Optional.of(List.of(a, 127)));
        final var longs = BigQueryExecutor.toEntity(TWO_COLUMNS, input, PrimitiveLists.class);
        final var bytes = BigQueryExecutor.toEntity(TWO_COLUMNS, input, ByteRows.class);
        assertEquals(4, longs.rows().size());
        assertEquals(4, bytes.rows().size());
        for (int i = 0; i < 4; i++) {
            assertArrayEquals(new long[] { -128, 127 }, longs.rows().get(i));
            assertArrayEquals(new byte[] { -128, 127 }, bytes.rows().get(i));
        }
        for (final var invalid : List.of(List.of(128, 0), new int[] { 0, -129 }, List.of(0.1, b), new double[] { 0, 127.5 })) {
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(first, invalid), ByteRows.class));
            assertTrue(error.getMessage().contains("rows[1]"), error.getMessage());
            assertTrue(error.getCause() instanceof ArithmeticException, error::toString);
        }
    }

    @Test
    void primitiveRowsUnwrapClientCellsAndReadOnlyTheRemainingBytesOfBuffers() {
        final var positional = List.of(Optional.of(verifyCell("7")), Holder.of(verifyCell("11")));
        final var input = records(Holder.of(positional), new long[] { 7, 11 });
        for (final long[] row : BigQueryExecutor.toEntity(TWO_COLUMNS, input, PrimitiveLists.class).rows()) {
            assertArrayEquals(new long[] { 7, 11 }, row);
        }
        final var buffer = ByteBuffer.wrap(new byte[] { -1, 7, 11 }).position(1);
        final var bytes = BigQueryExecutor.toEntity(TWO_COLUMNS, records(positional, Optional.of(buffer)), ByteRows.class).rows();
        assertArrayEquals(new byte[] { 7, 11 }, bytes.getFirst());
        assertArrayEquals(bytes.getFirst(), bytes.getLast());
        assertEquals(1, buffer.position());
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(ByteBuffer.allocate(1)), ByteRows.class));
    }

    @Test
    void failuresDuringUnwrappingAndInputConversionIdentifyTheManualRecord() {
        final var first = fixBqRecord(verifyCell("7"), verifyCell("11"));
        final Holder<Object> cycle = Holder.of(null);
        cycle.setValue(cycle);
        for (final var type : List.of(NumberLists.class, NumberArrays.class, OptionalLists.class, PrimitiveLists.class, NumberMaps.class)) {
            for (final Object value : List.of(cycle, "bad", verifyCell("bad"))) {
                final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(first, value), type));
                assertTrue(error.getMessage().contains("rows[1]"), error.getMessage());
            }
        }
        final var invalid = Map.of("total", "bad");
        final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(first, invalid), NumberMaps.class));
        assertTrue(error.getMessage().contains("rows[1]"), error.getMessage());
    }

    public record NestedText(List<List<String[]>> rows) {
    }

    public record PlainNumbers(List<List<Number>> rows) {
    }

    public record Blobs(List<List<ByteBuffer>> rows) {
    }

    public record Instants(List<List<Instant>> rows) {
    }

    @Test
    void scalarConversionsPreservePreciseValuesAndUnwrapIndividualFields() {
        final var input = records(List.of(Holder.of(7), Optional.of(11L)), List.of('7', new StringBuilder("11")), List.of((byte) 7, (short) 11));
        assertEquals(Collections.nCopies(3, List.of(7L, 11L)), BigQueryExecutor.toEntity(TWO_COLUMNS, input, NumberLists.class).rows());

        final var decimal = new BigDecimal("23.10000000000000001");
        final var raw = List.of(decimal, BigDecimal.TEN);
        final var result = BigQueryExecutor.toEntity(TWO_COLUMNS, records(raw), PlainNumbers.class).rows();
        assertSame(decimal, result.getFirst().getFirst());
        final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(raw), NumberLists.class));
        assertTrue(error.getMessage().contains("rows[0]"), error.getMessage());

        final var nested = records(List.of(List.of(1L, 2L), new long[] { 3, 4 }));
        final var texts = BigQueryExecutor.toEntity(TWO_COLUMNS, nested, NestedText.class).rows().getFirst();
        assertArrayEquals(new String[] { "1", "2" }, texts.getFirst());
        assertArrayEquals(new String[] { "3", "4" }, texts.getLast());
        final var named = records(Map.of("n", true, "total", 11));
        assertEquals(Map.of("n", "true", "total", "11"), BigQueryExecutor.toEntity(TWO_COLUMNS, named, NamedText.class).rows().getFirst());
    }

    @Test
    void quotedTimestampFieldsInEncodedRecordsUseTheSameUnitsAsClientText() {
        final var member = records("{\"event\":\"1.000001\",\"data\":\"AQI=\",\"n\":7}");
        assertEquals(List.of(new Member<>(BYTES, WHEN, 7)), BigQueryExecutor.toEntity(SCHEMA, member, Members.class).rows());

        final var times = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(EVENT)));
        final var positions = records("[\"1.000001\"]", "[\"-0.000001\"]", "[1000]", "[\"1970-01-01T00:00:02Z\"]");
        assertEquals(
                List.of(List.of(WHEN), List.of(Instant.ofEpochSecond(-1, 999_999_000)), List.of(Instant.ofEpochMilli(1000)), List.of(Instant.ofEpochSecond(2))),
                BigQueryExecutor.toEntity(times, positions, Instants.class).rows());
    }

    @Test
    void suppliedNumbersAreNeitherBase64TextNorTimestampCells() {
        final var data = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(DATA)));
        for (final Object member : List.of(64, true, Holder.of(64))) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(data, records(List.of(member)), Blobs.class));
        }
        final var events = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(EVENT)));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(events, records(List.of(1)), Instants.class));
        assertEquals(List.of(List.of(WHEN)), BigQueryExecutor.toEntity(events, records(List.of(Holder.of("1.000001"))), Instants.class).rows());
        assertEquals(List.of(List.of(BYTES)), BigQueryExecutor.toEntity(data, records(List.of(Holder.of(verifyCell("AQI=")))), Blobs.class).rows());
    }

    public record NamedText(List<Map<String, String>> rows) {
    }

    public record PositionalText(List<Optional<String>[]> rows) {
    }

    public record PositionalObjects(List<Object[]> rows) {
    }

    public record OptionalBytes(List<Optional<byte[]>> rows) {
    }

    @Test
    void wrappingAClientRecordRetainsItsSchemaAndTheDeclaredEmptyValue() {
        final var row = fixBqRecord(verifyCell("7"), verifyCell("11"));
        final var input = records(row, Optional.of(row), Holder.of(row.getValue()), Holder.of(Optional.of(row)), Optional.of(verifyCell(null)));
        final var pair = Map.of("n", 7L, "total", 11L);
        assertEquals(Arrays.asList(pair, pair, pair, pair, null), BigQueryExecutor.toEntity(TWO_COLUMNS, input, NumberMaps.class).rows());
        final var numbers = Optional.of(List.of(7L, 11L));
        assertEquals(List.of(numbers, numbers, numbers, numbers, Optional.empty()), BigQueryExecutor.toEntity(TWO_COLUMNS, input, OptionalLists.class).rows());
        final var bytes = BigQueryExecutor.toEntity(TWO_COLUMNS, input, OptionalBytes.class).rows();
        for (int i = 0; i < 4; i++) {
            assertArrayEquals(new byte[] { 7, 11 }, bytes.get(i).orElseThrow());
        }
        assertEquals(Optional.empty(), bytes.getLast());
    }

    @Test
    void nestedClientRecordsKeepTheirRowShapeInsideRepeatedArrays() {
        final var child = Field.of("child", StandardSQLTypeName.STRUCT, COUNT, TOTAL);
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(child)));
        final var row = fixBqRecord(verifyCell("7"), verifyCell("11"));
        final var input = records(fixBqRecord(row), List.of(row), List.of(row.getValue()));
        final var arrays = BigQueryExecutor.toEntity(schema, input, PositionalObjects.class).rows();
        assertEquals(3, arrays.size());
        for (final Object[] array : arrays) {
            assertArrayEquals(new Object[] { new Object[] { "7", "11" } }, array);
        }
    }

    @Test
    void manuallyNestedStructsDecodeTheirClientCellsInUntypedRows() {
        final var child = Field.of("child", StandardSQLTypeName.STRUCT, COUNT, TOTAL);
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(child)));
        final var first = fixBqRecord(fixBqRecord(verifyCell("7"), verifyCell("11")));
        final var positions = records(first, List.of(List.of(verifyCell("7"), verifyCell("11"))));
        final var arrays = BigQueryExecutor.toEntity(schema, positions, PositionalObjects.class).rows();
        assertArrayEquals(new Object[] { new Object[] { "7", "11" } }, arrays.getLast());
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("values", StandardSQLTypeName.STRUCT, child))));
        final var map = Map.of("child", Map.of("n", verifyCell("7"), "total", verifyCell("11")));
        final var names = records(fixBqRecord(first), Map.of("values", map));
        final var maps = BigQueryExecutor.toEntity(fields, names, Maps.class).rows();
        assertEquals(maps.getFirst(), maps.getLast());
        final var opaque = Map.of("extra", 7);
        final var ready = records(Map.of("values", Map.of("child", opaque)));
        assertSame(opaque, BigQueryExecutor.toEntity(fields, ready, Maps.class).rows().getFirst().values().get("child"));
    }

    public record ChildBytes(List<Map<String, List<byte[]>>> rows) {
    }

    @Test
    void nestedRepeatedPositionalRecordsKeepTheirWidthsAndNumericBytes() {
        final var child = verifyRepeatedStruct("child", FieldList.of(COUNT, TOTAL));
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(child)));
        final var record = fixBqRecord(verifyCell("7"), verifyCell("11"));
        final var first = fixBqRecord(fixBqRepeated(record));
        final var input = records(first, Map.of("child", List.of(record, List.of(7, 11), Holder.of(record.getValue()))));
        final var rows = BigQueryExecutor.toEntity(schema, input, ChildBytes.class).rows();
        assertEquals(3, rows.getLast().get("child").size());
        for (final byte[] bytes : rows.getLast().get("child")) {
            assertArrayEquals(new byte[] { 7, 11 }, bytes);
        }
        for (final Object invalid : List.of(List.of(7), new long[] { 7 }, List.of(7, 11, 13), "[7]", List.of(7, 128))) {
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> BigQueryExecutor.toEntity(schema, records(first, Map.of("child", List.of(invalid))), ChildBytes.class));
            assertTrue(error.getMessage().contains("rows[1]"), error::getMessage);
        }
    }

    @Test
    void structuredTextUsesJsonInSchemaOrderForClientCellsAndSuppliedValues() {
        final var child = Field.of("child", StandardSQLTypeName.STRUCT, COUNT, TOTAL);
        final var items = fixBqRepeatedField("items", StandardSQLTypeName.STRING);
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(child, items)));
        final var n = verifyCell("7");
        final var total = verifyCell("11");
        final var row = fixBqRecord(n, total);
        final var repeated = fixBqRepeated(n, total);
        final var first = fixBqRecord(row, repeated);
        final var listText = "[\"7\", \"11\"]";
        final var mapText = "{\"n\": \"7\", \"total\": \"11\"}";
        final var byName = new LinkedHashMap<String, Object>();
        byName.put("n", n);
        byName.put("total", total);
        final var names = records(first, Map.of("child", row, "items", repeated), Map.of("child", row.getValue(), "items", repeated.getValue()),
                Map.of("child", byName, "items", List.of(n, total)));
        final var expected = Map.of("child", mapText, "items", listText);
        assertEquals(Collections.nCopies(4, expected), BigQueryExecutor.toEntity(schema, names, NamedText.class).rows());

        final var values = records(first, List.of(row, repeated), List.of(row.getValue(), repeated.getValue()), List.of(List.of(n, total), List.of("7", "11")));
        final var arrays = BigQueryExecutor.toEntity(schema, values, PositionalText.class).rows();
        assertEquals(4, arrays.size());
        for (final Optional<String>[] array : arrays) {
            assertEquals(List.of(Optional.of(listText), Optional.of(listText)), Arrays.asList(array));
        }
    }

    @Test
    void aLongOneShotRecordIsRejectedAtTheFirstExcessMember() {
        for (final var type : List.of(NumberArrays.class, NumberLists.class, PrimitiveLists.class, ByteRows.class)) {
            final var pulls = new AtomicInteger();
            final Iterable<Integer> unbounded = () -> java.util.stream.Stream.generate(() -> {
                final int index = pulls.incrementAndGet();
                assertTrue(index <= 3, "Read past the first excess member");
                return index;
            }).iterator();
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(unbounded), type));
            assertEquals(3, pulls.get());
        }
    }

    @Test
    void namedRecordsCanOmitFieldsAndKeepCellValuesTyped() {
        final var first = fixBqRecord(verifyCell("7"), verifyCell("11"));
        final var input = records(first, Map.of("total", verifyCell("11")), Optional.of(Map.of("n", "7")), Map.of());
        assertEquals(List.of(Map.of("n", 7L, "total", 11L), Map.of("total", 11L), Map.of("n", 7L), Map.of()),
                BigQueryExecutor.toEntity(TWO_COLUMNS, input, NumberMaps.class).rows());
    }

    @Test
    void aStructIsNotARepeatedSequenceEvenWhenSuppliedByPosition() {
        final var struct = Field.of("values", StandardSQLTypeName.STRUCT, COUNT, TOTAL);
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(struct)));
        for (final var item : List.of(fixBqRecord(verifyCell("7"), verifyCell("11")), List.of("7", "11"), "[7,11]", Holder.of(verifyCell("[7,11]")))) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TWO_COLUMNS, records(item), BareIterables.class));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, records(Map.of("values", item)), NestedIterables.class));
        }
    }

    @Test
    void untypedRepeatedPayloadsPreserveSdkRangeObjectsWithoutJsonConversion() {
        final var field = fixBqRepeatedField("windows", StandardSQLTypeName.RANGE);
        final var range = Range.of("[2020-01-01, 2020-02-01)");
        final var cell = FieldValue.of(FieldValue.Attribute.RANGE, range);
        final var payload = FieldValueList.of(List.of(cell));
        final var repeated = FieldValue.of(FieldValue.Attribute.REPEATED, payload);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("values", StandardSQLTypeName.STRUCT, field))));
        final var rows = records(fixBqRecord(fixBqRecord(repeated)), Map.of("values", Map.of("windows", payload)),
                Map.of("values", Map.of("windows", List.of(cell))));
        for (final var row : BigQueryExecutor.toEntity(fields, rows, Maps.class).rows()) {
            assertSame(range, ((List<?>) row.values().get("windows")).getFirst());
        }

        final var lists = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.RANGE))));
        final var inputs = records(fixBqRecord(repeated), Map.of("values", List.of(cell)));
        for (final var row : BigQueryExecutor.toEntity(lists, inputs, Lists.class).rows()) {
            assertSame(range, row.values().getFirst());
        }
    }

    public record Primitive(long[] counts, byte[] data, List<Instant> events) {
    }

    public record PrimitiveRows(List<Primitive> rows) {
    }

    @Test
    void repeatedTextAndClientCellsPopulatePrimitiveArraysWithoutTouchingBinaryOrTimestampValues() {
        final var counts = fixBqRepeatedField("counts", StandardSQLTypeName.INT64);
        final var events = fixBqRepeatedField("events", StandardSQLTypeName.TIMESTAMP);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(counts, DATA, events)));
        final var micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1000001", true);
        final var sdk = fixBqRecord(fixBqRepeated(verifyCell("1"), verifyCell("2")), verifyCell("AQI="), fixBqRepeated(micros));
        final var binary = new byte[] { 1, 2 };
        final var numbers = new long[] { 1, 2 };
        final var iterator = List.of("1", "2").iterator();
        final Iterable<String> once = () -> iterator;
        final var input = records(sdk, Map.of("counts", List.of("1", verifyCell("2")), "data", binary, "events", List.of(micros)),
                List.of(once, binary, List.of(WHEN)), List.of(numbers, binary, List.of(WHEN)));
        final var result = BigQueryExecutor.toEntity(fields, input, PrimitiveRows.class);
        for (final var item : result.rows()) {
            assertArrayEquals(numbers, item.counts());
            assertArrayEquals(binary, item.data());
            assertEquals(List.of(WHEN), item.events());
        }
        assertSame(binary, result.rows().get(1).data());
        assertSame(numbers, result.rows().getLast().counts());
    }

    public record RawContainers(List<Map<String, FieldValueList>> rows) {
    }

    @Test
    void aPlainListOfClientCellsCanSupplyTheRawRepeatedValue() throws Exception {
        final Field field = fixBqRepeatedField("data", StandardSQLTypeName.BYTES);
        final var cells = List.of(verifyCell("AQI="), verifyCell(null));
        final FieldValue repeated = FieldValue.of(FieldValue.Attribute.REPEATED, cells);
        final var fields = FieldList.of(field, fixBqRepeatedField("copy", StandardSQLTypeName.BYTES));
        final var row = FieldValueList.of(List.of(repeated, repeated));
        final var raw = BigQueryExecutor.toEntity(fields, row, RawPayload.class);
        assertEquals(cells, raw.data());
        assertSame(cells.getFirst(), raw.data().getFirst());
        // The registered row converter must return a raw client payload even without its own schema.
        assertSame(raw.data(), N.convert(raw.data(), FieldValueList.class));
        assertSame(raw.data(), N.convert(raw.data(), N.typeOf(FieldValueList.class)));
        assertEquals(Optional.of(raw.data()), raw.copy());
        fixBqStubResult(fields, row);
        assertEquals(raw.data(), executor.queryForSingleValue(FieldValueList.class, "SELECT data FROM t").get());

        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(field)));
        final var mixed = records(fixBqRecord(repeated), Map.of("data", repeated), Map.of("data", cells));
        final var expected = Map.of("data", raw.data());
        assertEquals(List.of(expected, expected, expected), BigQueryExecutor.toEntity(schema, mixed, RawContainers.class).rows());
    }

    @Test
    void manualRawPayloadsRetainTheKindOfEachCell() {
        final FieldList fields = FieldList.of(fixBqRepeatedField("data", StandardSQLTypeName.STRING));
        final var record = FieldValueList.of(List.of(verifyCell("field")));
        final var range = Range.of("[2020-01-01, 2020-02-01)");
        final var repeated = FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList("text", null, range, record));
        final var data = BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(repeated)), RawPayload.class).data();
        assertEquals(FieldValue.Attribute.PRIMITIVE, data.getFirst().getAttribute());
        assertTrue(data.get(1).isNull());
        assertEquals(FieldValue.Attribute.RANGE, data.get(2).getAttribute());
        assertSame(range, data.get(2).getValue());
        assertEquals(FieldValue.Attribute.RECORD, data.get(3).getAttribute());
        assertSame(record, data.get(3).getValue());

        final var invalid = FieldValue.of(FieldValue.Attribute.REPEATED, List.of("text", new Object()));
        final var error = assertThrows(IllegalArgumentException.class,
                () -> BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(invalid)), RawPayload.class));
        assertTrue(error.getMessage().contains("data[1]"), error.getMessage());
    }

    public record Raw(List<FieldValueList> rows) {
    }

    @Test
    void invalidManualElementsReportTheFieldAndTheirPosition() {
        final var first = fixBqRecord(verifyCell("AQI="), verifyCell("1.000001"), verifyCell("7"));
        final var duplicates = new IdentityHashMap<String, Object>();
        duplicates.put("data", null);
        duplicates.put(new String("data"), "AQI=");
        for (final Object item : List.of(List.of("AQI="), List.of("AQI=", "1.000001", "7", "8"), Map.of("event", "bad"), duplicates)) {
            final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(SCHEMA, records(first, item), Members.class));
            assertTrue(error.getMessage().contains("rows[1]"), error.getMessage());
        }
        for (final Object item : List.of("text", List.of("text"), Map.of("data", "AQI="), verifyCell("oops"))) {
            final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(SCHEMA, records(first, item), Raw.class));
            assertTrue(error.getMessage().contains("rows[1]"), error.getMessage());
        }
    }

    @Test
    void manualBeanInputsRejectCyclesWithoutTraversingThemAsJson() {
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("child", StandardSQLTypeName.STRUCT, DATA, EVENT, COUNT))));
        final var byName = new LinkedHashMap<String, Object>();
        byName.put("child", byName);
        final var byPosition = new ArrayList<>();
        byPosition.add(byPosition);
        for (final Object item : List.of(byName, byPosition)) {
            final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, records(item), NestedRows.class));
            assertTrue(error.getMessage().contains("rows[0]"), error.getMessage());
        }
    }

    public record RepeatedTextBean(String tags, Optional<String> numbers, StringBuilder blobs, String visits) {
    }

    public record RepeatedTextRows(List<RepeatedTextBean> rows) {
    }

    @Test
    void repeatedSubfieldsInsideSuppliedRecordsSerializeToJsonTextProperties() {
        final Field tags = fixBqRepeatedField("tags", StandardSQLTypeName.STRING);
        final Field numbers = fixBqRepeatedField("numbers", StandardSQLTypeName.INT64);
        final Field blobs = fixBqRepeatedField("blobs", StandardSQLTypeName.BYTES);
        final Field visits = verifyRepeatedStruct("visits", FieldList.of(Field.of("city", StandardSQLTypeName.STRING)));
        final FieldList fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(tags, numbers, blobs, visits)));

        final ByteBuffer buf = ByteBuffer.wrap(new byte[] { 9, 1, 2 });
        buf.get(); // remaining bytes {1, 2} -> Base64 "AQI="
        final FieldValue sdk = fixBqRecord(fixBqRepeated(verifyCell("a"), verifyCell("b")), fixBqRepeated(verifyCell("1"), verifyCell("2")),
                fixBqRepeated(verifyCell("AQI=")), fixBqRepeated(fixBqRecord(verifyCell("SF"))));
        final Map<String, Object> byName = Map.of("tags", List.of("a", "b"), "numbers", List.of("1", "2"), "blobs", List.of(buf), "visits",
                List.of(Map.of("city", "SF")));
        final List<Object> byPosition = List.of(new String[] { "a", "b" }, List.of("1", "2"), List.of(new byte[] { 1, 2 }),
                List.of(fixBqRecord(verifyCell("SF"))));

        final List<RepeatedTextBean> result = BigQueryExecutor.toEntity(fields, records(sdk, byName, byPosition), RepeatedTextRows.class).rows();
        assertEquals(3, result.size());
        final String expectedTags = N.toJson(List.of("a", "b"));
        final String expectedNumbers = N.toJson(List.of("1", "2"));
        final String expectedBlobs = N.toJson(List.of("AQI="));
        final String expectedVisits = N.toJson(List.of(Map.of("city", "SF")));
        for (final RepeatedTextBean item : result) {
            assertEquals(expectedTags, item.tags());
            assertEquals(Optional.of(expectedNumbers), item.numbers());
            assertEquals(expectedBlobs, item.blobs().toString());
            assertEquals(expectedVisits, item.visits());
        }
        assertEquals(1, buf.position(), "ByteBuffer position must remain unchanged");
    }

    @SuppressWarnings("rawtypes")
    public record UntypedSequences(List<Object> values, List raw, List<Object> empty, List<Object> boxed, Optional<List<Object>> wrapped) {
    }

    @Test
    void primitiveArraysKeepTheirCardinalityInUntypedCollections() {
        final FieldList fields = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.FLOAT64), fixBqRepeatedField("raw", StandardSQLTypeName.BOOL),
                fixBqRepeatedField("empty", StandardSQLTypeName.FLOAT64), fixBqRepeatedField("boxed", StandardSQLTypeName.FLOAT64),
                fixBqRepeatedField("wrapped", StandardSQLTypeName.FLOAT64));
        final double[] values = { 1.5, 2.5 };
        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, values),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, new boolean[] { true, false }), FieldValue.of(FieldValue.Attribute.PRIMITIVE, new double[0]),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, new Double[] { 1.5, 2.5 }), FieldValue.of(FieldValue.Attribute.PRIMITIVE, values)), fields);
        final UntypedSequences result = BigQueryExecutor.toEntity(fields, row, UntypedSequences.class);
        assertEquals(List.of(1.5, 2.5), result.values());
        assertEquals(List.of(true, false), result.raw());
        assertEquals(List.of(), result.empty());
        assertEquals(result.boxed(), result.values());
        assertEquals(Optional.of(result.values()), result.wrapped());
    }

    public record PrimitiveSequences(List<Double> doubles, Float[] floats, Iterable<Boolean> flags, List<Character> chars, float[] narrowFloats,
            String doubleText) {
    }

    public record PrimitiveSequenceRows(List<PrimitiveSequences> rows) {
    }

    @Test
    void primitiveArraysSupplyNonInt64RepeatedSubfieldsWithoutClassCastException() {
        final Field doubles = fixBqRepeatedField("doubles", StandardSQLTypeName.FLOAT64);
        final Field floats = fixBqRepeatedField("floats", StandardSQLTypeName.FLOAT64);
        final Field flags = fixBqRepeatedField("flags", StandardSQLTypeName.BOOL);
        final Field chars = fixBqRepeatedField("chars", StandardSQLTypeName.STRING);
        final Field narrowFloats = fixBqRepeatedField("narrowFloats", StandardSQLTypeName.FLOAT64);
        final Field doubleText = fixBqRepeatedField("doubleText", StandardSQLTypeName.FLOAT64);
        final FieldList sub = FieldList.of(doubles, floats, flags, chars, narrowFloats, doubleText);
        final FieldList fields = FieldList.of(verifyRepeatedStruct("rows", sub));

        final Map<String, Object> byName = new LinkedHashMap<>();
        byName.put("doubles", new double[] { 1.5, 2.5 });
        byName.put("floats", new float[] { 0.5f, 1.5f });
        byName.put("flags", new boolean[] { true, false });
        byName.put("chars", new char[] { 'a', 'b' });
        byName.put("narrowFloats", new double[] { 1.5, 2.5 });
        byName.put("doubleText", new double[] { 1.5, 2.5 });

        final List<Object> byPosition = List.of(new double[] { 1.5, 2.5 }, new float[] { 0.5f, 1.5f }, new boolean[] { true, false }, new char[] { 'a', 'b' },
                new double[] { 1.5, 2.5 }, new double[] { 1.5, 2.5 });

        final List<PrimitiveSequences> rows = BigQueryExecutor.toEntity(fields, records(byName, byPosition), PrimitiveSequenceRows.class).rows();
        assertEquals(2, rows.size());
        for (final PrimitiveSequences item : rows) {
            assertEquals(List.of(1.5, 2.5), item.doubles());
            assertArrayEquals(new Float[] { 0.5f, 1.5f }, item.floats());
            assertEquals(List.of(true, false), item.flags());
            assertEquals(List.of('a', 'b'), item.chars());
            assertArrayEquals(new float[] { 1.5f, 2.5f }, item.narrowFloats());
            assertEquals(N.toJson(List.of(1.5, 2.5)), item.doubleText());
        }

        // Also verify a top-level manual cell holding a primitive array on non-INT64 REPEATED columns.
        final FieldValueList directRow = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, new double[] { 1.5, 2.5 }),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, new float[] { 0.5f, 1.5f }),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of(new boolean[] { true, false })),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, new char[] { 'a', 'b' }),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, new double[] { 1.5, 2.5 }),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of(new double[] { 1.5, 2.5 }))), sub);
        final PrimitiveSequences direct = BigQueryExecutor.toEntity(sub, directRow, PrimitiveSequences.class);
        assertEquals(List.of(1.5, 2.5), direct.doubles());
        assertArrayEquals(new Float[] { 0.5f, 1.5f }, direct.floats());
        assertEquals(List.of(true, false), direct.flags());
        assertEquals(List.of('a', 'b'), direct.chars());
        assertArrayEquals(new float[] { 1.5f, 2.5f }, direct.narrowFloats());
        assertEquals(N.toJson(List.of(1.5, 2.5)), direct.doubleText());
    }

    public record ListFieldBean(List<String> items) {
    }

    public record ClassCastRecord(List<String> items) {
        public ClassCastRecord {
            throw new ClassCastException("ctor-cce");
        }
    }

    public record PrimitiveStructArrayBean(double[] coords, FieldValueList rawList, StringBuilder sbText, String text) {
    }

    public record UntypedStructMembers(Map<String, Object> byName, List<Object> byPos, Object directObj, Map<String, Holder<Map<String, Long>>> holderMap) {
    }

    public record SuppliedMapKeyVariants(Map<Long, BigInteger> bigs, Map<Long, String> strings, Map<Long, List<Long>> lists, Map<Long, int[]> arrays,
            Map<Long, Object> objs, Map<String, Optional<Boolean>> optBools, Map<String, List<Long>> jsonLists, Map<String, Map<String, Long>> jsonMaps) {
    }

    public record SuppliedBeanCellVariants(String label, String rangeText, String structText, String repText, Optional<FieldValueList> optRawList) {
    }

    public record RepeatedVisitStrings(List<Visit> rows) {
    }

    @Test
    void readSuppliedPropertyWrapsClassCastExceptionForNamedAndSchemalessFields() throws Exception {
        // field != null: Map supplied for ClassCastRecord on JSON column triggers ClassCastException -> IllegalArgumentException (L2918-L2919)
        final FieldList fields = FieldList.of(Field.of("record", StandardSQLTypeName.JSON));
        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("items", List.of("a")))), fields);
        final IllegalArgumentException namedError = assertThrows(IllegalArgumentException.class,
                () -> BigQueryExecutor.toEntity(fields, row, ClassCastRecordHolder.class));
        assertTrue(namedError.getMessage().contains("Cannot decode record as "), namedError::getMessage);
        assertTrue(namedError.getCause() instanceof ClassCastException);

        // field == null: schema-less decodeClassValue -> readSuppliedProperty(null, map, ClassCastRecord) -> ClassCastException wrapped as "Cannot decode value as ..." (L2919)
        final FieldValueList schemaless = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("items", List.of("a")))));
        when(mockTableResult.getSchema()).thenReturn(null);
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getValues()).thenReturn(List.of(schemaless));
        when(mockBigQuery.query(any(com.google.cloud.bigquery.QueryJobConfiguration.class))).thenReturn(mockTableResult);
        final IllegalArgumentException schemalessError = assertThrows(IllegalArgumentException.class,
                () -> executor.queryForSingleValue(ClassCastRecord.class, "SELECT x FROM t"));
        assertTrue(schemalessError.getMessage().contains("Cannot decode value as "), schemalessError::getMessage);
        assertTrue(schemalessError.getCause() instanceof ClassCastException);
    }

    public record ClassCastRecordHolder(ClassCastRecord record) {
    }

    @Test
    void suppliedPrimitiveStructArraysAndTextMembersCoverJsonElementAndStringBuilderPaths() {
        final FieldList coordSub = FieldList.of(Field.of("x", StandardSQLTypeName.FLOAT64), Field.of("y", StandardSQLTypeName.FLOAT64));
        final FieldList fields = FieldList.of(fixBq2Struct("coords", coordSub), Field.of("raw_list", StandardSQLTypeName.STRING),
                fixBq2Struct("sb_text", FieldList.of(Field.of("a", StandardSQLTypeName.STRING))), fixBqRepeatedField("text", StandardSQLTypeName.STRING));

        // Different primitive array (int[]) for double[] STRUCT -> hits readJsonElement at L3024; same primitive array (double[]) -> hits L3023 false
        final FieldValueList row1 = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of(new int[] { 1, 2 })),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, null), FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of(Map.of("a", "hi"))),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of(Map.of("k", "v")))), fields);
        final PrimitiveStructArrayBean b1 = BigQueryExecutor.toEntity(fields, row1, PrimitiveStructArrayBean.class);
        assertArrayEquals(new double[] { 1.0, 2.0 }, b1.coords());
        assertEquals("{\"a\": \"hi\"}", b1.sbText().toString());
        assertEquals("{\"k\": \"v\"}", b1.text());

        // Plain ArrayList supplied for FieldValueList on non-REPEATED field skips repeatedPayload (L3055 false) and fails conversion
        final FieldList rawListOnly = FieldList.of(Field.of("raw_list", StandardSQLTypeName.STRING));
        assertThrows(IllegalArgumentException.class,
                () -> BigQueryExecutor.toEntity(rawListOnly,
                        FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of(new ArrayList<>(List.of("a"))))), rawListOnly),
                        PrimitiveStructArrayBean.class));

        final FieldValueList row2 = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of(new double[] { 3.5, 4.5 })),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, null), FieldValue.of(FieldValue.Attribute.PRIMITIVE, null),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, null)), fields);
        assertArrayEquals(new double[] { 3.5, 4.5 }, BigQueryExecutor.toEntity(fields, row2, PrimitiveStructArrayBean.class).coords());

        // binaryValue: byte[] -> StringBuilder (CharSequence, not String) and FieldValueList -> byte[] (L3335, L3346)
        final FieldList bytesToSb = FieldList.of(Field.of("sb_text", StandardSQLTypeName.BYTES));
        final PrimitiveStructArrayBean sbFromBytes = BigQueryExecutor.toEntity(bytesToSb,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, new byte[] { 1, 2 })), bytesToSb), PrimitiveStructArrayBean.class);
        assertEquals("AQI=", sbFromBytes.sbText().toString());
    }

    @Test
    void untypedObjectMembersTypedCellAndRepeatedPayloadCoverNullFieldAndNestedCells() throws Exception {
        final Field subStruct = fixBq2Struct("s", FieldList.of(Field.of("k", StandardSQLTypeName.STRING)));
        final Field subRep = fixBqRepeatedField("r", StandardSQLTypeName.STRING);
        final FieldList fields = FieldList.of(fixBq2Struct("by_name", FieldList.of(subStruct, subRep, Field.of("p", StandardSQLTypeName.STRING))),
                fixBq2Struct("by_pos", FieldList.of(subStruct, subRep)), fixBq2Struct("direct_obj", FieldList.of(Field.of("k", StandardSQLTypeName.STRING))),
                fixBq2Struct("holder_map", FieldList.of(Field.of("k", StandardSQLTypeName.JSON))));

        final FieldValueList innerRec = FieldValueList.of(List.of(verifyCell("v")), FieldList.of(Field.of("k", StandardSQLTypeName.STRING)));
        final Map<String, Object> suppliedNameMap = new LinkedHashMap<>();
        suppliedNameMap.put("s", Map.of("k", verifyCell("inner")));
        suppliedNameMap.put("r", fixBqRepeated(verifyCell("x")));
        suppliedNameMap.put("p", "plain");

        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, suppliedNameMap),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of(Arrays.asList(new Object[] { verifyCell("arr") }, fixBqRepeated(verifyCell("y"))))),
                FieldValue.of(FieldValue.Attribute.RECORD, Optional.of(innerRec)),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("k", FieldValue.of(FieldValue.Attribute.PRIMITIVE, "null")))), fields);
        final UntypedStructMembers res = BigQueryExecutor.toEntity(fields, row, UntypedStructMembers.class);
        assertEquals(Map.of("k", "inner"), res.byName().get("s"));
        assertEquals(List.of("x"), res.byName().get("r"));
        assertEquals("plain", res.byName().get("p"));
        assertEquals(List.of("arr"), res.byPos().get(0));
        assertEquals(List.of("y"), res.byPos().get(1));
        assertNull(res.holderMap().get("k"));

        // unwrapRepeatedValue with elementType == null -> typedCell(cell, null) (L2065)
        final FieldList repField = FieldList.of(fixBqRepeatedField("items", StandardSQLTypeName.STRING));
        final FieldValueList repRow = FieldValueList.of(
                List.of(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of("wrapped"))))),
                repField);
        final Map<String, Object> mapped = BigQueryExecutor.toMap(repField, repRow);
        assertEquals(List.of(Optional.of("wrapped")), mapped.get("items"));

        // Schema-less repeatedPayload failure (field == null at L3499)
        when(mockTableResult.getSchema()).thenReturn(null);
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getValues()).thenReturn(List.of(FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(new Object()))))));
        when(mockBigQuery.query(any(com.google.cloud.bigquery.QueryJobConfiguration.class))).thenReturn(mockTableResult);
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(FieldValueList.class, "SELECT x FROM t"));

        // Non-object string element in REPEATED STRUCT for Visit bean (L3110: !startsWith("{"))
        final FieldList repVisits = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("city", StandardSQLTypeName.STRING))));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(repVisits, records("\"not-an-object\""), RepeatedVisitStrings.class));
    }

    @Test
    void suppliedMapsWithPreconvertedKeysCollisionsAndJsonNestedValuesCoverRemainingMapBranches() throws Exception {
        // Duplicate/colliding field names in indexSuppliedFields: same name "1"+"1", and 3 distinct names colliding on key 2L ("2","02","002") (L3604)
        final FieldList bigSub = FieldList.of(Field.of("1", StandardSQLTypeName.INT64), Field.of("1", StandardSQLTypeName.INT64),
                Field.of("2", StandardSQLTypeName.INT64), Field.of("02", StandardSQLTypeName.INT64), Field.of("002", StandardSQLTypeName.INT64),
                Field.of("3", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(fixBq2Struct("bigs", bigSub), fixBq2Struct("strings", FieldList.of(Field.of("1", StandardSQLTypeName.BYTES))),
                fixBq2Struct("lists", FieldList.of(Field.of("1", StandardSQLTypeName.INT64))),
                fixBq2Struct("arrays", FieldList.of(Field.of("1", StandardSQLTypeName.INT64))),
                fixBq2Struct("objs", FieldList.of(Field.of("1", StandardSQLTypeName.BYTES))), Field.of("opt_bools", StandardSQLTypeName.JSON),
                Field.of("json_lists", StandardSQLTypeName.JSON), Field.of("json_maps", StandardSQLTypeName.JSON));

        final Map<Long, Object> bigInput = new LinkedHashMap<>();
        bigInput.put(1L, BigInteger.ONE);
        bigInput.put(3L, 7L);
        bigInput.put(null, null);

        final Map<String, Object> optBoolInput = new LinkedHashMap<>();
        optBoolInput.put("b", Boolean.TRUE);
        optBoolInput.put("f", FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("x", "y")));

        final Map<String, Object> jsonListInput = new LinkedHashMap<>();
        jsonListInput.put("arr", new Long[] { 1L, 2L });
        jsonListInput.put("str", "[3,4]");

        final Map<String, Object> jsonMapInput = new LinkedHashMap<>();
        jsonMapInput.put("m", Map.of("k", 5L));
        jsonMapInput.put("s", "{\"k\":6}");

        final FieldValueList row = FieldValueList.of(
                List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, bigInput), FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of(1L, new byte[] { 1, 2 })),
                        FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of(1L, new int[] { 3, 4 })),
                        FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of(1L, new int[] { 5, 6 })),
                        FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of(1L, new byte[] { 7, 8 })),
                        FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("b", Boolean.TRUE)), FieldValue.of(FieldValue.Attribute.PRIMITIVE, jsonListInput),
                        FieldValue.of(FieldValue.Attribute.PRIMITIVE, jsonMapInput)),
                fields);
        final SuppliedMapKeyVariants result = BigQueryExecutor.toEntity(fields, row, SuppliedMapKeyVariants.class);
        assertEquals(BigInteger.ONE, result.bigs().get(1L));
        assertEquals(BigInteger.valueOf(7L), result.bigs().get(3L));
        assertNull(result.bigs().get(null));
        assertEquals("AQI=", result.strings().get(1L));
        assertEquals(List.of(3L, 4L), result.lists().get(1L));
        assertArrayEquals(new int[] { 5, 6 }, result.arrays().get(1L));
        assertArrayEquals(new byte[] { 7, 8 }, (byte[]) result.objs().get(1L));
        assertEquals(Optional.of(Boolean.TRUE), result.optBools().get("b"));
        assertEquals(List.of(1L, 2L), result.jsonLists().get("arr"));
        assertEquals(List.of(3L, 4L), result.jsonLists().get("str"));
        assertEquals(Map.of("k", 5L), result.jsonMaps().get("m"));
        assertEquals(Map.of("k", 6L), result.jsonMaps().get("s"));

        // BigInteger exceeding signed 64-bit triggers needsSuppliedField bitLength() > 63 and fails range check (L3582)
        final FieldList bigOnly = FieldList.of(fixBq2Struct("bigs", bigSub));
        assertThrows(ArithmeticException.class,
                () -> BigQueryExecutor.toEntity(bigOnly,
                        FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of(1L, BigInteger.ONE.shiftLeft(64)))), bigOnly),
                        SuppliedMapKeyVariants.class));
        // Colliding key 2L fails with "No unique field for key 2" (L3604)
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(bigOnly,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of(2L, 9L))), bigOnly), SuppliedMapKeyVariants.class));

        // JSON map holding FieldValue wrapping a Map (L3079)
        final FieldList jsonObjField = FieldList.of(Field.of("objs", StandardSQLTypeName.JSON));
        final FieldValueList nestedFvRow = FieldValueList.of(
                List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of(1L, FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("a", "b"))))),
                jsonObjField);
        assertEquals(Map.of("a", "b"), BigQueryExecutor.toEntity(jsonObjField, nestedFvRow, SuppliedMapKeyVariants.class).objs().get(1L));

        // suppliedBeanCell: unmapped wrapped field (L3455), wrapped FieldValueList & Range (L3462), text property with Range/STRUCT/REPEATED (L3467), Optional<FieldValueList> (L2245)
        final FieldList beanSub = FieldList.of(Field.of("label", StandardSQLTypeName.STRING), Field.of("range_text", StandardSQLTypeName.RANGE),
                fixBq2Struct("struct_text", FieldList.of(Field.of("k", StandardSQLTypeName.STRING))),
                fixBqRepeatedField("rep_text", StandardSQLTypeName.STRING), fixBqRepeatedField("opt_raw_list", StandardSQLTypeName.STRING),
                Field.of("unmapped_col", StandardSQLTypeName.STRING));
        final FieldList beanOuter = FieldList.of(verifyRepeatedStruct("rows", beanSub));
        final Range range = Range.newBuilder().setStart("2024-01-01").setEnd("2024-01-02").build();
        final FieldValueList rawList = FieldValueList.of(List.of(verifyCell("z")));
        final Map<String, Object> suppliedBeanMap = new LinkedHashMap<>();
        suppliedBeanMap.put("label", Optional.of("hi"));
        suppliedBeanMap.put("range_text", Optional.of(range));
        suppliedBeanMap.put("rep_text", List.of("a"));
        suppliedBeanMap.put("opt_raw_list", Optional.of(rawList));
        suppliedBeanMap.put("unmapped_col", Optional.of("ignored"));
        final FieldList beanHolderFields = FieldList.of(fixBq2Struct("bean", beanSub));
        final SuppliedBeanCellVariants beanRes = BigQueryExecutor
                .toEntity(beanHolderFields, FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, suppliedBeanMap)), beanHolderFields),
                        SuppliedBeanCellHolder.class)
                .bean();
        assertEquals("hi", beanRes.label());
        assertEquals("[2024-01-01, 2024-01-02)", beanRes.rangeText());
        assertEquals("[\"a\"]", beanRes.repText());
        assertEquals(rawList, beanRes.optRawList().orElseThrow());

        // Map supplied directly for String property on STRUCT field triggers ClassCastException -> wrapped IAE (L2918-L2919, L3162)
        suppliedBeanMap.put("struct_text", Map.of("k", "v"));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(beanHolderFields,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, suppliedBeanMap)), beanHolderFields), SuppliedBeanCellHolder.class));

        // checkConversionSource: Map -> Object[] (L3254) and Map -> Collection (L3257)
        final FieldList mapToCollField = FieldList.of(Field.of("c", StandardSQLTypeName.STRING));
        final Map<String, Object> smallMap = Map.of("k", "v");
        final FieldValueList mapRow = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, smallMap)), mapToCollField);
        fixBqStubResult(mapToCollField, mapRow);
        assertEquals(1, executor.queryForSingleValue(Collection.class, "SELECT c FROM t").orElseThrow().size());
        assertEquals(1, executor.queryForSingleValue(Object[].class, "SELECT c FROM t").orElseThrow().length);
    }

    public record SuppliedBeanCellHolder(SuppliedBeanCellVariants bean) {
    }

    public record SuppliedStructDoubleArrays(Map<String, double[]> coords) {
    }

    public record TypedCellTargets(Object obj, Visit visit, Optional<Iterable<Long>> optIter, Optional<int[]> optPrimArr, Optional<List<Long>> optList,
            Optional<String> optStr, List<Optional<String>> optSingleton) {
    }

    public record SuppliedValueBranches(BigDecimal fromShort, String fromByte, Boolean fromLong, String fromBool, String fromChar, String fromSb,
            String fromPrimArr, String fromMap, List<String> fromIntToStrList, String[] fromIntToStrArr, int[] intFromObjArr, int[] intFromList,
            double[] dblFromInt64, double[] dblSame, int[] intFromRepFloat, double[] dblFromRepInt, int[] intFromRepStr, Visit existingVisit,
            List<Long> repInBean, String repStructText, String fvText, String fvlText) {
    }

    public record SuppliedValueBranchesHolder(SuppliedValueBranches bean) {
    }

    public record SuppliedMemberVariants(Map<String, StringBuilder> sbMembers, Map<String, FieldValueList> fvlMembers, Map<String, byte[]> byteMembers,
            Map<String, String> binaryStrMembers, Map<String, Object> untypedMembers, List<Object> untypedList, Map<Object, Long> objKeyMap,
            Map<Long, List<Long>> longKeyListMap, Map<Long, String> longKeyStrMap, Map<Long, List<Double>> longKeyDblListMap, Map<Long, Long> longKeyNullFv,
            Map<String, Integer> jsonNullInt, Map<String, String> jsonMapToStr, Map<String, Object> jsonRecordFv) {
    }

    public record RawObjectJsonBean(Object raw) {
    }

    public record BinaryAcceptTargets(List<Object> objs, List<byte[]> arrs, List<ByteBuffer> bufs, List<String> strs) {
    }

    @Test
    void suppliedStructPrimitiveArraysTypedCellAndSuppliedValueBranches() throws Exception {
        // Map<String, double[]> on STRUCT(k: STRUCT(FLOAT64, FLOAT64)) with int[] -> hits readJsonElement at L3023-L3024
        final FieldList doubleArrFields = FieldList.of(fixBq2Struct("coords",
                FieldList.of(fixBq2Struct("k", FieldList.of(Field.of("x", StandardSQLTypeName.FLOAT64), Field.of("y", StandardSQLTypeName.FLOAT64))))));
        final SuppliedStructDoubleArrays convertedCoords = BigQueryExecutor.toEntity(doubleArrFields,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("k", new int[] { 1, 2 }))), doubleArrFields),
                SuppliedStructDoubleArrays.class);
        assertArrayEquals(new double[] { 1.0, 2.0 }, convertedCoords.coords().get("k"));

        // typedCell: targetClass==Object (L2065), isObjectWrapperClass (L2065 via queryForSingleValue(Optional)), Optional<FieldValueList> for Visit (L2078),
        // isRepeatedContentType all arms (L2245), List<Optional<String>> with Optional.empty() (L2902, L2916, L2917)
        final FieldList visitSub = FieldList.of(Field.of("city", StandardSQLTypeName.STRING));
        final FieldValueList visitRec = FieldValueList.of(List.of(verifyCell("Seattle")), visitSub);
        final FieldList tcFields = FieldList.of(Field.of("obj", StandardSQLTypeName.STRING), fixBq2Struct("visit", visitSub),
                fixBqRepeatedField("opt_iter", StandardSQLTypeName.INT64), fixBqRepeatedField("opt_prim_arr", StandardSQLTypeName.INT64),
                fixBqRepeatedField("opt_list", StandardSQLTypeName.INT64), fixBqRepeatedField("opt_str", StandardSQLTypeName.STRING),
                Field.of("opt_singleton", StandardSQLTypeName.STRING));
        final FieldValueList tcRow = FieldValueList.of(
                List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of("wrapped")),
                        FieldValue.of(FieldValue.Attribute.RECORD, Optional.of(visitRec)), fixBqRepeated(verifyCell("1")), fixBqRepeated(verifyCell("2")),
                        fixBqRepeated(verifyCell("3")), fixBqRepeated(verifyCell("s")), FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.empty())),
                tcFields);
        final TypedCellTargets tc = BigQueryExecutor.toEntity(tcFields, tcRow, TypedCellTargets.class);
        assertEquals(Optional.of("wrapped"), tc.obj());
        assertEquals("Seattle", tc.visit().getCity());
        assertEquals(List.of(1L), tc.optIter().orElseThrow());
        assertArrayEquals(new int[] { 2 }, tc.optPrimArr().orElseThrow());
        assertEquals(List.of(3L), tc.optList().orElseThrow());
        assertEquals("[\"s\"]", tc.optStr().orElseThrow());
        assertEquals(List.of(Optional.empty()), tc.optSingleton());

        // queryForSingleValue(Optional.class) with manual Optional payload -> typedCell isObjectWrapperClass (L2065)
        final FieldList oneStr = FieldList.of(Field.of("s", StandardSQLTypeName.STRING));
        fixBqStubResult(oneStr, FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of("ok"))), oneStr));
        assertEquals(Optional.of("ok"), executor.queryForSingleValue(Optional.class, "SELECT s FROM t").orElseThrow());

        // acceptsBinaryElement all arms (L2897) and INT64 Map -> List<Long> (L2880)
        final FieldList binFields = FieldList.of(Field.of("objs", StandardSQLTypeName.BYTES), Field.of("arrs", StandardSQLTypeName.BYTES),
                Field.of("bufs", StandardSQLTypeName.BYTES), Field.of("strs", StandardSQLTypeName.BYTES));
        final byte[] bytes = { 1, 2 };
        final BinaryAcceptTargets binRes = BigQueryExecutor.toEntity(binFields,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, bytes), FieldValue.of(FieldValue.Attribute.PRIMITIVE, bytes),
                        FieldValue.of(FieldValue.Attribute.PRIMITIVE, bytes), FieldValue.of(FieldValue.Attribute.PRIMITIVE, bytes)), binFields),
                BinaryAcceptTargets.class);
        assertArrayEquals(bytes, (byte[]) binRes.objs().getFirst());
        assertArrayEquals(bytes, binRes.arrs().getFirst());
        assertEquals(2, binRes.bufs().getFirst().remaining());
        assertEquals(List.of("1", "2"), binRes.strs());

        // Comprehensive readSuppliedValue & readSuppliedSequence branches via supplied bean Map on STRUCT
        final FieldList branchSub = FieldList.of(Field.of("from_short", StandardSQLTypeName.INT64), Field.of("from_byte", StandardSQLTypeName.INT64),
                Field.of("from_long", StandardSQLTypeName.FLOAT64), Field.of("from_bool", StandardSQLTypeName.STRING),
                Field.of("from_char", StandardSQLTypeName.STRING), Field.of("from_sb", StandardSQLTypeName.STRING),
                Field.of("from_prim_arr", StandardSQLTypeName.STRING), Field.of("from_map", StandardSQLTypeName.STRING),
                Field.of("from_int_to_str_list", StandardSQLTypeName.INT64), Field.of("from_int_to_str_arr", StandardSQLTypeName.INT64),
                Field.of("int_from_obj_arr", StandardSQLTypeName.INT64), Field.of("int_from_list", StandardSQLTypeName.INT64),
                Field.of("dbl_from_int64", StandardSQLTypeName.INT64), fixBqRepeatedField("dbl_same", StandardSQLTypeName.FLOAT64),
                fixBqRepeatedField("int_from_rep_float", StandardSQLTypeName.FLOAT64), fixBqRepeatedField("dbl_from_rep_int", StandardSQLTypeName.INT64),
                fixBqRepeatedField("int_from_rep_str", StandardSQLTypeName.INT64), fixBq2Struct("existing_visit", visitSub),
                fixBqRepeatedField("rep_in_bean", StandardSQLTypeName.INT64), verifyRepeatedStruct("rep_struct_text", visitSub),
                Field.of("fv_text", StandardSQLTypeName.STRING), Field.of("fvl_text", StandardSQLTypeName.STRING));
        final FieldList branchOuter = FieldList.of(fixBq2Struct("bean", branchSub));
        final Visit existingVisit = new Visit();
        existingVisit.setCity("Denver");
        final double[] sameDoubles = { 1.5, 2.5 };
        final Map<String, Object> bm = new LinkedHashMap<>();
        bm.put("from_short", (short) 7);
        bm.put("from_byte", (byte) 8);
        bm.put("from_long", 1L);
        bm.put("from_bool", Boolean.TRUE);
        bm.put("from_char", 'Q');
        bm.put("from_sb", new StringBuilder("sb"));
        bm.put("from_prim_arr", new int[] { 1, 2 });
        bm.put("from_map", Map.of("a", 1));
        bm.put("from_int_to_str_list", 5L);
        bm.put("from_int_to_str_arr", 6L);
        bm.put("int_from_obj_arr", new Object[] { 3L, 4L });
        bm.put("int_from_list", List.of(5L, 6L));
        bm.put("dbl_from_int64", new double[] { 9.0 });
        bm.put("dbl_same", sameDoubles);
        bm.put("int_from_rep_float", List.of(1.0, 2.0));
        bm.put("dbl_from_rep_int", List.of(3L, 4L));
        bm.put("int_from_rep_str", List.of("7", "8"));
        bm.put("existing_visit", existingVisit);
        bm.put("rep_in_bean", new Object[] { 10L, 11L });
        bm.put("rep_struct_text", List.of(Map.of("city", "Austin")));
        bm.put("fv_text", verifyCell("via-fv"));
        final SuppliedValueBranches bres = BigQueryExecutor
                .toEntity(branchOuter, FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, bm)), branchOuter),
                        SuppliedValueBranchesHolder.class)
                .bean();
        assertEquals(BigDecimal.valueOf(7), bres.fromShort());
        assertEquals("8", bres.fromByte());
        assertEquals(Boolean.TRUE, bres.fromLong());
        assertEquals("true", bres.fromBool());
        assertEquals("Q", bres.fromChar());
        assertEquals("sb", bres.fromSb());
        assertEquals("[1, 2]", bres.fromPrimArr());
        assertEquals("{\"a\": 1}", bres.fromMap());
        assertEquals(List.of("5"), bres.fromIntToStrList());
        assertArrayEquals(new String[] { "6" }, bres.fromIntToStrArr());
        assertArrayEquals(new int[] { 3, 4 }, bres.intFromObjArr());
        assertArrayEquals(new int[] { 5, 6 }, bres.intFromList());
        assertArrayEquals(new double[] { 9.0 }, bres.dblFromInt64());
        assertSame(sameDoubles, bres.dblSame());
        assertArrayEquals(new int[] { 1, 2 }, bres.intFromRepFloat());
        assertArrayEquals(new double[] { 3.0, 4.0 }, bres.dblFromRepInt());
        assertArrayEquals(new int[] { 7, 8 }, bres.intFromRepStr());
        assertSame(existingVisit, bres.existingVisit());
        assertEquals(List.of(10L, 11L), bres.repInBean());
        assertEquals("[{\"city\": \"Austin\"}]", bres.repStructText());
        assertEquals("via-fv", bres.fvText());

        // SuppliedBeanCell with FieldValueList on String field (L3467) and INT64 Map -> List<String> (L2880)
        final Map<String, Object> fvlMap = Map.of("fvl_text",
                FieldValueList.of(List.of(verifyCell("x")), FieldList.of(Field.of("k", StandardSQLTypeName.STRING))));
        assertEquals("x",
                BigQueryExecutor
                        .toEntity(branchOuter, FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, fvlMap)), branchOuter),
                                SuppliedValueBranchesHolder.class)
                        .bean()
                        .fvlText());
        assertEquals(List.of("{\"a\": 1}"), BigQueryExecutor.toEntity(
                FieldList.of(Field.of("items", StandardSQLTypeName.INT64)), FieldValueList
                        .of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("a", 1))), FieldList.of(Field.of("items", StandardSQLTypeName.INT64))),
                ListFieldBean.class).items());
    }

    @Test
    void suppliedMapAndMemberVariantsCoverTextBinaryUntypedAndJsonEdgeBranches() throws Exception {
        final Field subStruct = fixBq2Struct("s", FieldList.of(Field.of("a", StandardSQLTypeName.STRING)));
        final Field nestedStruct = fixBq2Struct("outer", FieldList.of(subStruct));
        final Field subRepStruct = verifyRepeatedStruct("rs", FieldList.of(Field.of("a", StandardSQLTypeName.STRING)));
        final Field subRepStr = fixBqRepeatedField("r", StandardSQLTypeName.STRING);
        final FieldList fields = FieldList.of(
                fixBq2Struct("sb_members", FieldList.of(subStruct, fixBq2Struct("s2", FieldList.of(Field.of("a", StandardSQLTypeName.STRING))))),
                fixBq2Struct("fvl_members", FieldList.of(subRepStr)),
                fixBq2Struct("byte_members", FieldList.of(Field.of("b1", StandardSQLTypeName.BYTES), Field.of("b2", StandardSQLTypeName.BYTES))),
                fixBq2Struct("binary_str_members", FieldList.of(Field.of("b", StandardSQLTypeName.BYTES), Field.of("n", StandardSQLTypeName.INT64))),
                fixBq2Struct("untyped_members", FieldList.of(nestedStruct, subStruct, subRepStruct)),
                fixBq2Struct("untyped_list", FieldList.of(subStruct, fixBq2Struct("s2", FieldList.of(Field.of("a", StandardSQLTypeName.STRING))))),
                fixBq2Struct("obj_key_map", FieldList.of(Field.of("1", StandardSQLTypeName.INT64))),
                fixBq2Struct("long_key_list_map", FieldList.of(Field.of("1", StandardSQLTypeName.INT64))),
                fixBq2Struct("long_key_str_map", FieldList.of(Field.of("1", StandardSQLTypeName.INT64))),
                fixBq2Struct("long_key_dbl_list_map", FieldList.of(Field.of("1", StandardSQLTypeName.FLOAT64))),
                fixBq2Struct("long_key_null_fv", FieldList.of(Field.of("1", StandardSQLTypeName.INT64))), Field.of("json_null_int", StandardSQLTypeName.JSON),
                Field.of("json_map_to_str", StandardSQLTypeName.JSON), Field.of("json_record_fv", StandardSQLTypeName.JSON));

        final FieldValueList innerRec = FieldValueList.of(List.of(verifyCell("v")), FieldList.of(Field.of("a", StandardSQLTypeName.STRING)));
        final Map<String, Object> untypedMap = new LinkedHashMap<>();
        untypedMap.put("outer", Map.of("s", Map.of("a", verifyCell("deep"))));
        untypedMap.put("s", new Object[] { "arr-in-map" });
        untypedMap.put("rs", Map.of("a", "rep-non-seq"));

        final Map<String, Object> byteMap = new LinkedHashMap<>();
        byteMap.put("b1", Optional.empty());
        byteMap.put("b2", FieldValueList.of(List.of(verifyCell("65")), FieldList.of(Field.of("x", StandardSQLTypeName.INT64))));

        final Map<String, Object> binStrMap = new LinkedHashMap<>();
        binStrMap.put("b", ByteBuffer.wrap(new byte[] { 1, 2 }));
        binStrMap.put("n", new byte[] { 3, 4 });

        final Map<String, Object> jsonRecFvMap = new LinkedHashMap<>();
        jsonRecFvMap.put("rec", FieldValue.of(FieldValue.Attribute.RECORD, innerRec));
        jsonRecFvMap.put("plain", FieldValue.of(FieldValue.Attribute.PRIMITIVE, "ok"));

        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("s", Map.of("a", "hi"), "s2", "plain")),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("r", List.of("a"))), FieldValue.of(FieldValue.Attribute.PRIMITIVE, byteMap),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, binStrMap), FieldValue.of(FieldValue.Attribute.PRIMITIVE, untypedMap),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of(List.of(List.of(verifyCell("v1")), Map.of("a", "v2")))),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of(1L, 10L)), FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of(1L, 7L)),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of(1L, 8L)), FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of(1L, new int[] { 1, 2 })),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of(1L, FieldValue.of(FieldValue.Attribute.PRIMITIVE, null))),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("k", "")), FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("k", Map.of("x", 1))),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, jsonRecFvMap)), fields);

        final SuppliedMemberVariants res = BigQueryExecutor.toEntity(fields, row, SuppliedMemberVariants.class);
        assertEquals("{\"a\": \"hi\"}", res.sbMembers().get("s").toString());
        assertEquals("plain", res.sbMembers().get("s2").toString());

        // Non-record scalar on STRUCT StringBuilder member skips isSuppliedRecord (L3049 false) and throws wrapped CCE
        final FieldList sbOnly = FieldList
                .of(fixBq2Struct("sb_members", FieldList.of(fixBq2Struct("s2", FieldList.of(Field.of("a", StandardSQLTypeName.STRING))))));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(sbOnly,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("s2", 123))), sbOnly), SuppliedMemberVariants.class));
        assertEquals("a", res.fvlMembers().get("r").get(0).getStringValue());
        assertNull(res.byteMembers().get("b1"));
        assertArrayEquals(new byte[] { 65 }, res.byteMembers().get("b2"));
        assertEquals("AQI=", res.binaryStrMembers().get("b"));
        assertEquals("[3, 4]", res.binaryStrMembers().get("n"));
        assertEquals(Map.of("s", Map.of("a", "deep")), res.untypedMembers().get("outer"));
        assertArrayEquals(new Object[] { "arr-in-map" }, (Object[]) res.untypedMembers().get("s"));
        assertEquals(List.of("v1"), res.untypedList().get(0));
        assertEquals(Map.of("a", "v2"), res.untypedList().get(1));
        assertEquals(10L, res.objKeyMap().get(1L));
        assertEquals(List.of(7L), res.longKeyListMap().get(1L));
        assertEquals("8", res.longKeyStrMap().get(1L));
        assertEquals(List.of(1.0, 2.0), res.longKeyDblListMap().get(1L));
        assertNull(res.longKeyNullFv().get(1L));
        assertNull(res.jsonNullInt().get("k"));
        assertEquals("{\"x\": 1}", res.jsonMapToStr().get("k"));
        assertEquals(Map.of("a", "v"), res.jsonRecordFv().get("rec"));
        assertEquals("ok", res.jsonRecordFv().get("plain"));

        // JSON bean with Object property holding RECORD cell -> readSuppliedValue untyped PROPERTY recordShape==null (L2947)
        final FieldList jsonBeanField = FieldList.of(Field.of("b", StandardSQLTypeName.JSON));
        final RawObjectJsonBean rawBean = BigQueryExecutor.toEntity(jsonBeanField, FieldValueList
                .of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("raw", FieldValue.of(FieldValue.Attribute.RECORD, innerRec)))), jsonBeanField),
                RawObjectJsonBeanHolder.class).b();
        assertEquals(innerRec, rawBean.raw());

        // Schema-less binaryText with byte[] (field == null at L3360) and ByteBuffer -> StringBuilder (L3346)
        when(mockTableResult.getSchema()).thenReturn(null);
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockBigQuery.query(any(com.google.cloud.bigquery.QueryJobConfiguration.class))).thenReturn(mockTableResult);
        when(mockTableResult.getValues()).thenReturn(List.of(FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, new byte[] { 1, 2 })))));
        assertEquals("[1, 2]", executor.queryForSingleValue(String.class, "SELECT x FROM t").orElseThrow());
        when(mockTableResult.getValues())
                .thenReturn(List.of(FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, ByteBuffer.wrap(new byte[] { 1, 2 }))))));
        assertEquals("AQI=", executor.queryForSingleValue(StringBuilder.class, "SELECT x FROM t").orElseThrow().toString());
    }

    public record RawObjectJsonBeanHolder(RawObjectJsonBean b) {
    }
}
