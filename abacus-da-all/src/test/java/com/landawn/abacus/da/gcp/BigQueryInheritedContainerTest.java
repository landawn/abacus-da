package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.util.N;

public class BigQueryInheritedContainerTest extends BigQueryExecutorTestSupport {
    private static final String LITERAL = "9007199254740993.12345678901234567890";
    private static final BigDecimal AMOUNT = new BigDecimal(LITERAL);

    @Test
    void wholeRowsHonorInheritedCollectionAndMapTypes() throws Exception {
        final FieldList fields = FieldList.of(Field.of("7", StandardSQLTypeName.BIGNUMERIC), Field.of("8", StandardSQLTypeName.BIGNUMERIC));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell(LITERAL), verifyCell(null)), fields);
        fixBqStubResult(fields, row);

        assertEquals(Arrays.asList(AMOUNT, null), BigQueryExecutor.toList(mockTableResult, Amounts.class).getFirst());
        assertEquals(Arrays.asList(AMOUNT, null), N.convert(row, Amounts.class));
        assertEquals(LITERAL, executor.stream(Labels.class, "SELECT * FROM t").toList().getFirst().get(7L));
        assertEquals(LITERAL, N.convert(row, Labels.class).get(7L));
        assertEquals(Arrays.asList(LITERAL, null), BigQueryExecutor.toList(mockTableResult, List.class).getFirst());
        assertEquals(LITERAL, BigQueryExecutor.toList(mockTableResult, Map.class).getFirst().get("7"));

        final FieldList conflicting = FieldList.of(Field.of("7", StandardSQLTypeName.STRING), Field.of("07", StandardSQLTypeName.STRING));
        fixBqStubResult(conflicting, FieldValueList.of(List.of(verifyCell("first"), verifyCell("second")), conflicting));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, Labels.class));
    }

    public static class Texts extends ArrayList<String> {
        private static final long serialVersionUID = 1L;
    }

    public static class SortedLongs extends TreeSet<Long> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    void aRowOfTextsHoldsTheJsonOfItsNestedCells() throws Exception {
        final FieldList fields = FieldList.of(Field.of("record", StandardSQLTypeName.STRUCT, Field.of("n", StandardSQLTypeName.INT64)),
                fixBqRepeatedField("names", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(List.of(fixBqRecord(verifyCell("4")), fixBqRepeated(verifyCell("x"))), fields);
        fixBqStubResult(fields, row);
        final Texts texts = BigQueryExecutor.toList(mockTableResult, Texts.class).getFirst();
        assertEquals(2, texts.size());
        assertEquals(List.of("x"), N.fromJson(texts.get(1), List.class));
        assertTrue(texts.get(0).contains("4"), texts.get(0));
    }

    @Test
    void aRejectedCellOfATypedRowIsReportedForTheRow() throws Exception {
        final FieldList fields = FieldList.of(Field.of("n", StandardSQLTypeName.INT64));
        fixBqStubResult(fields, FieldValueList.of(List.of(verifyCell(null)), fields));
        final var failure = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, SortedLongs.class));
        assertTrue(failure.getMessage().contains("not accepted by the row collection"), failure.getMessage());
    }

    @Entity
    public static class NumericKeys extends LinkedHashMap<Long, Object> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    void wholeRowsDecodeTypedMapValuesButRetainNestedMapsForObjectValues() throws Exception {
        final FieldList fields = FieldList.of(fixBqRepeatedField("7", StandardSQLTypeName.BYTES));
        final FieldValueList row = FieldValueList.of(List.of(fixBqRepeated(verifyCell("AQI="))), fields);
        fixBqStubResult(fields, row);
        assertEquals(List.of(ByteBuffer.wrap(new byte[] { 1, 2 })), BigQueryExecutor.toList(mockTableResult, Columns.class).getFirst().get("7"));

        final FieldList nested = FieldList.of(Field.of("7", StandardSQLTypeName.STRUCT, Field.of("n", StandardSQLTypeName.INT64)));
        final FieldValueList record = FieldValueList.of(List.of(fixBqRecord(verifyCell("42"))), nested);
        assertEquals(Map.of(7L, Map.of("n", "42")), BigQueryExecutor.toEntity(nested, record, NumericKeys.class));
    }

    @Test
    void fixedAndReorderedBoundsAreRetainedForRepeatedAndStructCells() throws Exception {
        final FieldList fields = FieldList.of(fixBqRepeatedField("amounts", StandardSQLTypeName.BIGNUMERIC),
                Field.of("labels", StandardSQLTypeName.STRUCT, Field.of("7", StandardSQLTypeName.STRING)),
                Field.of("totals", StandardSQLTypeName.STRUCT, Field.of("3", StandardSQLTypeName.BIGNUMERIC)));
        final FieldValueList row = FieldValueList
                .of(List.of(fixBqRepeated(verifyCell(LITERAL)), fixBqRecord(verifyCell("first")), fixBqRecord(verifyCell(LITERAL))), fields);
        fixBqStubResult(fields, row);

        assertValues(BigQueryExecutor.toEntity(fields, row, Values.class));
        assertValues(BigQueryExecutor.toList(mockTableResult, Values.class).getFirst());
        assertEquals(List.of(Map.of(3L, AMOUNT)), BigQueryExecutor.extractData(mockTableResult, Values.class).getColumn("totals"));
    }

    @Test
    void jsonRetainsInheritedElementKeyAndValueTypes() {
        final FieldList fields = FieldList.of(Field.of("amounts", StandardSQLTypeName.JSON), Field.of("labels", StandardSQLTypeName.JSON),
                Field.of("totals", StandardSQLTypeName.JSON));
        final FieldValueList row = FieldValueList
                .of(List.of(verifyCell("[" + LITERAL + "]"), verifyCell("{\"7\":\"first\"}"), verifyCell("{\"3\":" + LITERAL + "}")), fields);

        assertValues(BigQueryExecutor.toEntity(fields, row, Values.class));
    }

    private static void assertValues(final Values result) {
        assertEquals(List.of(AMOUNT), result.amounts());
        assertEquals(Map.of(7L, "first"), result.labels());
        assertEquals(Map.of(3L, AMOUNT), result.totals());
    }

    @Test
    void aSingleStructUsesItsDeclaredMapKeyTypeAndChecksCollisions() throws Exception {
        final Field label = Field.of("1", StandardSQLTypeName.STRING);
        final FieldList fields = FieldList.of(Field.of("labels", StandardSQLTypeName.STRUCT, label));
        final FieldValueList row = FieldValueList.of(List.of(fixBqRecord(verifyCell("first"))), fields);
        fixBqStubResult(fields, row);
        assertEquals(Map.of(1L, "first"), executor.queryForSingleValue(Labels.class, "SELECT labels FROM t").get());
        assertEquals(Map.of(1L, "first"), BigQueryExecutor.toList(mockTableResult, Labels[].class).getFirst()[0]);

        final FieldList conflicting = FieldList.of(Field.of("labels", StandardSQLTypeName.STRUCT, label, Field.of("01", StandardSQLTypeName.STRING)));
        fixBqStubResult(conflicting, FieldValueList.of(List.of(fixBqRecord(verifyCell("first"), verifyCell("second"))), conflicting));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(Labels.class, "SELECT labels FROM t"));
    }

    @Test
    void nestedRepeatedBinaryFieldsRemainReadableInTheDeclaredContainer() throws Exception {
        final Field bytes = fixBqRepeatedField("chunks", StandardSQLTypeName.BYTES);
        final FieldList fields = FieldList.of(bytes, verifyRepeatedStruct("rows", FieldList.of(bytes)));
        final FieldValue chunks = fixBqRepeated(verifyCell("AQID"));
        final FieldValueList row = FieldValueList.of(List.of(chunks, fixBqRepeated(fixBqRecord(chunks))), fields);
        fixBqStubResult(fields, row);

        final Binary result = BigQueryExecutor.toEntity(fields, row, Binary.class);
        final ByteBuffer expected = ByteBuffer.wrap(new byte[] { 1, 2, 3 });
        assertEquals(List.of(expected), result.chunks().orElseThrow());
        assertEquals(List.of(expected), result.rows().getFirst().get("chunks"));
        assertEquals(List.of(expected), executor.queryForSingleValue(Buffers.class, "SELECT chunks FROM t").get());
    }

    public record NestedIterables(Map<String, Iterable<ByteBuffer>> binaries, List<Map<String, Iterable<com.google.cloud.Date>>> calendars) {
    }

    public record PlainElements(List<Optional<ByteBuffer>> chunks, List<Instant> events, List<com.google.cloud.Date> dates) {
    }

    @Test
    void plainRepeatedElementsUseTheSameDecodersAsSdkCells() throws Exception {
        final FieldList fields = FieldList.of(fixBqRepeatedField("chunks", StandardSQLTypeName.BYTES),
                fixBqRepeatedField("events", StandardSQLTypeName.TIMESTAMP), fixBqRepeatedField("dates", StandardSQLTypeName.DATE));
        final Instant alreadyDecoded = Instant.ofEpochSecond(11);
        final FieldValue bytes = FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList("AQI=", verifyCell("AwQ="), null));
        final FieldValueList row = FieldValueList.of(List.of(bytes, FieldValue.of(FieldValue.Attribute.REPEATED, List.of("1.123456", alreadyDecoded)),
                FieldValue.of(FieldValue.Attribute.REPEATED, List.of("2026-12-15"))), fields);
        fixBqStubResult(fields, row);

        final ByteBuffer one = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer two = ByteBuffer.wrap(new byte[] { 3, 4 });
        final PlainElements converted = BigQueryExecutor.toEntity(fields, row, PlainElements.class);
        assertEquals(List.of(Optional.of(one), Optional.of(two), Optional.empty()), converted.chunks());
        assertEquals(List.of(Instant.ofEpochSecond(1, 123_456_000), alreadyDecoded), converted.events());
        assertEquals(List.of(com.google.cloud.Date.parseDate("2026-12-15")), converted.dates());
        assertEquals(Arrays.asList(one, two, null), executor.queryForSingleValue(Buffers.class, "SELECT chunks FROM t").get());
        assertArrayEquals(new ByteBuffer[] { one, two, null }, executor.queryForSingleNonNull(ByteBuffer[].class, "SELECT chunks FROM t").get());
        assertEquals(Arrays.asList("AQI=", "AwQ=", null), BigQueryExecutor.toMap(fields, row).get("chunks"));
    }

    @Test
    void plainRepeatedTextCannotBypassBinaryValidation() {
        final FieldList fields = FieldList.of(fixBqRepeatedField("chunks", StandardSQLTypeName.BYTES));
        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, List.of("%%%"))), fields);
        final IllegalStateException error = assertThrows(IllegalStateException.class, () -> BigQueryExecutor.toEntity(fields, row, PlainElements.class));
        assertInstanceOf(IllegalArgumentException.class, error.getCause());
    }

    public record NestedChunk(ByteBuffer data) {
    }

    public record NestedChunks(List<NestedChunk> rows) {
    }

    public record RawChunks(List<FieldValueList> rows) {
    }

    public record MixedRecords(List<Map<String, ByteBuffer>> rows, List<List<Instant>> events, List<Map<String, com.google.cloud.Date>> calendars) {
    }

    @Test
    void manualStructTextUsesTheFieldSchemaWithoutCorruptingSdkSiblings() {
        final FieldList fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("bytes", StandardSQLTypeName.BYTES))),
                verifyRepeatedStruct("events", FieldList.of(Field.of("time", StandardSQLTypeName.TIMESTAMP))));
        final FieldValueList row = FieldValueList
                .of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(fixBqRecord(verifyCell("AQI=")), Map.of("bytes", "AwQ="))),
                        FieldValue.of(FieldValue.Attribute.REPEATED, List.of(List.of("2.000001"), fixBqRecord(verifyCell("1.123456"))))), fields);
        final MixedRecords result = BigQueryExecutor.toEntity(fields, row, MixedRecords.class);
        assertEquals(List.of(Map.of("bytes", ByteBuffer.wrap(new byte[] { 1, 2 })), Map.of("bytes", ByteBuffer.wrap(new byte[] { 3, 4 }))), result.rows());
        assertEquals(List.of(List.of(Instant.ofEpochSecond(2, 1_000)), List.of(Instant.ofEpochSecond(1, 123_456_000))), result.events());

        final FieldValue invalid = FieldValue.of(FieldValue.Attribute.REPEATED, List.of(fixBqRecord(verifyCell("AQI=")), Map.of("other", "AwQ=")));
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> BigQueryExecutor.toEntity(FieldList.of(fields.get(0)), FieldValueList.of(List.of(invalid)), MixedRecords.class));
        assertTrue(error.getMessage().contains("rows[1]"), error.getMessage());
    }

    public record SuppliedRecords(List<Map<String, Iterable<ByteBuffer>>> rows) {
    }

    public record SuppliedColumns(List<Reversed<ByteBuffer, Long>> rows) {
    }

    @Test
    void manualStructNamesAreConvertedOnceToTheDeclaredMapKeyType() {
        final FieldList fields = FieldList
                .of(verifyRepeatedStruct("rows", FieldList.of(Field.of("1", StandardSQLTypeName.BYTES), Field.of("01", StandardSQLTypeName.BYTES))));
        final FieldValue records = FieldValue.of(FieldValue.Attribute.REPEATED, List.of(Map.of("1", "AQI=")));
        final SuppliedColumns result = BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(records)), SuppliedColumns.class);
        assertEquals(Map.of(1L, ByteBuffer.wrap(new byte[] { 1, 2 })), result.rows().getFirst());

        final FieldValue duplicateKeys = FieldValue.of(FieldValue.Attribute.REPEATED, List.of(Map.of("1", "AQI=", "01", "AwQ=")));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(duplicateKeys)), SuppliedColumns.class));
    }

    @Test
    void aManualIterableCanBeReadEvenWhenItAllowsOnlyOneTraversal() {
        final FieldList fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(fixBqRepeatedField("bytes", StandardSQLTypeName.BYTES))));
        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 1, 2 });
        final var iterator = List.of(bytes).iterator();
        final Iterable<ByteBuffer> once = () -> iterator;
        final FieldValue records = FieldValue.of(FieldValue.Attribute.REPEATED, List.of(Map.of("bytes", once), Map.of("bytes", List.of("AQI="))));
        final SuppliedRecords result = BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(records)), SuppliedRecords.class);
        assertSame(bytes, result.rows().getFirst().get("bytes").iterator().next());
        assertEquals(bytes, result.rows().getLast().get("bytes").iterator().next());
    }

    public record RecursiveRecords(List<Nodes> rows) {
    }

    @Test
    void repeatedManualContainersRejectCyclesButAllowSharedSiblings() {
        final FieldList fields = FieldList.of(verifyRepeatedStruct("rows",
                FieldList.of(fixBqRepeatedField("a", StandardSQLTypeName.INT64), fixBqRepeatedField("b", StandardSQLTypeName.INT64))));
        final Nodes leaf = new Nodes();
        final Nodes parent = new Nodes();
        parent.add(leaf);
        parent.add(leaf);
        final FieldValue records = FieldValue.of(FieldValue.Attribute.REPEATED, List.of(parent, parent));
        final FieldValueList row = FieldValueList.of(List.of(records));
        assertEquals(List.of(parent, parent), BigQueryExecutor.toEntity(fields, row, RecursiveRecords.class).rows());
        leaf.add(parent);
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, row, RecursiveRecords.class));
    }

    @Test
    void alreadyDecodedRecordsDoNotSendTheirSdkSiblingsThroughJson() {
        final FieldList fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("bytes", StandardSQLTypeName.BYTES))),
                verifyRepeatedStruct("events", FieldList.of(Field.of("time", StandardSQLTypeName.TIMESTAMP))),
                verifyRepeatedStruct("calendars", FieldList.of(Field.of("day", StandardSQLTypeName.DATE))));
        final ByteBuffer binary = ByteBuffer.wrap(new byte[] { 0, 3, 4 }).position(1);
        final Instant instant = Instant.ofEpochSecond(2);
        final com.google.cloud.Date date = com.google.cloud.Date.parseDate("2026-12-15");
        final FieldValueList row = FieldValueList
                .of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(fixBqRecord(verifyCell("AQI=")), Map.of("bytes", binary))),
                        FieldValue.of(FieldValue.Attribute.REPEATED, List.of(List.of(instant), fixBqRecord(verifyCell("1.123456")))),
                        FieldValue.of(FieldValue.Attribute.REPEATED, List.of(fixBqRecord(verifyCell("2026-12-14")), Map.of("day", date)))), fields);
        final MixedRecords result = BigQueryExecutor.toEntity(fields, row, MixedRecords.class);
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), result.rows().getFirst().get("bytes"));
        assertSame(binary, result.rows().getLast().get("bytes"));
        assertEquals(1, binary.position());
        assertEquals(List.of(List.of(instant), List.of(Instant.ofEpochSecond(1, 123_456_000))), result.events());
        assertEquals(List.of(Map.of("day", com.google.cloud.Date.parseDate("2026-12-14")), Map.of("day", date)), result.calendars());
    }

    @Test
    void alreadyWrappedBinaryElementsKeepTheirRemainingBytes() {
        final ByteBuffer buffer = ByteBuffer.wrap(new byte[] { 0, 3, 4 }).position(1);
        final FieldList fields = FieldList.of(fixBqRepeatedField("chunks", StandardSQLTypeName.BYTES));
        final FieldValue cell = FieldValue.of(FieldValue.Attribute.REPEATED, List.of("AQI=", Optional.of(buffer), Optional.empty(), Optional.of("BQY=")));
        final PlainElements result = BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(cell)), PlainElements.class);
        assertEquals(List.of(Optional.of(ByteBuffer.wrap(new byte[] { 1, 2 })), Optional.of(buffer), Optional.empty(),
                Optional.of(ByteBuffer.wrap(new byte[] { 5, 6 }))), result.chunks());
        assertSame(buffer, result.chunks().get(1).orElseThrow());
        assertEquals(1, buffer.position());
    }

    public record NestedOptionals(List<Optional<Optional<ByteBuffer>>> chunks) {
    }

    @Test
    void aMissingOuterWrapperIsDistinctFromAMissingInnerWrapper() {
        final FieldList fields = FieldList.of(fixBqRepeatedField("chunks", StandardSQLTypeName.BYTES));
        final FieldValue cell = FieldValue.of(FieldValue.Attribute.REPEATED,
                List.of(Optional.empty(), Optional.of(Optional.empty()), Optional.of(Optional.of("AQI="))));
        final NestedOptionals result = BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(cell)), NestedOptionals.class);
        assertEquals(List.of(Optional.empty(), Optional.of(Optional.empty()), Optional.of(Optional.of(ByteBuffer.wrap(new byte[] { 1, 2 })))), result.chunks());
    }

    public record RawFields(Map<String, FieldValueList> fields, List<Map<String, FieldValueList>> rows) {
    }

    @Test
    void aRawRepeatedPayloadInsideATypedMapIsTheOriginalFieldValueList() {
        final Field labels = fixBqRepeatedField("labels", StandardSQLTypeName.STRING);
        final FieldList fields = FieldList.of(Field.of("fields", StandardSQLTypeName.STRUCT, labels), verifyRepeatedStruct("rows", FieldList.of(labels)));
        final FieldValueList payload = FieldValueList.of(List.of(verifyCell("a"), verifyCell("b")));
        final FieldValue record = fixBqRecord(FieldValue.of(FieldValue.Attribute.REPEATED, payload));
        final FieldValueList row = FieldValueList.of(List.of(record, fixBqRepeated(record)), fields);
        final RawFields result = BigQueryExecutor.toEntity(fields, row, RawFields.class);
        assertSame(payload, result.fields().get("labels"));
        assertSame(payload, result.rows().getFirst().get("labels"));
    }

    public record TextRecords(List<String[]> rows) {
    }

    public record RangeRecords(List<Map<String, Optional<String>>> rows) {
    }

    @Test
    void manualTextAndNullFieldsUseTheSameRangeAndWrapperRulesAsSdkRecords() {
        final FieldList fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("window", StandardSQLTypeName.RANGE))));
        final String range = "[2020-01-01, NULL)";
        final FieldValue records = FieldValue.of(FieldValue.Attribute.REPEATED,
                List.of(fixBqRecord(verifyCell(range)), Map.of("window", range), Map.of("window", verifyCell(null))));
        final RangeRecords result = BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(records)), RangeRecords.class);
        final Map<String, Optional<String>> expected = Map.of("window", Optional.of("[2020-01-01, UNBOUNDED)"));
        assertEquals(List.of(expected, expected, Map.of("window", Optional.empty())), result.rows());
    }

    @Test
    void aRangeFieldDoesNotChangeHowArrayElementsRenderOtherStructuredFields() {
        final Field nested = Field.of("details", StandardSQLTypeName.STRUCT, Field.of("a", StandardSQLTypeName.STRING),
                Field.of("b", StandardSQLTypeName.STRING));
        final FieldList fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("window", StandardSQLTypeName.RANGE), nested)));
        final String range = "[2020-01-01, 2020-02-01)";
        final FieldValue row = fixBqRecord(verifyCell(range), fixBqRecord(verifyCell("x"), verifyCell("y")));
        final TextRecords result = BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(fixBqRepeated(row))), TextRecords.class);
        assertArrayEquals(new String[] { range, "[\"x\", \"y\"]" }, result.rows().getFirst());
    }

    @Test
    void repeatedStructsKeepTheClientRecordsWhenTheElementTypeRequestsThem() throws Exception {
        final FieldList fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("data", StandardSQLTypeName.BYTES))));
        final FieldValue first = fixBqRecord(verifyCell("AQI="));
        final FieldValue second = fixBqRecord(verifyCell("AwQ="));
        final FieldValueList payload = FieldValueList.of(List.of(first, second));
        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, payload)));
        fixBqStubResult(fields, row);

        assertSame(payload, executor.queryForSingleValue(FieldValueList.class, "SELECT rows FROM t").get());
        final FieldValueList[] records = executor.queryForSingleValue(FieldValueList[].class, "SELECT rows FROM t").get();
        assertEquals(2, records.length);
        assertSame(first.getValue(), records[0]);
        assertSame(second.getValue(), records[1]);
        final List<FieldValueList> typed = BigQueryExecutor.toEntity(fields, row, RawChunks.class).rows();
        assertSame(first.getValue(), typed.getFirst());
        assertSame(second.getValue(), typed.getLast());

        when(mockTableResult.getSchema()).thenReturn(null);
        assertSame(second.getValue(), executor.queryForSingleNonNull(FieldValueList[].class, "SELECT rows FROM t").get()[1]);
    }

    @Test
    void plainRepeatedRecordsUseTheirEnclosingFieldSchema() throws Exception {
        final FieldList fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("data", StandardSQLTypeName.BYTES))));
        final FieldValueList record = FieldValueList.of(List.of(verifyCell("AQI=")));
        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(record))), fields);
        fixBqStubResult(fields, row);

        final NestedChunk expected = new NestedChunk(ByteBuffer.wrap(new byte[] { 1, 2 }));
        assertEquals(List.of(expected), BigQueryExecutor.toEntity(fields, row, NestedChunks.class).rows());
        assertArrayEquals(new NestedChunk[] { expected }, executor.queryForSingleValue(NestedChunk[].class, "SELECT rows FROM t").get());
        assertEquals(List.of(Map.of("data", "AQI=")), BigQueryExecutor.toMap(fields, row).get("rows"));
    }

    @Test
    void nestedIterableArgumentsKeepRepeatedFieldSchema() {
        final Field bytes = fixBqRepeatedField("chunks", StandardSQLTypeName.BYTES);
        final Field dates = fixBqRepeatedField("days", StandardSQLTypeName.DATE);
        final FieldList fields = FieldList.of(Field.of("binaries", StandardSQLTypeName.STRUCT, bytes), verifyRepeatedStruct("calendars", FieldList.of(dates)));
        final FieldValueList row = FieldValueList
                .of(List.of(fixBqRecord(fixBqRepeated(verifyCell("AQID"))), fixBqRepeated(fixBqRecord(fixBqRepeated(verifyCell("2026-12-15"))))), fields);

        final NestedIterables result = BigQueryExecutor.toEntity(fields, row, NestedIterables.class);
        assertEquals(List.of(ByteBuffer.wrap(new byte[] { 1, 2, 3 })), result.binaries().get("chunks"));
        assertEquals(List.of(com.google.cloud.Date.parseDate("2026-12-15")), result.calendars().getFirst().get("days"));
    }

    public record Measurements(Number scalar, Optional<Number> wrapped, List<Number> series, List<Optional<Number>> readings, Map<String, Number> metrics) {
    }

    @Test
    void float64SpecialValuesKeepTheirNumericTypeInPropertiesAndContainers() throws Exception {
        final Field scalar = Field.of("scalar", StandardSQLTypeName.FLOAT64);
        final FieldList fields = FieldList.of(scalar, Field.of("wrapped", StandardSQLTypeName.FLOAT64),
                fixBqRepeatedField("series", StandardSQLTypeName.FLOAT64), fixBqRepeatedField("readings", StandardSQLTypeName.FLOAT64),
                Field.of("metrics", StandardSQLTypeName.STRUCT, scalar));
        for (final Double value : List.of(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 1.25d)) {
            final FieldValue cell = verifyCell(value.toString());
            final FieldValueList row = FieldValueList.of(List.of(cell, cell, fixBqRepeated(cell), fixBqRepeated(cell), fixBqRecord(cell)), fields);
            final Measurements expected = new Measurements(value, Optional.of(value), List.of(value), List.of(Optional.of(value)), Map.of("scalar", value));
            assertEquals(expected, BigQueryExecutor.toEntity(fields, row, Measurements.class));
            assertEquals(value.toString(), BigQueryExecutor.toMap(fields, row).get("scalar"));
            final FieldList single = FieldList.of(scalar);
            fixBqStubResult(single, FieldValueList.of(List.of(cell), single));
            assertEquals(value, executor.queryForSingleValue(Number.class, "SELECT scalar FROM t").get());
        }
        final FieldList decimal = FieldList.of(Field.of("scalar", StandardSQLTypeName.NUMERIC));
        final FieldValueList malformed = FieldValueList.of(List.of(verifyCell("NaN")), decimal);
        assertThrows(NumberFormatException.class, () -> BigQueryExecutor.toEntity(decimal, malformed, Measurements.class));
    }

    @Test
    void binaryStructsDecodeBeforeConvertingTheMapKeys() {
        final Field bytes = Field.of("7", StandardSQLTypeName.BYTES);
        final FieldList fields = FieldList.of(Field.of("indexed", StandardSQLTypeName.STRUCT, bytes), Field.of("arrays", StandardSQLTypeName.STRUCT, bytes),
                verifyRepeatedStruct("rows", FieldList.of(bytes)));
        final FieldValue struct = fixBqRecord(verifyCell("AQID"));
        final FieldValueList row = FieldValueList.of(List.of(struct, struct, fixBqRepeated(struct)), fields);

        final BinaryStructs result = BigQueryExecutor.toEntity(fields, row, BinaryStructs.class);
        final byte[] expected = { 1, 2, 3 };
        assertEquals(ByteBuffer.wrap(expected), result.indexed().get(7L));
        assertArrayEquals(expected, result.arrays().get("7"));
        assertEquals(List.of(ByteBuffer.wrap(expected)), result.rows().getFirst());
    }

    @Test
    void rejectedStructEntriesNameTheSourceFieldBeforeKeyConversion() {
        final FieldList fields = FieldList
                .of(Field.of("chunks", StandardSQLTypeName.STRUCT, Field.of("2", StandardSQLTypeName.BYTES), Field.of("007", StandardSQLTypeName.BYTES)));
        final FieldValueList row = FieldValueList.of(List.of(fixBqRecord(verifyCell("AQID"), verifyCell(null))), fields);

        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, row, StrictBinary.class));
        assertTrue(failure.getMessage().startsWith("Field (007, null)"), failure.getMessage());
        assertInstanceOf(NullPointerException.class, failure.getCause());
    }

    public record StrictBinary(ConcurrentHashMap<Long, ByteBuffer> chunks) {
    }

    @Test
    void rejectedScalarEntriesAlsoRetainTheUnconvertedSubfieldName() {
        final FieldList fields = FieldList.of(Field.of("labels", StandardSQLTypeName.STRUCT, Field.of("007", StandardSQLTypeName.STRING)));
        final FieldValueList row = FieldValueList.of(List.of(fixBqRecord(verifyCell(null))), fields);

        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, row, StrictLabels.class));
        assertTrue(failure.getMessage().startsWith("Field (007, null)"), failure.getMessage());
        assertInstanceOf(NullPointerException.class, failure.getCause());
    }

    public record StrictLabels(ConcurrentHashMap<Long, String> labels) {
    }

    @Test
    void aCustomMapComparatorMustNotHideDistinctFieldNames() {
        final FieldList fields = FieldList.of(Field.of("UPC", StandardSQLTypeName.STRING), Field.of("upc", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell(null), verifyCell("lower")), fields);
        assertEquals(2, BigQueryExecutor.toMap(fields, row).size());
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toMap(fields, row, size -> new TreeMap<>(String.CASE_INSENSITIVE_ORDER)));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toMap(row, BigQueryInheritedContainerTest::seededMap));
    }

    private static Map<String, Object> seededMap(final int size) {
        final Map<String, Object> result = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        result.put("seed", "original");
        return result;
    }

    @Test
    void suppliedEntriesArePreservedAtEveryDepthAndExactDuplicateFieldsKeepTheirLastValue() {
        final Field nested = Field.of("label", StandardSQLTypeName.STRING);
        final FieldList fields = FieldList.of(Field.of("details", StandardSQLTypeName.STRUCT, nested, nested));
        final FieldValueList row = FieldValueList.of(List.of(fixBqRecord(verifyCell("first"), verifyCell("last"))), fields);
        assertEquals(Map.of("seed", "original", "details", Map.of("seed", "original", "label", "last")),
                BigQueryExecutor.toMap(row, BigQueryInheritedContainerTest::seededMap));
        final FieldList conflict = FieldList.of(Field.of("details", StandardSQLTypeName.STRUCT, nested, Field.of("SEED", StandardSQLTypeName.STRING)));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toMap(conflict, row, BigQueryInheritedContainerTest::seededMap));
    }

    @Test
    void recursiveMetadataStopsAtTheActualNestedJsonValue() {
        final FieldList fields = FieldList.of(Field.of("values", StandardSQLTypeName.JSON));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("[[]]")), fields);

        final Nodes nodes = BigQueryExecutor.toEntity(fields, row, Recursive.class).values();
        assertInstanceOf(Nodes.class, nodes.getFirst());
        assertEquals(List.of(), nodes.getFirst());
    }

    public record Values(Amounts amounts, Labels labels, Reversed<Number, Long> totals) {
    }

    public record Binary(Optional<Buffers> chunks, List<Columns> rows) {
    }

    public record BinaryStructs(Reversed<ByteBuffer, Long> indexed, Map<String, byte[]> arrays, List<Buffers> rows) {
    }

    public record Recursive(Nodes values) {
    }

    public static class Amounts extends ArrayList<Number> {
        private static final long serialVersionUID = 1L;
    }

    public static class Labels extends LinkedHashMap<Long, String> {
        private static final long serialVersionUID = 1L;
    }

    public static class Reversed<V, K> extends LinkedHashMap<K, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class Columns extends LinkedHashMap<String, Buffers> {
        private static final long serialVersionUID = 1L;
    }

    public static class Buffers extends ArrayList<ByteBuffer> {
        private static final long serialVersionUID = 1L;
    }

    public static class Nodes extends ArrayList<Nodes> {
        private static final long serialVersionUID = 1L;
    }
}
