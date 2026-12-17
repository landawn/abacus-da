package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.JsonXmlField;

/** A buffer must be readable before hashing, since equals and hashCode see just the remaining bytes. */
class BigQueryJsonBufferTest extends BigQueryExecutorTestSupport {
    private static final ByteBuffer FIRST = ByteBuffer.wrap(new byte[] { 1, 2 });
    private static final ByteBuffer SECOND = ByteBuffer.wrap(new byte[] { 3, 4 });
    private static final String VALUES = "[\"AQI=\",\"AwQ=\"]";
    private static final String PAIRS = "{\"AQI=\":\"AwQ=\",\"AwQ=\":\"AQI=\"}";

    public record Binary(ByteBuffer data, List<ByteBuffer> list, Iterable<ByteBuffer> sequence, ByteBuffer[] array, Set<ByteBuffer> unique,
            Map<ByteBuffer, Optional<ByteBuffer>> pairs, List<Optional<ByteBuffer>> wrapped) {
    }

    public record Images(Optional<Binary> child, List<Binary> rows, List<Set<ByteBuffer>> groups, Number cost) {
    }

    private static Binary read(final StandardSQLTypeName type, final String prop, final String text) {
        return BigQueryExecutor.toEntity(FieldList.of(Field.of(prop, type)), FieldValueList.of(List.of(verifyCell(text))), Binary.class);
    }

    @Test
    void duplicateDetectionUsesTheDecodedContentsOfEachValue() {
        for (final var type : List.of(StandardSQLTypeName.JSON, StandardSQLTypeName.STRING)) {
            final var unique = read(type, "unique", "[\"AQI=\",\"AwQ=\",\"AQI=\"]").unique();
            assertEquals(Set.of(FIRST, SECOND), unique);
            assertTrue(unique.contains(SECOND));
            final var pairs = read(type, "pairs", PAIRS).pairs();
            assertEquals(Map.of(FIRST, Optional.of(SECOND), SECOND, Optional.of(FIRST)), pairs);
            assertEquals(Optional.of(SECOND), pairs.get(FIRST));
            // With or without padding, these are two names for the same bytes.
            assertThrows(IllegalArgumentException.class, () -> read(type, "pairs", "{\"AQI=\":\"\",\"AQI\":\"AwQ=\"}"));
        }
    }

    @Test
    void arraysOptionalsAndIterableElementsRetainTheirBytes() {
        for (final var type : List.of(StandardSQLTypeName.JSON, StandardSQLTypeName.STRING)) {
            assertEquals(List.of(FIRST, SECOND), read(type, "list", VALUES).list());
            assertIterableEquals(List.of(FIRST, SECOND), read(type, "sequence", VALUES).sequence());
            assertArrayEquals(new ByteBuffer[] { FIRST, SECOND }, read(type, "array", VALUES).array());
            assertEquals(List.of(Optional.of(FIRST), Optional.empty(), Optional.of(SECOND)), read(type, "wrapped", "[\"AQI=\",null,\"AwQ=\"]").wrapped());
            assertEquals(Arrays.asList(null, ByteBuffer.allocate(0)), read(type, "list", "[null,\"\"]").list());
        }
    }

    @Test
    void jsonScalarKeepsQuotesAndJsonNullDistinctFromBase64Text() {
        assertEquals(FIRST, read(StandardSQLTypeName.JSON, "data", "\"AQI=\"").data());
        assertEquals(FIRST, read(StandardSQLTypeName.STRING, "data", "AQI=").data());
        assertEquals(FIRST, read(StandardSQLTypeName.BYTES, "data", "AQI=").data());
        assertNull(read(StandardSQLTypeName.JSON, "data", "null").data());
        final ByteBuffer bytes = ByteBuffer.wrap(java.util.Base64.getDecoder().decode("null"));
        assertEquals(bytes, read(StandardSQLTypeName.JSON, "data", "\"null\"").data());
        assertEquals(bytes, read(StandardSQLTypeName.STRING, "data", "null").data());
        assertThrows(IllegalArgumentException.class, () -> read(StandardSQLTypeName.JSON, "data", "\"invalid?\""));
    }

    @Test
    void repeatedJsonScalarsHaveOneSetOfQuotesPerCell() {
        final var schema = FieldList.of(fixBqRepeatedField("wrapped", StandardSQLTypeName.JSON));
        final var values = fixBqRepeated(verifyCell("\"AQI=\""), verifyCell("null"), verifyCell("\"AwQ\\u003d\""));
        final var result = BigQueryExecutor.toEntity(schema, FieldValueList.of(List.of(values)), Binary.class);
        assertEquals(List.of(Optional.of(FIRST), Optional.empty(), Optional.of(SECOND)), result.wrapped());
    }

    public record Properties(Optional<ByteBuffer> item, Optional<List<ByteBuffer>> all, Set<ByteBuffer> unique, Binary child) {
    }

    @Test
    void jsonNullAndSqlNullHaveTheSamePropertyAndDatasetDefaults() throws Exception {
        final var schema = FieldList.of(Field.of("item", StandardSQLTypeName.JSON), Field.of("all", StandardSQLTypeName.JSON),
                Field.of("unique", StandardSQLTypeName.JSON), Field.of("child", StandardSQLTypeName.JSON));
        for (final String text : Arrays.asList(null, "null", " null ")) {
            final var cell = verifyCell(text);
            final var row = FieldValueList.of(List.of(cell, cell, cell, cell));
            final Properties expected = new Properties(Optional.empty(), Optional.empty(), null, null);
            assertEquals(expected, BigQueryExecutor.toEntity(schema, row, Properties.class));
            fixBqStubResult(schema, row);
            final var dataset = BigQueryExecutor.extractData(mockTableResult, Properties.class);
            for (final String name : List.of("item", "all", "unique", "child")) {
                assertNull(dataset.getColumn(name).getFirst(), name);
            }
        }
    }

    @Test
    void repeatedJsonNullCannotBecomeTheBase64StringNull() {
        final var schema = FieldList.of(fixBqRepeatedField("groups", StandardSQLTypeName.JSON), fixBqRepeatedField("rows", StandardSQLTypeName.JSON));
        final var groups = fixBqRepeated(verifyCell("null"), verifyCell("[\"null\"]"), verifyCell(null), verifyCell(VALUES));
        final var rows = fixBqRepeated(verifyCell("null"), verifyCell("{\"data\":\"AQI=\"}"), verifyCell(null));
        final Images result = BigQueryExecutor.toEntity(schema, FieldValueList.of(List.of(groups, rows)), Images.class);
        final ByteBuffer bytes = ByteBuffer.wrap(java.util.Base64.getDecoder().decode("null"));
        assertEquals(Arrays.asList(null, Set.of(bytes), null, Set.of(FIRST, SECOND)), result.groups());
        assertEquals(3, result.rows().size());
        assertNull(result.rows().get(0));
        assertEquals(FIRST, result.rows().get(1).data());
        assertNull(result.rows().get(2));
    }

    public record JsonFields(Map<String, Optional<List<ByteBuffer>>> groups, List<Binary> rows, List<Number> numbers, List<Integer> counts, List<String> texts,
            List<Object> raw) {
    }

    @Test
    void typedStructFieldsDecodeJsonNullBeforeRebuildingTheContainer() {
        final var fields = FieldList.of(Field.of("a", StandardSQLTypeName.JSON), Field.of("b", StandardSQLTypeName.JSON));
        final var schema = FieldList.of(Field.of("groups", StandardSQLTypeName.STRUCT, fields), Field.of("rows", StandardSQLTypeName.STRUCT, fields),
                Field.of("numbers", StandardSQLTypeName.STRUCT, fields), Field.of("counts", StandardSQLTypeName.STRUCT, fields),
                Field.of("texts", StandardSQLTypeName.STRUCT, fields), Field.of("raw", StandardSQLTypeName.STRUCT, fields));
        final var lists = fixBqRecord(verifyCell("null"), verifyCell(VALUES));
        final var beans = fixBqRecord(verifyCell("null"), verifyCell("{\"data\":\"AQI=\"}"));
        final var numbers = fixBqRecord(verifyCell(" null "), verifyCell("2"));
        final var rows = FieldValueList.of(List.of(lists, beans, numbers, numbers, numbers, numbers));
        final JsonFields actual = BigQueryExecutor.toEntity(schema, rows, JsonFields.class);
        assertEquals(Map.of("a", Optional.empty(), "b", Optional.of(List.of(FIRST, SECOND))), actual.groups());
        assertNull(actual.rows().getFirst());
        assertEquals(FIRST, actual.rows().getLast().data());
        assertEquals(Arrays.asList(null, 2), actual.numbers());
        assertEquals(Arrays.asList(null, 2), actual.counts());
        assertEquals(List.of(" null ", "2"), actual.texts());
        assertEquals(List.of(" null ", "2"), actual.raw());
    }

    @Test
    void repeatedJsonNumbersTreatNullAsMissingAndKeepTheRawTextWhenRequested() {
        final var schema = FieldList.of(fixBqRepeatedField("numbers", StandardSQLTypeName.JSON), fixBqRepeatedField("counts", StandardSQLTypeName.JSON),
                fixBqRepeatedField("texts", StandardSQLTypeName.JSON), fixBqRepeatedField("raw", StandardSQLTypeName.JSON));
        final var numbers = fixBqRepeated(verifyCell(" null "), verifyCell("2"), verifyCell(null));
        final var rows = FieldValueList.of(List.of(numbers, numbers, numbers, numbers));
        final JsonFields actual = BigQueryExecutor.toEntity(schema, rows, JsonFields.class);
        assertEquals(Arrays.asList(null, 2, null), actual.numbers());
        assertEquals(Arrays.asList(null, 2, null), actual.counts());
        assertEquals(Arrays.asList(" null ", "2", null), actual.texts());
        assertEquals(Arrays.asList(" null ", "2", null), actual.raw());
    }

    @Test
    void singleValueAndArrayRowsDecodeQuotedBinaryJsonAndKeepRawText() throws Exception {
        final var fields = FieldList.of(Field.of("data", StandardSQLTypeName.JSON));
        final var row = FieldValueList.of(List.of(verifyCell("\"AQI=\"")));
        fixBqStubResult(fields, row);
        assertEquals(FIRST, executor.queryForSingleValue(ByteBuffer.class, "SELECT data FROM t").get());
        assertArrayEquals(new ByteBuffer[] { FIRST }, BigQueryExecutor.toList(mockTableResult, ByteBuffer[].class).getFirst());
        assertEquals("\"AQI=\"", executor.queryForSingleValue(String.class, "SELECT data FROM t").get());

        // With no field metadata the input is ordinary Base64 text.
        fixBqStubResult(fields, FieldValueList.of(List.of(verifyCell("AQI="))));
        org.mockito.Mockito.doReturn(null).when(mockTableResult).getSchema();
        assertEquals(FIRST, executor.queryForSingleValue(ByteBuffer.class, "SELECT data FROM t").get());
    }

    @Test
    void repeatedJsonAcceptsDocumentTextAndSuppliedObjectsInTheSameColumn() {
        final var schema = FieldList.of(fixBqRepeatedField("rows", StandardSQLTypeName.JSON));
        final var record = Map.of("data", "AQI=", "unique", List.of("AQI=", "AwQ="));
        final var text = verifyCell("{\"data\":\"AQI=\",\"unique\":" + VALUES + "}");
        final var ready = new Binary(FIRST, null, null, null, Set.of(FIRST, SECOND), null, null);
        final var mixed = List.of(text, record, FieldValue.of(FieldValue.Attribute.PRIMITIVE, record), ready);
        final var values = FieldValue.of(FieldValue.Attribute.REPEATED, mixed);
        final Images result = BigQueryExecutor.toEntity(schema, FieldValueList.of(List.of(values)), Images.class);
        assertEquals(mixed.size(), result.rows().size());
        for (final var row : result.rows()) {
            assertEquals(FIRST, row.data());
            assertEquals(Set.of(FIRST, SECOND), row.unique());
        }
        assertEquals(0, ready.data().position());
    }

    @Test
    void suppliedJsonMapsPreserveReadyBuffersAndConvertNestedTextWithoutMutatingTheInput() {
        final ByteBuffer content = ByteBuffer.wrap(new byte[] { 99, 1, 2 }).asReadOnlyBuffer().position(1);
        final var pairs = Map.of("AwQ=", content, "AQI=", "AwQ=");
        final var object = Map.of("data", content, "unique", List.of(content, "AwQ="), "pairs", pairs);
        final var schema = FieldList.of(Field.of("child", StandardSQLTypeName.JSON), fixBqRepeatedField("rows", StandardSQLTypeName.JSON));
        final var primitive = FieldValue.of(FieldValue.Attribute.PRIMITIVE, object);
        final var repeated = FieldValue.of(FieldValue.Attribute.REPEATED, List.of(object, primitive));
        final Images value = BigQueryExecutor.toEntity(schema, FieldValueList.of(List.of(primitive, repeated)), Images.class);
        for (final var row : List.of(value.child().orElseThrow(), value.rows().getFirst(), value.rows().getLast())) {
            assertSame(content, row.data());
            assertEquals(Set.of(FIRST, SECOND), row.unique());
            assertEquals(Map.of(FIRST, Optional.of(SECOND), SECOND, Optional.of(FIRST)), row.pairs());
        }
        assertEquals(1, content.position());
        assertEquals("AwQ=", pairs.get("AQI="));
        assertSame(content, pairs.get("AwQ="));
    }

    @Test
    void suppliedJsonMapKeysCollideOnlyAfterConversion() {
        final var schema = FieldList.of(Field.of("data", StandardSQLTypeName.JSON));
        final var map = Map.of("AQI=", "AwQ=", SECOND, FIRST);
        final var row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, map)));
        assertEquals(Map.of(FIRST, SECOND, SECOND, FIRST), BigQueryExecutor.toEntity(schema, row, Indexed.class).data());
        final var collision = FieldValue.of(FieldValue.Attribute.PRIMITIVE, Map.of("AQI=", "AwQ=", FIRST, FIRST));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, FieldValueList.of(List.of(collision)), Indexed.class));
    }

    public record Linked(@Column(name = "payload") ByteBuffer data, @JsonXmlField(numberFormat = "0%") Number rate,
            @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY) ByteBuffer ignored, Linked next) {
    }

    public record Chain(Linked value) {
    }

    private static FieldValueList document(final Object value) {
        return FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, value)));
    }

    @Test
    void suppliedJsonObjectsUseTheDocumentAliasesVisibilityAndFormats() throws Exception {
        final var fields = FieldList.of(Field.of("value", StandardSQLTypeName.JSON));
        final var source = Map.of("payload", "AQI=", "rate", "50%", "ignored", "?", "other", "unknown", "next", Map.of("payload", "AwQ="));
        final var text = "{\"payload\":\"AQI=\",\"rate\":\"50%\",\"ignored\":\"?\",\"other\":\"unknown\",\"next\":{\"payload\":\"AwQ=\"}}";
        final var expected = new Linked(FIRST, 0.5d, null, new Linked(SECOND, null, null, null));
        for (final var row : List.of(document(source), document(text))) {
            assertEquals(expected, BigQueryExecutor.toEntity(fields, row, Chain.class).value());
            fixBqStubResult(fields, row);
            assertEquals(expected, executor.queryForSingleValue(Linked.class, "SELECT value FROM t").get());
        }
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, document(Map.of(1, "value")), Chain.class));
    }

    @Test
    void suppliedJsonObjectsRejectCyclesEvenThroughAnSdkCell() {
        final var fields = FieldList.of(Field.of("value", StandardSQLTypeName.JSON));
        final Map<String, Object> source = new LinkedHashMap<>();
        source.put("next", source);
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, document(source), Chain.class));
        source.put("next", FieldValue.of(FieldValue.Attribute.PRIMITIVE, source));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, document(source), Chain.class));
    }

    public record Branch(Linked left, Linked right) {
    }

    public record Tree(Branch value) {
    }

    @Test
    void twoSiblingsMayShareTheSameSuppliedObject() {
        final var fields = FieldList.of(Field.of("value", StandardSQLTypeName.JSON));
        final var child = Map.of("payload", "AQI=");
        final var children = Map.of("left", child, "right", FieldValue.of(FieldValue.Attribute.PRIMITIVE, child));
        final var expected = new Linked(FIRST, null, null, null);
        assertEquals(new Tree(new Branch(expected, expected)), BigQueryExecutor.toEntity(fields, document(children), Tree.class));
    }

    public record Indexed(Map<ByteBuffer, ByteBuffer> data) {
    }

    @Test
    void structKeysAndValuesAreReadableBeforeInsertion() {
        final var fields = FieldList.of(Field.of("AQI=", StandardSQLTypeName.BYTES), Field.of("AwQ=", StandardSQLTypeName.BYTES));
        final var schema = FieldList.of(Field.of("data", StandardSQLTypeName.STRUCT, fields));
        final var record = FieldValueList.of(List.of(verifyCell("AwQ="), verifyCell("AQI=")));
        final var cells = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.RECORD, record)));
        final Map<ByteBuffer, ByteBuffer> expected = Map.of(FIRST, SECOND, SECOND, FIRST);
        assertEquals(expected, BigQueryExecutor.toEntity(schema, cells, Indexed.class).data());
    }

    @Test
    void nestedBeansAndRepeatedJsonUseTheSameBufferReader() throws Exception {
        final String decimal = "1.00000000000000000001";
        final String bean = "{\"data\":\"AQI=\",\"unique\":" + VALUES + ",\"pairs\":" + PAIRS + "}";
        final var schema = FieldList.of(Field.of("child", StandardSQLTypeName.JSON), Field.of("rows", StandardSQLTypeName.JSON),
                fixBqRepeatedField("groups", StandardSQLTypeName.JSON), Field.of("cost", StandardSQLTypeName.NUMERIC));
        final var cells = FieldValueList.of(List.of(verifyCell(bean), verifyCell("[" + bean + "]"), fixBqRepeated(verifyCell(VALUES)), verifyCell(decimal)));
        final Images row = BigQueryExecutor.toEntity(schema, cells, Images.class);
        for (final var binary : List.of(row.child().orElseThrow(), row.rows().getFirst())) {
            assertEquals(FIRST, binary.data());
            assertEquals(Set.of(FIRST, SECOND), binary.unique());
            assertEquals(Optional.of(FIRST), binary.pairs().get(SECOND));
        }
        assertEquals(List.of(Set.of(FIRST, SECOND)), row.groups());
        assertEquals(new BigDecimal(decimal), row.cost());
        fixBqStubResult(schema, cells);
        assertEquals(row, BigQueryExecutor.toList(mockTableResult, Images.class).getFirst());
        fixBqStubResult(schema, cells);
        assertEquals(List.of(row.child()), BigQueryExecutor.extractData(mockTableResult, Images.class).getColumn("child"));
    }
}
