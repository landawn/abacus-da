package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.JsonXmlField;

class BigQueryEntityMapTest extends BigQueryExecutorTestSupport {
    private static final FieldList TEXT = fixBq2ValueFields(StandardSQLTypeName.STRING);
    private static final FieldList DETAILS = FieldList.of(fixBq2Struct("value", FieldList.of(Field.of("key", StandardSQLTypeName.STRING))));
    private static final long EXACT = 9_007_199_254_740_993L;

    private static final String CODEC = "JSON<com.landawn.abacus.da.gcp.BigQueryEntityMapTest$Counts>";

    @Entity
    public static class Counts extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    @Entity
    public static class Groups extends LinkedHashMap<String, Counts> {
        private static final long serialVersionUID = 1L;
    }

    @Entity
    public static class Attributes extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    public record Totals(@JsonXmlField(type = CODEC) Counts value) {
    }

    public record Grouped(@JsonXmlField(type = "JSON<com.landawn.abacus.da.gcp.BigQueryEntityMapTest$Groups>") Groups value) {
    }

    public record Wrapped(@JsonXmlField(type = "java.util.Optional<" + CODEC + ">") Optional<Counts> value) {
    }

    public record Nested(@JsonXmlField(type = "java.util.Optional<" + CODEC + ">[]") Optional<Counts>[] value) {
    }

    public record Untyped(@JsonXmlField(type = "JSON<com.landawn.abacus.da.gcp.BigQueryEntityMapTest$Attributes>") Attributes value) {
    }

    public record NestedWrapped(Optional<Optional<Object>>[] value) {
    }

    @Test
    void aSingleFieldStructRetainsBothOptionalLayersAroundItsValue() {
        final FieldList fields = FieldList.of(fixBq2Struct("value", DETAILS));
        final var inner = fixBqRecord(verifyCell("abc"));
        final var actual = BigQueryExecutor.toEntity(fields, row(fixBqRecord(inner)), NestedWrapped.class);
        assertEquals(Optional.of(Optional.of("abc")), actual.value()[0]);
    }

    private static FieldValueList row(final FieldValue cell) {
        return FieldValueList.of(List.of(cell));
    }

    @Test
    void annotatedMapsReadJsonEntriesInOrderWithTheirDeclaredValueTypes() {
        final var data = row(verifyCell("  {\"b\":{\"a\":9007199254740993},\"missing\":null,\"a\":{}}  "));
        final Groups groups = BigQueryExecutor.toEntity(TEXT, data, Grouped.class).value();
        assertEquals(List.of("b", "missing", "a"), List.copyOf(groups.keySet()));
        assertEquals(EXACT, groups.get("b").get("a"));
        assertNull(groups.get("missing"));
        assertEquals(Map.of(), groups.get("a"));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TEXT, row(verifyCell("[1]")), Grouped.class));
    }

    @Test
    void annotatedMapsDistinguishMissingValuesFromEmptyObjects() {
        for (final String text : List.of("  ", " null ")) {
            assertNull(BigQueryExecutor.toEntity(TEXT, row(verifyCell(text)), Totals.class).value());
            assertEquals(Optional.empty(), BigQueryExecutor.toEntity(TEXT, row(verifyCell(text)), Wrapped.class).value());
        }
        assertEquals(Optional.of(Map.of()), BigQueryExecutor.toEntity(TEXT, row(verifyCell("{}")), Wrapped.class).value());
        assertEquals(Map.of("n", EXACT), BigQueryExecutor.toEntity(TEXT, row(verifyCell("{\"n\":9007199254740993}")), Totals.class).value());
    }

    @Test
    void wrappedEntriesAndUntypedMapsReadStructValues() {
        final var cell = row(fixBqRecord(verifyCell("{\"n\":7}")));
        assertEquals(Optional.of(Map.of("n", 7L)), BigQueryExecutor.toEntity(DETAILS, cell, Nested.class).value()[0]);
        assertEquals(Optional.empty(), BigQueryExecutor.toEntity(DETAILS, row(fixBqRecord(verifyCell("null"))), Nested.class).value()[0]);
        assertEquals(Map.of("key", "{\"n\":7}"), BigQueryExecutor.toEntity(DETAILS, cell, Untyped.class).value());
    }

    public record OnlyKey(String key) {
    }

    public record Selected(List<OnlyKey> value) {
    }

    public record Structs(List<List<String>> value) {
    }

    public record Iterables(List<Iterable<String>> value) {
    }

    @Test
    void encodedRowsCanSkipUnmappedFieldsAndKeepTheRemainingPositions() {
        final var fields = FieldList
                .of(verifyRepeatedStruct("value", FieldList.of(Field.of("other", StandardSQLTypeName.STRING), Field.of("key", StandardSQLTypeName.STRING))));
        final var encoded = row(fixBqRepeated(verifyCell("{\"key\":\"first\"}"), verifyCell("{\"key\":\"second\"}")));
        assertEquals(List.of(new OnlyKey("first"), new OnlyKey("second")), BigQueryExecutor.toEntity(fields, encoded, Selected.class).value());
        final var positions = row(FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList("[\"a\",\"b\"]", new int[] { 1, 2 })));
        assertEquals(List.of(List.of("a", "b"), List.of("1", "2")), BigQueryExecutor.toEntity(fields, positions, Structs.class).value());
        final var nativeRow = row(fixBqRepeated(fixBqRecord(verifyCell("one"), verifyCell("two"))));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, nativeRow, Iterables.class));
    }
}
