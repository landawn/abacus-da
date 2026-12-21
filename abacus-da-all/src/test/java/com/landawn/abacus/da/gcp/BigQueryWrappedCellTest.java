package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.AbstractCollection;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArraySet;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.N;

class BigQueryWrappedCellTest extends BigQueryExecutorTestSupport {
    private static final Field COUNT = Field.of("n", StandardSQLTypeName.INT64);
    private static final Field EVENT = Field.of("event", StandardSQLTypeName.TIMESTAMP);
    private static final Instant WHEN = Instant.ofEpochSecond(1, 1000);

    public record Formatted(@JsonXmlField(numberFormat = "#,##0.00") Number n, Optional<Instant> event) {
    }

    public record Dates(List<Optional<Instant>> event) {
    }

    public record Wrapped(Optional<Optional<Long>> n) {
    }

    public record Counts(Optional<List<Long>> n) {
    }

    private static FieldValue cell(final Object value) {
        return FieldValue.of(FieldValue.Attribute.PRIMITIVE, value);
    }

    private static FieldValueList row(final FieldValue... cells) {
        return FieldValueList.of(List.of(cells));
    }

    @Test
    void manualWrappersPreserveThePropertyFormatAndClientTimestampUnits() throws Exception {
        final var schema = FieldList.of(COUNT, EVENT);
        final var micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of("1000001"), true);
        final var expected = new Formatted(1234L, Optional.of(WHEN));
        for (final var event : List.of(micros, cell(Holder.of(micros)), cell(Optional.of("1.000001")))) {
            final var input = row(cell(Holder.of("1,234.00")), event);
            assertEquals(expected, BigQueryExecutor.toEntity(schema, input, Formatted.class));
            fixBqStubResult(schema, input);
            assertEquals(List.of(expected.event()), BigQueryExecutor.extractData(mockTableResult, Formatted.class).getColumn("event"));
        }
    }

    @Test
    void typedFieldsKeepTheInnermostClientCellsUnits() {
        final var micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, Holder.of("1000001"), true);
        final var input = row(fixBqRecord(micros, cell(Optional.of(micros))));
        final var structure = FieldList.of(Field.of("event", StandardSQLTypeName.STRUCT, EVENT, Field.of("other", StandardSQLTypeName.TIMESTAMP)));
        final var expected = new Dates(List.of(Optional.of(WHEN), Optional.of(WHEN)));
        assertEquals(expected, BigQueryExecutor.toEntity(structure, input, Dates.class));

        final var repeated = FieldList.of(fixBqRepeatedField("event", StandardSQLTypeName.TIMESTAMP));
        assertEquals(expected, BigQueryExecutor.toEntity(repeated, row(fixBqRepeated(micros, cell(Holder.of(micros)))), Dates.class));
    }

    @Test
    void wrappingAnAlreadyDecodedContainerOrAnEmptyInnerOptionalKeepsItsMeaning() {
        final var count = FieldList.of(COUNT);
        assertEquals(new Wrapped(Optional.empty()), BigQueryExecutor.toEntity(count, row(cell(Optional.empty())), Wrapped.class));
        final var empty = new Wrapped(Optional.of(Optional.empty()));
        assertEquals(empty, BigQueryExecutor.toEntity(count, row(cell(empty.n())), Wrapped.class));

        final var schema = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64));
        final var compatible = Optional.of(List.of(7L, 11L));
        assertSame(compatible, BigQueryExecutor.toEntity(schema, row(cell(compatible)), Counts.class).n());
        final var strings = cell(Optional.of(List.of("7", "11")));
        assertEquals(compatible, BigQueryExecutor.toEntity(schema, row(strings), Counts.class).n());
    }

    @Test
    void aCellAndItsMutableHolderCannotReferBackToEachOther() {
        final Holder<Object> holder = Holder.of(null);
        final FieldValue value = cell(holder);
        holder.setValue(value);
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(FieldList.of(COUNT), row(value), Wrapped.class));
    }

    public record Row(List<Long> n) {
    }

    public record ByteRow(byte[] n) {
    }

    public record ArraysOfInts(List<int[]> n) {
    }

    public record Maps(List<Map<String, Long>> n) {
    }

    @Test
    void wrappedCellCyclesAreRejectedBeforeSerializingNestedOrRepeatedValues() {
        final var schema = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64));
        final var structure = FieldList.of(Field.of("n", StandardSQLTypeName.STRUCT, COUNT));
        final var nested = FieldList.of(verifyRepeatedStruct("n", FieldList.of(COUNT)));
        final Holder<Object> holder = Holder.of(null);
        final FieldValue value = cell(holder);
        for (final var loop : List.of(value, cell(Holder.of(value)), cell(value))) {
            holder.setValue(loop);
            final var repeated = row(fixBqRepeated(value));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, repeated, Row.class));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, repeated, ByteRow.class));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(structure, row(fixBqRecord(value)), Row.class));
            final var map = row(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(Map.of("n", value))));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(nested, map, Maps.class));
            final var members = row(fixBqRepeated(fixBqRecord(value)));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(nested, members, ArraysOfInts.class));
        }
    }

    @Test
    void byteArraysReflectTheIteratedValuesWhenACollectionChangesSize() {
        final var fields = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64));
        for (final int originalSize : List.of(0, 1, 2, 3, 4)) {
            // Simulate a concurrent update at iterator creation without racing a real writer.
            final var changing = new AbstractCollection<Integer>() {
                private int currentSize = originalSize;

                @Override
                public int size() {
                    return currentSize;
                }

                @Override
                public Iterator<Integer> iterator() {
                    currentSize = 2;
                    return List.of(-128, 127).iterator();
                }
            };

            final var input = row(cell(changing));
            assertArrayEquals(new byte[] { -128, 127 }, BigQueryExecutor.toEntity(fields, input, ByteRow.class).n());
        }
    }

    public record Words(List<String> n) {
    }

    @Test
    void aTextColumnChecksForWrapperCyclesBeforeCallingTheStringCodec() {
        final var word = Field.of("n", StandardSQLTypeName.STRING);
        final var repeated = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.STRING));
        final var record = FieldList.of(Field.of("n", StandardSQLTypeName.STRUCT, word));
        final Holder<Object> holder = Holder.of(null);
        final var loop = cell(holder);
        holder.setValue(loop);

        final var cyclic = row(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(holder)));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(repeated, cyclic, Words.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(record, row(fixBqRecord(loop)), Words.class));

        final var words = row(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(Holder.of(cell("alpha")), Optional.of("beta"))));
        assertEquals(new Words(List.of("alpha", "beta")), BigQueryExecutor.toEntity(repeated, words, Words.class));
    }

    @Test
    void aWrapperAroundATimestampCellKeepsTheCellsUnitsForAnUnwrappedTarget() {
        final var repeated = FieldList.of(fixBqRepeatedField("event", StandardSQLTypeName.TIMESTAMP));
        final var micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1000001", true);
        final var input = row(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(Holder.of(micros), Optional.of(micros))));
        assertEquals(List.of(WHEN, WHEN), BigQueryExecutor.toEntity(repeated, input, Events.class).event());
    }

    public record Events(List<Instant> event) {
    }

    public record Encoded(ByteBuffer data, Instant event, Number detail) {
    }

    public record EncodedRows(List<Encoded> rows) {
    }

    @Test
    void encodedBeansKeepReadableBuffersAndJsonEpochUnitsBesideTypedCells() {
        final var fields = FieldList.of(Field.of("data", StandardSQLTypeName.STRING), EVENT, Field.of("detail", StandardSQLTypeName.JSON));
        final var schema = FieldList.of(verifyRepeatedStruct("rows", fields));
        // A number in an encoded document is an epoch in milliseconds. A native
        // timestamp cell below declares microseconds in the client's metadata.
        final var micros = FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1000", true);
        final var sdk = fixBqRecord(cell("AQI="), micros, cell("1.5"));
        final String json = "{\"data\":\"AQI=\",\"event\":1,\"detail\":1.5}";
        final var input = row(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(json, sdk)));
        final var values = BigQueryExecutor.toEntity(schema, input, EncodedRows.class).rows();
        final var expected = new Encoded(ByteBuffer.wrap(new byte[] { 1, 2 }), Instant.ofEpochMilli(1), 1.5);
        assertEquals(List.of(expected, expected), values);
    }

    public record Child(Long n) {
    }

    public record ChildValue(Optional<Child> n) {
    }

    public record NumberMap(Optional<Map<String, Long>> n) {
    }

    @Test
    void aMapInAManualCellMustMatchTheDeclaredContentOfTheWrapper() {
        final var record = FieldList.of(Field.of("n", StandardSQLTypeName.STRUCT, COUNT));
        final var json = FieldList.of(Field.of("n", StandardSQLTypeName.JSON));
        final var values = Map.of("n", "7");
        for (final var schema : List.of(record, json)) {
            for (final Object source : List.of(values, Optional.of(values), Holder.of(values), Optional.of(Holder.of(values)))) {
                final var input = row(cell(source));
                assertEquals(new ChildValue(Optional.of(new Child(7L))), BigQueryExecutor.toEntity(schema, input, ChildValue.class));
                assertEquals(new NumberMap(Optional.of(Map.of("n", 7L))), BigQueryExecutor.toEntity(schema, input, NumberMap.class));
            }
        }
        final var invalid = row(cell(Optional.of(Map.of("n", 7.5))));
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(record, invalid, ChildValue.class));
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(record, invalid, NumberMap.class));
    }

    public record OptionalNumbers(List<Optional<Long>> n) {
    }

    public record OptionalChildren(List<Optional<Child>> n) {
    }

    @Test
    void aWrapperAroundAllItemsDoesNotMakeTheListASingleElement() {
        final var counts = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64));
        final var rows = FieldList.of(verifyRepeatedStruct("n", FieldList.of(COUNT)));
        final var numbers = List.of(Optional.of(7L), Optional.of(11L));
        final var children = List.of(Optional.of(new Child(7L)), Optional.of(new Child(11L)));
        for (final Object values : List.of(List.of("7", "11"), new String[] { "7", "11" }, List.of(verifyCell("7"), Holder.of("11")))) {
            assertEquals(numbers, BigQueryExecutor.toEntity(counts, row(cell(Optional.of(values))), OptionalNumbers.class).n());
        }
        for (final Object values : List.of(List.of(Map.of("n", "7"), Map.of("n", "11")), List.of(fixBqRecord(verifyCell("7")), Map.of("n", "11")))) {
            assertEquals(children, BigQueryExecutor.toEntity(rows, row(cell(Optional.of(values))), OptionalChildren.class).n());
        }
    }

    public record NamedText(Map<String, String> n) {
    }

    public record RowsOfText(List<Map<String, String>> n) {
    }

    @Test
    void aStructuredFieldRetainsItsRowShapeWhenAClientCellIsWrapped() {
        final var child = Field.of("n", StandardSQLTypeName.STRUCT, Field.of("x", StandardSQLTypeName.STRING), Field.of("y", StandardSQLTypeName.STRING));
        final var single = FieldList.of(Field.of("n", StandardSQLTypeName.STRUCT, child));
        final var rows = FieldList.of(verifyRepeatedStruct("n", FieldList.of(child)));
        final var record = fixBqRecord(verifyCell("elm"), verifyCell("oak"));
        final var expected = BigQueryExecutor.toEntity(single, row(fixBqRecord(record)), NamedText.class);
        final var positional = BigQueryExecutor.toEntity(single, row(fixBqRecord(record)), Words.class);
        assertEquals(Map.of("x", "elm", "y", "oak"), N.fromJson(expected.n().get("n"), Map.class));
        assertEquals(List.of("elm", "oak"), N.fromJson(positional.n().getFirst(), List.class));

        for (final var wrapped : List.of(cell(record), cell(Optional.of(record)), cell(Holder.of(record)))) {
            assertEquals(expected, BigQueryExecutor.toEntity(single, row(fixBqRecord(wrapped)), NamedText.class));
            assertEquals(positional, BigQueryExecutor.toEntity(single, row(fixBqRecord(wrapped)), Words.class));
            final var batch = row(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(fixBqRecord(wrapped), Map.of("n", wrapped))));
            assertEquals(List.of(expected.n(), expected.n()), BigQueryExecutor.toEntity(rows, batch, RowsOfText.class).n());
        }
    }

    @Test
    void encodedStructMapsUseTheDeclaredTypeEvenWhenNoFieldNeedsASpecialCodec() {
        final var encoded = row(verifyCell("{\"n\":\"007\"}"));
        final var string = FieldList.of(Field.of("n", StandardSQLTypeName.STRUCT, Field.of("n", StandardSQLTypeName.STRING)));
        final var integer = FieldList.of(Field.of("n", StandardSQLTypeName.STRUCT, COUNT));
        for (final var schema : List.of(string, integer)) {
            assertEquals(Map.of("n", "007"), BigQueryExecutor.toEntity(schema, encoded, NamedText.class).n());
            assertEquals(Optional.of(Map.of("n", 7L)), BigQueryExecutor.toEntity(schema, encoded, NumberMap.class).n());
        }
    }

    public record OpaqueOptionals(List<Optional<Object>> n) {
    }

    public record OpaqueHolders(List<Holder<Object>> n) {
    }

    public record Children(List<Child> n) {
    }

    public record Pairs(List<List<Long>> n) {
    }

    @Test
    void structuredTextRejectsRepeatedCellCyclesButAllowsSharedValues() {
        final Field tags = Field.newBuilder("tags", StandardSQLTypeName.STRING).setMode(Field.Mode.REPEATED).build();
        final FieldList fields = FieldList.of(Field.of("n", StandardSQLTypeName.STRUCT, tags));
        final List<FieldValue> elements = new ArrayList<>();
        final FieldValue repeated = FieldValue.of(FieldValue.Attribute.REPEATED, elements);
        final FieldValueList input = row(FieldValue.of(FieldValue.Attribute.RECORD, row(repeated)));
        final FieldValue shared = cell("one");
        elements.add(shared);
        elements.add(shared);
        final String json = N.toJson(List.of("one", "one"));
        assertEquals(Map.of("tags", json), BigQueryExecutor.toEntity(fields, input, NamedText.class).n());
        assertEquals(List.of(json), BigQueryExecutor.toEntity(fields, input, Words.class).n());

        elements.add(repeated);
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, input, NamedText.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, input, Words.class));
    }

    @Test
    void cyclesInsideClientRecordsFailBeforeTheUntypedJsonFallback() {
        final var holder = Holder.<Object> of(null);
        final var loop = cell(holder);
        holder.setValue(loop);
        final var ints = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64));
        final var structs = FieldList.of(verifyRepeatedStruct("n", FieldList.of(COUNT)));
        for (final var type : List.of(OpaqueOptionals.class, OpaqueHolders.class)) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(ints, row(fixBqRepeated(loop)), type));
        }
        for (final var type : List.of(OpaqueOptionals.class, OpaqueHolders.class, Words.class, Row.class)) {
            final var input = row(fixBqRepeated(fixBqRecord(loop)));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(structs, input, type));
        }
    }

    @Test
    void aWrappedClientCellCannotReferToTheListThatSuppliesItsOwnFields() {
        final var items = new ArrayList<Object>();
        final var container = FieldValue.of(FieldValue.Attribute.REPEATED, items);
        items.add(cell(Optional.of(container)));
        final var fields = FieldList.of(verifyRepeatedStruct("n", FieldList.of(COUNT)));
        for (final var type : List.of(Children.class, OptionalChildren.class, Pairs.class, OpaqueOptionals.class)) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, row(container), type));
        }

        // Sharing between siblings is safe. Only the current path defines a cycle.
        final var shared = fixBqRecord(verifyCell("7"));
        final var pair = row(fixBqRepeated(shared, shared));
        assertEquals(List.of(List.of(7L), List.of(7L)), BigQueryExecutor.toEntity(fields, pair, Pairs.class).n());
    }

    public record Text(String n) {
    }

    public record Strings(String[] n) {
    }

    public record RawValues(Object[] n) {
    }

    public static final class MutableText {
        public String n;
    }

    private static FieldValue cyclicArrayCell() {
        final Object[] items = new Object[1];
        final FieldValue nested = cell(items);
        // Formatting Optional calls FieldValue.toString(), which formats the same array again.
        items[0] = Optional.of(nested);
        return nested;
    }

    @Test
    void repeatedArrayCyclesFailBeforeConstructorAndSetterConversions() {
        final var fields = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.STRING));
        final var input = row(fixBqRepeated(cyclicArrayCell()));
        for (final var target : List.of(Text.class, Strings.class, MutableText.class)) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, input, target), target.getName());
        }
    }

    @Test
    void structuredCellsCheckArrayCyclesBeforeConvertingNestedTextOrNumbers() {
        final var fields = FieldList.of(verifyRepeatedStruct("n", FieldList.of(COUNT)));
        final var input = row(fixBqRepeated(fixBqRecord(cyclicArrayCell())));
        for (final var target : List.of(RowsOfText.class, Maps.class, Pairs.class)) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, input, target), target.getName());
        }
    }

    @Test
    void scalarArrayAndDatasetReadsRejectRecursiveInputBeforeFormattingIt() throws Exception {
        final var schema = FieldList.of(Field.of("n", StandardSQLTypeName.STRING));
        final var input = row(cyclicArrayCell());
        fixBqStubResult(schema, input);
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, String.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, String[].class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.extractData(mockTableResult, Text.class));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(String.class, "SELECT n FROM t"));

        final var repeated = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.STRING));
        fixBqStubResult(repeated, row(fixBqRepeated(cyclicArrayCell())));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(String[].class, "SELECT n FROM t"));
    }

    @Test
    void untypedArrayMembersRemainOpaqueAndSharedValuesCanBeReadTwice() throws Exception {
        final var fields = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.STRING));
        final var nested = cyclicArrayCell();
        final var input = row(fixBqRepeated(nested, nested));
        final Object[] values = BigQueryExecutor.toEntity(fields, input, RawValues.class).n();
        assertEquals(2, values.length);
        assertSame(nested.getValue(), values[0]);
        assertSame(nested.getValue(), values[1]);
        fixBqStubResult(fields, input);
        final Object[] scalar = executor.queryForSingleValue(Object[].class, "SELECT n FROM t").get();
        assertEquals(2, scalar.length);
        assertSame(nested.getValue(), scalar[0]);
        assertSame(nested.getValue(), scalar[1]);
    }

    public record RawList(List<Object> n) {
    }

    public record RawArrayList(ArrayList<Object> n) {
    }

    public record RawLinkedList(LinkedList<Object> n) {
    }

    public record TypedArrayList(ArrayList<Optional<Long>> n) {
    }

    @Test
    void aSingleMapInAnUntypedListOrArrayRetainsItsOriginalReferences() throws Exception {
        final var fields = FieldList.of(Field.of("n", StandardSQLTypeName.JSON));
        final var map = Map.of("value", cyclicArrayCell());
        final var input = row(cell(map));
        final var list = BigQueryExecutor.toEntity(fields, input, RawList.class).n();
        final Object[] array = BigQueryExecutor.toEntity(fields, input, RawValues.class).n();
        assertEquals(1, list.size());
        assertEquals(1, array.length);
        assertSame(map, list.getFirst());
        assertSame(map, array[0]);
        assertSame(map, BigQueryExecutor.toEntity(fields, input, RawArrayList.class).n().getFirst());
        assertSame(map, BigQueryExecutor.toEntity(fields, input, RawLinkedList.class).n().getFirst());
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, input, TypedArrayList.class));
        fixBqStubResult(fields, input);
        final Object[] single = executor.queryForSingleValue(Object[].class, "SELECT n FROM t").get();
        assertEquals(1, single.length);
        assertSame(map, single[0]);
    }

    @Test
    void arraysInScalarCellsDecodeEachWrappedMemberBeforeAssignment() throws Exception {
        final var first = Optional.of(verifyCell("71"));
        final var values = new Object[] { first, Optional.empty(), cell("33"), null };
        final var expected = List.of(Optional.of(71L), Optional.empty(), Optional.of(33L), Optional.empty());

        for (final var sqlType : List.of(StandardSQLTypeName.STRING, StandardSQLTypeName.JSON, StandardSQLTypeName.INT64)) {
            final var schema = FieldList.of(Field.of("n", sqlType));
            final var input = row(cell(values));
            assertEquals(expected, BigQueryExecutor.toEntity(schema, input, OptionalNumbers.class).n());
            assertSame(first, values[0]);
            fixBqStubResult(schema, input);
            assertEquals(List.of(expected), BigQueryExecutor.extractData(mockTableResult, OptionalNumbers.class).getColumn("n"));
            final var invalid = row(cell(new Object[] { Optional.of(cell("invalid")) }));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, invalid, OptionalNumbers.class));
        }
    }

    @Test
    void aTypedIterableInAScalarCellIsOnlyConsumedOnce() {
        final var fields = FieldList.of(Field.of("n", StandardSQLTypeName.STRING));
        final var members = List.<Object> of(Holder.of(verifyCell("11")), Optional.of(verifyCell("12")));
        final var once = new Iterable<Object>() {
            private boolean opened;

            @Override
            public Iterator<Object> iterator() {
                if (opened) {
                    throw new AssertionError("Second iterator");
                }
                opened = true;
                return members.iterator();
            }
        };
        final var result = BigQueryExecutor.toEntity(fields, row(cell(once)), OptionalNumbers.class);
        assertEquals(List.of(Optional.of(11L), Optional.of(12L)), result.n());
    }

    public record RawSet(Set<Object> n) {
    }

    public record MapSet(Set<Map<String, Object>> n) {
    }

    public record TwoWay(BiMap<String, Object> n) {
    }

    public record NativeKeys(Map<Object, Object> n) {
    }

    public record CopiedKeys(LinkedHashMap<Object, Object> n) {
    }

    private static List<Object> cyclicList() {
        final List<Object> loop = new ArrayList<>();
        loop.add(Optional.of(loop));
        return loop;
    }

    @Test
    void setMembersCannotReenterTheirOwnHashCode() {
        final var fields = FieldList.of(Field.of("n", StandardSQLTypeName.JSON));
        final var loop = cyclicList();
        final var scalar = row(cell(new Object[] { loop }));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, scalar, RawSet.class));
        assertSame(loop, BigQueryExecutor.toEntity(fields, scalar, RawList.class).n().getFirst());

        final var repeated = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.JSON));
        final var input = row(fixBqRepeated(cell(Map.of("value", loop))));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(repeated, input, MapSet.class));

        // Acyclic shared values still use normal Set equality and deduplication.
        final var child = List.of(1L, 2L);
        final var shared = Map.of("a", child, "b", child);
        final var pair = row(fixBqRepeated(cell(shared), cell(shared)));
        assertEquals(Set.of(shared), BigQueryExecutor.toEntity(repeated, pair, MapSet.class).n());
    }

    @Test
    void mapConversionChecksNativeKeysAndBothDirectionsOfABidirectionalMap() {
        final var fields = FieldList.of(Field.of("n", StandardSQLTypeName.JSON));
        final var loop = cyclicList();
        final var ordinary = row(cell(Map.of("value", loop)));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, ordinary, TwoWay.class));
        assertSame(loop, BigQueryExecutor.toEntity(fields, ordinary, NativeKeys.class).n().get("value"));

        // IdentityHashMap permits a key with no usable structural hash.
        final var keys = new IdentityHashMap<Object, Object>();
        keys.put(loop, "value");
        final var supplied = row(cell(keys));
        assertSame(keys, BigQueryExecutor.toEntity(fields, supplied, NativeKeys.class).n());
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, supplied, CopiedKeys.class));
        final var valid = row(cell(Map.of("value", List.of(11L))));
        assertEquals("value", BigQueryExecutor.toEntity(fields, valid, TwoWay.class).n().inverse().get(List.of(11L)));
    }

    @Test
    void rowCollectionsOnlyInspectRawValuesWhenNeededForKeyLookups() throws Exception {
        final var fields = FieldList.of(Field.of("n", StandardSQLTypeName.JSON));
        final var map = Map.of("value", cyclicList());
        fixBqStubResult(fields, row(cell(map)));
        for (final var target : List.of(Set.class, BiMap.class, ImmutableBiMap.class)) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, target), target.getName());
        }
        assertSame(map, BigQueryExecutor.toList(mockTableResult, List.class).getFirst().getFirst());
        assertSame(map, BigQueryExecutor.toList(mockTableResult, Map.class).getFirst().get("n"));
    }

    @Test
    void hashingByIdentityLeavesTheContentsOfArraysAndIdentityMapsUntouched() throws Exception {
        final var fields = FieldList.of(Field.of("n", StandardSQLTypeName.JSON));
        final var loop = cyclicList();
        final var array = new Object[] { loop };
        final var keys = new IdentityHashMap<Object, Object>();
        keys.put(loop, loop);

        for (final var value : List.of(array, keys)) {
            final var input = row(cell(value));
            fixBqStubResult(fields, input);
            assertSame(value, BigQueryExecutor.toList(mockTableResult, Set.class).getFirst().iterator().next());
            assertSame(value, BigQueryExecutor.toList(mockTableResult, BiMap.class).getFirst().get("n"));
            // Formatting either value would have to visit the recursive list.
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, input, Text.class));
        }
    }

    public record CopyOnWriteMaps(CopyOnWriteArraySet<Map<String, Object>> n) {
    }

    @Test
    void aCopyOnWriteSetChecksForCyclesBeforeComparingStagedMembers() throws Exception {
        final var fields = FieldList.of(Field.of("n", StandardSQLTypeName.JSON), Field.of("other", StandardSQLTypeName.JSON));
        // Two equal-looking lists can recurse into one another during duplicate detection.
        final var left = cell(Map.of("child", cyclicList()));
        final var right = cell(Map.of("child", cyclicList()));
        fixBqStubResult(fields, row(left, right));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, CopyOnWriteArraySet.class));

        final var repeated = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.JSON));
        final var pair = row(fixBqRepeated(left, right));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(repeated, pair, CopyOnWriteMaps.class));
        final var plain = Map.of("child", List.of(2L));
        final var valid = row(fixBqRepeated(cell(plain), cell(plain)));
        assertEquals(Set.of(plain), BigQueryExecutor.toEntity(repeated, valid, CopyOnWriteMaps.class).n());
    }

    @Test
    void aRejectedRowElementIsNeverFormattedRecursively() throws Exception {
        final var fields = FieldList.of(Field.of("n", StandardSQLTypeName.JSON));
        final var keys = new IdentityHashMap<Object, Object>();
        keys.put(cyclicList(), "value");
        fixBqStubResult(fields, row(cell(keys)));
        final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(mockTableResult, TreeSet.class));
        assertInstanceOf(ClassCastException.class, error.getCause());
        assertTrue(error.getMessage().startsWith("Field (n, " + IdentityHashMap.class.getName() + ")"));
    }

    @Test
    void wrappedRecordAndRepeatedCellsUnwrapBeforeDispatchInSingleValueArrayAndRowReads() throws Exception {
        final FieldList visitFields = FieldList.of(Field.of("visit", StandardSQLTypeName.STRUCT, verifyVisitFields()));
        final FieldValue sdkStruct = fixBqRecord(verifyCell("SF"), verifyCell("94105"), verifyCell("1.000001"));
        for (final FieldValue wrappedStruct : List.of(cell(Optional.of(sdkStruct)), cell(Holder.of(sdkStruct)))) {
            final FieldValueList visitRow = FieldValueList.of(List.of(wrappedStruct), visitFields);
            fixBqStubResult(visitFields, visitRow);

            final List<?> singleList = executor.queryForSingleValue(List.class, "SELECT visit FROM t").orElseThrow();
            assertFalse(singleList instanceof FieldValueList, "must not leak raw FieldValueList");
            assertEquals(List.of("SF", "94105", "1.000001"), singleList);

            final Visit singleVisit = executor.queryForSingleValue(Visit.class, "SELECT visit FROM t").orElseThrow();
            assertEquals("SF", singleVisit.getCity());
            assertEquals(94105L, singleVisit.getZip());
            assertEquals(WHEN, singleVisit.getSeenAt());

            final List<?> arrayList = BigQueryExecutor.toList(mockTableResult, List[].class).getFirst()[0];
            assertFalse(arrayList instanceof FieldValueList, "array element must not leak raw FieldValueList");
            assertEquals(List.of("SF", "94105", "1.000001"), arrayList);

            final Visit arrayVisit = BigQueryExecutor.toList(mockTableResult, Visit[].class).getFirst()[0];
            assertEquals("SF", arrayVisit.getCity());
            assertEquals(94105L, arrayVisit.getZip());
            assertEquals(WHEN, arrayVisit.getSeenAt());
        }

        final FieldList bytesFields = FieldList.of(fixBqRepeatedField("blobs", StandardSQLTypeName.BYTES));
        final FieldValue wrappedRepeatedBytes = cell(Optional.of(fixBqRepeated(verifyCell("AQID"), verifyCell("BAUG"))));
        final FieldValueList bytesRow = FieldValueList.of(List.of(wrappedRepeatedBytes), bytesFields);
        fixBqStubResult(bytesFields, bytesRow);

        final byte[][] singleBlobs = executor.queryForSingleValue(byte[][].class, "SELECT blobs FROM t").orElseThrow();
        assertArrayEquals(new byte[][] { { 1, 2, 3 }, { 4, 5, 6 } }, singleBlobs);
        final byte[][] arrayBlobs = BigQueryExecutor.toList(mockTableResult, byte[][][].class).getFirst()[0];
        assertArrayEquals(new byte[][] { { 1, 2, 3 }, { 4, 5, 6 } }, arrayBlobs);

        // Single-value readRow branch via registered FieldValueList converter.
        final FieldList intStructFields = FieldList.of(Field.of("s", StandardSQLTypeName.STRUCT, Field.of("x", StandardSQLTypeName.INT64)));
        final FieldValueList oneFieldRow = FieldValueList.of(List.of(cell(Optional.of(fixBqRecord(verifyCell("42"))))), intStructFields);
        assertEquals(42L, N.convert(oneFieldRow, Long.class));

        final FieldList repIntFields = FieldList.of(fixBqRepeatedField("nums", StandardSQLTypeName.INT64));
        final FieldValueList repIntRow = FieldValueList.of(List.of(cell(Optional.of(fixBqRepeated(verifyCell("1"), verifyCell("2"))))), repIntFields);
        assertArrayEquals(new long[] { 1L, 2L }, N.convert(repIntRow, long[].class));
    }
}
