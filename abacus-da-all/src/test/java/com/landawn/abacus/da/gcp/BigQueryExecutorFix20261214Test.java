package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;

import lombok.Data;

/**
 * A value wrapper with a declared content type ({@code Optional<T>}, {@code Nullable<T>}, {@code Holder<T>},
 * {@code java.util.Optional<T>}, also one inside another) reads a cell exactly as a property of its content type in the same
 * place, and is then wrapped: these tests compare each wrapper with the plain content type read from the same cells, for the
 * contents the rule did not reach (a container content read from a {@code REPEATED STRUCT} column, a {@link FieldValueList}
 * content, an {@code Object}-content wrapper nested in another wrapper, and the fields of a {@code STRUCT} read into an array
 * of wrappers). The fields of a {@code STRUCT} read into an array of a parameterized component type are read for that type, and
 * an {@code Iterable} that is neither a Collection nor a bean holds only Iterables. A {@code STRUCT} of one {@code NULL} field read
 * with a wrapper or primitive-optional row class is the class's empty value, as a {@code NULL} cell is.
 */
public class BigQueryExecutorFix20261214Test extends BigQueryExecutorTestSupport {

    private static final FieldList PAIR = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));
    private static final FieldList ONE = FieldList.of(Field.of("a", StandardSQLTypeName.INT64));
    private static final String TIMESTAMP_TEXT = "1.718928000123456E9";
    private static final Instant INSTANT = Instant.parse("2024-06-21T00:00:00.123456Z");

    @Data
    public static class ValueLists {
        private List<List<Long>> plain;
        private Long[][] plainArray;
        private Optional<List<List<Long>>> wrapped;
        private List<Optional<List<Long>>> elements;
        private Holder<Long[][]> array;
        private Nullable<List<Long[]>> arrays;
        private java.util.Optional<List<List<Long>>> javaOptional;
    }

    public record ValueListRecord(List<List<Long>> plain, Optional<List<List<Long>>> wrapped, List<Optional<List<Long>>> elements, Holder<Long[][]> array) {
    }

    @Data
    public static class RawValues {
        private FieldValueList plain;
        private Optional<FieldValueList> wrapped;
        private Holder<FieldValueList> held;
        private Optional<String[]> texts;
        private Holder<Object[]> objects;
    }

    @Data
    public static class IterableElements {
        private List<Iterable<Object>> plain;
        private List<Optional<Iterable<Object>>> wrapped;
    }

    @Data
    public static class NestedObjectWrappers {
        private Optional<Object> plain;
        private Optional<Optional<Object>> nested;
        private Nullable<Holder<Object>> nullableHolder;
        private java.util.Optional<Optional<Object>> javaOptional;
    }

    public record NestedObjectWrapperRecord(Optional<Optional<Object>> nested, Nullable<Holder<Object>> nullableHolder) {
    }

    @Data
    public static class WrapperArrays {
        private Optional<Box<Long>>[] records;
        private Optional<Long>[] numbers;
        private Long[] plainNumbers;
        private Holder<Instant>[] stamps;
        private Instant[] plainStamps;
        private Optional<List<Long>>[] lists;
        private Nullable<byte[]>[] blobs;
        private java.util.Optional<Long>[] javaOptionals;
        private Optional<Optional<Object>>[] nested;
        private Optional<Object>[] objects;
    }

    public record WrapperArrayRecord(Optional<Long>[] numbers, Holder<Instant>[] stamps, Optional<List<Long>>[] lists) {
    }

    @Data
    public static class Box<T> {
        private T a;
    }

    @Data
    public static class ParameterizedArrays {
        private List<Long>[] lists;
        private Set<Long>[] sets;
        private Map<String, Long>[] maps;
        private Box<Long>[] boxes;
        private List<Long>[][] nested;
        private Long[] plain;
    }

    public record ParameterizedArrayRecord(List<Long>[] lists, Box<Long>[] boxes) {
    }

    @Data
    public static class IterableHolders {
        private Nullable<Iterable<Long>> nullable;
        private Holder<Iterable<Long>> holder;
        private java.util.Optional<Iterable<Long>> jdk;
        private Set<Iterable<Long>> longSet;
        private Iterable<Object> plain;
        private Optional<Iterable<Object>> wrapped;
        private Optional<Iterable<Long>> numbers;
        private List<Iterable<Object>> list;
        private List<Optional<Iterable<Object>>> wrappedList;
        private Iterable<Object>[] plainArray;
        private Optional<Iterable<Object>>[] wrappedArray;
        private Iterable<Long>[] longArray;
        private Map<String, Iterable<Long>> longMap;
        private List<Iterable<Long>> longList;
    }

    @Data
    public static class DecodedIterables {
        private Iterable<com.google.cloud.Date> dates;
        private List<com.google.cloud.Date> dateList;
        private Optional<Iterable<com.google.cloud.Date>> optionalDates;
        private Iterable<Instant> stamps;
        private List<Instant> stampList;
        private Iterable<java.sql.Time> times;
        private Iterable<byte[]> blobs;
        private Iterable<List<Long>> rows;
        private List<List<Long>> rowList;
        private Iterable<com.google.cloud.Date>[] dateArray;
        private Map<String, Iterable<com.google.cloud.Date>> dateMap;
    }

    private static TableResult result(final FieldList fields, final FieldValueList... rows) {
        final TableResult result = mock(TableResult.class);
        when(result.getNumDmlAffectedRows()).thenReturn(null);
        when(result.getSchema()).thenReturn(Schema.of(fields));
        when(result.getTotalRows()).thenReturn((long) rows.length);
        when(result.iterateAll()).thenReturn(Arrays.asList(rows));
        when(result.getValues()).thenReturn(Arrays.asList(rows));
        return result;
    }

    @Test
    void nestedStructFieldsAreDecodedBeforeWrappingArrayElements() {
        final FieldList inner = FieldList.of(Field.newBuilder("item", StandardSQLTypeName.STRUCT, ONE).build());
        final FieldList fields = FieldList.of(Field.newBuilder("records", StandardSQLTypeName.STRUCT, inner).build(),
                Field.newBuilder("objects", StandardSQLTypeName.STRUCT, inner).build());
        final FieldValue nested = struct(inner, struct(ONE, verifyCell("42")));
        final FieldValueList row = FieldValueList.of(List.of(nested, nested), fields);
        final WrapperArrays bean = BigQueryExecutor.toEntity(fields, row, WrapperArrays.class);

        assertEquals(42L, bean.getRecords()[0].get().getA());
        // A single-field STRUCT with no declared content type unwraps to the field's text.
        assertEquals("42", bean.getObjects()[0].get());
    }

    @Test
    void typedIterableWrappersAndSetsConvertRepeatedNumbersAndPreserveOrder() {
        final FieldList children = FieldList.of(fixBqRepeatedField("r", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(fixBqRepeatedField("nullable", StandardSQLTypeName.INT64),
                fixBqRepeatedField("holder", StandardSQLTypeName.INT64), fixBqRepeatedField("jdk", StandardSQLTypeName.INT64),
                Field.newBuilder("longSet", StandardSQLTypeName.STRUCT, children).build());
        final FieldValue repeated = fixBqRepeated(verifyCell("2"), verifyCell("1"));
        final FieldValueList row = FieldValueList.of(List.of(repeated, repeated, repeated, struct(children, repeated)), fields);
        final IterableHolders bean = BigQueryExecutor.toEntity(fields, row, IterableHolders.class);
        final List<Long> expected = List.of(2L, 1L);

        assertEquals(expected, bean.getNullable().get());
        assertEquals(expected, bean.getHolder().value());
        assertEquals(expected, bean.getJdk().orElseThrow());
        assertEquals(Set.of(expected), bean.getLongSet());
    }

    private static FieldValue pairElement(final String a, final String b) {
        return fixBqRecord(verifyCell(a), verifyCell(b));
    }

    private static FieldValue struct(final FieldList subFields, final FieldValue... values) {
        return FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(Arrays.asList(values), subFields));
    }

    /**
     * A REPEATED STRUCT column read into a wrapper of a collection or array of collections / arrays, or into a collection of such
     * wrappers, gives the field values of each STRUCT, as it does for the plain content type. The wrapper's JSON codec received
     * each STRUCT as a JSON object and failed: "A JSON object ('{') cannot be read as List<Long>".
     */
    @Test
    public void repeatedStructIntoWrapperOfValueListsReadsTheFieldValues() {
        final FieldValue repeated = fixBqRepeated(pairElement("1", "2"), pairElement("3", null));
        final List<List<Long>> expected = List.of(List.of(1L, 2L), Arrays.asList(3L, null));
        final Long[][] expectedArray = { { 1L, 2L }, { 3L, null } };
        final String[] names = { "plain", "plainArray", "wrapped", "elements", "array", "arrays", "javaOptional" };
        final Field[] fieldArray = new Field[names.length];
        final FieldValue[] cells = new FieldValue[names.length];

        for (int i = 0; i < names.length; i++) {
            fieldArray[i] = verifyRepeatedStruct(names[i], PAIR);
            cells[i] = repeated;
        }

        final FieldList fields = FieldList.of(fieldArray);
        final FieldValueList row = FieldValueList.of(Arrays.asList(cells), fields);

        for (final ValueLists bean : List.of(BigQueryExecutor.toEntity(fields, row, ValueLists.class),
                BigQueryExecutor.toList(result(fields, row, row), ValueLists.class).get(1))) {
            assertEquals(expected, bean.getPlain());
            assertArrayEquals(expectedArray, bean.getPlainArray());
            assertEquals(Optional.of(expected), bean.getWrapped());
            assertEquals(List.of(Optional.of(List.of(1L, 2L)), Optional.of(Arrays.asList(3L, null))), bean.getElements());
            assertArrayEquals(expectedArray, assertInstanceOf(Long[][].class, bean.getArray().value()));
            final List<Long[]> arrays = bean.getArrays().get();
            assertEquals(2, arrays.size());
            assertArrayEquals(expectedArray[1], assertInstanceOf(Long[].class, arrays.get(1)));
            assertEquals(java.util.Optional.of(expected), bean.getJavaOptional());
        }

        final ValueListRecord record = BigQueryExecutor.toEntity(FieldList.of(fieldArray[0], fieldArray[2], fieldArray[3], fieldArray[4]),
                FieldValueList.of(List.of(repeated, repeated, repeated, repeated), FieldList.of(fieldArray[0], fieldArray[2], fieldArray[3], fieldArray[4])),
                ValueListRecord.class);
        assertEquals(expected, record.plain());
        assertEquals(Optional.of(expected), record.wrapped());
        assertEquals(List.of(Optional.of(List.of(1L, 2L)), Optional.of(Arrays.asList(3L, null))), record.elements());
        assertArrayEquals(expectedArray, record.array().value());

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), ValueLists.class);
        assertEquals(expected, dataset.getColumn("plain").get(0));
        assertEquals(Optional.of(expected), dataset.getColumn("wrapped").get(0));
        assertEquals(List.of(Optional.of(List.of(1L, 2L)), Optional.of(Arrays.asList(3L, null))), dataset.getColumn("elements").get(0));
        assertArrayEquals(expectedArray, ((Holder<Long[][]>) dataset.getColumn("array").get(0)).value());
    }

    /**
     * A wrapper of a {@link FieldValueList} holds the client's REPEATED value, as a {@code FieldValueList} property does; the
     * wrapper's codec tried to construct a FieldValueList ("No default constructor found"). A wrapper of an array that is not
     * parameterized (String[], Object[]) holds that array, as the plain array property does, not the List the value is
     * unwrapped into.
     */
    @Test
    public void repeatedValueIntoWrapperOfRawOrArrayContentHoldsTheContentType() {
        final FieldValue numbers = fixBqRepeated(verifyCell("1"), verifyCell("2"));
        final String[] names = { "plain", "wrapped", "held", "texts", "objects" };
        final Field[] fieldArray = new Field[names.length];
        final FieldValue[] cells = new FieldValue[names.length];

        for (int i = 0; i < names.length; i++) {
            fieldArray[i] = fixBqRepeatedField(names[i], StandardSQLTypeName.INT64);
            cells[i] = numbers;
        }

        final FieldList fields = FieldList.of(fieldArray);
        final FieldValueList row = FieldValueList.of(Arrays.asList(cells), fields);

        for (final RawValues bean : List.of(BigQueryExecutor.toEntity(fields, row, RawValues.class),
                BigQueryExecutor.toList(result(fields, row), RawValues.class).get(0))) {
            assertSame(numbers.getValue(), bean.getPlain());
            assertSame(numbers.getValue(), bean.getWrapped().get());
            assertSame(numbers.getValue(), bean.getHeld().value());
            assertArrayEquals(new String[] { "1", "2" }, assertInstanceOf(String[].class, bean.getTexts().get()));
            assertArrayEquals(new Object[] { "1", "2" }, assertInstanceOf(Object[].class, bean.getObjects().value()));
        }

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), RawValues.class);
        assertSame(numbers.getValue(), ((Optional<?>) dataset.getColumn("wrapped").get(0)).get());
        assertSame(numbers.getValue(), ((Holder<?>) dataset.getColumn("held").get(0)).value());
        assertInstanceOf(String[].class, ((Optional<?>) dataset.getColumn("texts").get(0)).get());

        // A REPEATED STRUCT value into a wrapper of String[] holds a String[] too.
        final FieldList structFields = FieldList.of(verifyRepeatedStruct("texts", PAIR));
        final FieldValueList structRow = FieldValueList.of(List.of(fixBqRepeated(pairElement("1", "2"))), structFields);
        final Object texts = BigQueryExecutor.toEntity(structFields, structRow, RawValues.class).getTexts().get();
        assertEquals(1, assertInstanceOf(String[].class, texts).length);
    }

    /**
     * A STRUCT element of a wrapper of an Iterable that is neither a Collection nor a bean is rejected as the plain element type
     * is; the wrapper held an Optional of a HashMap, which failed with ClassCastException only where it was iterated.
     */
    @Test
    public void repeatedStructIntoWrapperOfIterableElementIsRejectedAsThePlainElement() {
        for (final String name : List.of("plain", "wrapped")) {
            final FieldList fields = FieldList.of(verifyRepeatedStruct(name, PAIR));
            final FieldValueList row = FieldValueList.of(List.of(fixBqRepeated(pairElement("1", "2"))), fields);

            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> BigQueryExecutor.toEntity(fields, row, IterableElements.class), name);
            assertTrue(e.getMessage().contains("cannot be read into the Iterable type java.lang.Iterable"), e.getMessage());
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.extractData(result(fields, row), IterableElements.class), name);
        }
    }

    /**
     * A wrapper of an Object-content wrapper holds that wrapper, as for a scalar cell; read from a one-field STRUCT it held the
     * field's text where a wrapper is declared (Optional("7") in an {@code Optional<Optional<Object>>}).
     */
    @Test
    public void oneFieldStructIntoNestedObjectWrapperHoldsTheInnerWrapper() {
        final String[] names = { "plain", "nested", "nullableHolder", "javaOptional" };
        final Field[] structFields = new Field[names.length];
        final Field[] scalarFields = new Field[names.length];
        final FieldValue[] structs = new FieldValue[names.length];
        final FieldValue[] scalars = new FieldValue[names.length];

        for (int i = 0; i < names.length; i++) {
            structFields[i] = Field.newBuilder(names[i], StandardSQLTypeName.STRUCT, ONE).build();
            scalarFields[i] = Field.of(names[i], StandardSQLTypeName.INT64);
            structs[i] = struct(ONE, verifyCell("7"));
            scalars[i] = verifyCell("7");
        }

        final FieldList fields = FieldList.of(structFields);
        final FieldValueList row = FieldValueList.of(Arrays.asList(structs), fields);
        final FieldList scalarList = FieldList.of(scalarFields);
        final NestedObjectWrappers fromScalar = BigQueryExecutor.toEntity(scalarList, FieldValueList.of(Arrays.asList(scalars), scalarList),
                NestedObjectWrappers.class);

        for (final NestedObjectWrappers bean : List.of(BigQueryExecutor.toEntity(fields, row, NestedObjectWrappers.class),
                BigQueryExecutor.toList(result(fields, row), NestedObjectWrappers.class).get(0), fromScalar)) {
            assertEquals(Optional.of("7"), bean.getPlain());
            assertEquals(Optional.of(Optional.of("7")), bean.getNested());
            assertEquals(Nullable.of(Holder.of("7")), bean.getNullableHolder());
            assertEquals(java.util.Optional.of(Optional.of("7")), bean.getJavaOptional());
        }

        final NestedObjectWrapperRecord record = BigQueryExecutor.toEntity(FieldList.of(structFields[1], structFields[2]),
                FieldValueList.of(List.of(structs[1], structs[2]), FieldList.of(structFields[1], structFields[2])), NestedObjectWrapperRecord.class);
        assertEquals(Optional.of(Optional.of("7")), record.nested());
        assertEquals(Nullable.of(Holder.of("7")), record.nullableHolder());

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), NestedObjectWrappers.class);
        assertEquals(Optional.of(Optional.of("7")), dataset.getColumn("nested").get(0));
        assertEquals(Nullable.of(Holder.of("7")), dataset.getColumn("nullableHolder").get(0));

        // A STRUCT of two fields still cannot be held by an Object-content wrapper, nested or not.
        final FieldList pairFields = FieldList.of(Field.newBuilder("nested", StandardSQLTypeName.STRUCT, PAIR).build());
        final FieldValueList pairRow = FieldValueList.of(List.of(struct(PAIR, verifyCell("1"), verifyCell("2"))), pairFields);
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(pairFields, pairRow, NestedObjectWrappers.class));
    }

    /**
     * A STRUCT cell read into an array of value wrappers holds one wrapper per field, each read as a property of the wrapper type
     * reads that field's cell (natively decoded, as the plain content-type array decodes it). The fields were read for the raw
     * wrapper class: the array held the field's text where a typed content is declared (Optional("7") in an
     * {@code Optional<Long>[]}, the epoch seconds text in a {@code Holder<Instant>[]}). An array of Object-content wrappers is
     * read as before.
     */
    @Test
    public void structIntoArrayOfWrappersReadsEachFieldForTheWrapperType() {
        final FieldList stampFields = FieldList.of(Field.of("a", StandardSQLTypeName.TIMESTAMP), Field.of("b", StandardSQLTypeName.TIMESTAMP));
        final FieldList repeatedFields = FieldList.of(fixBqRepeatedField("r", StandardSQLTypeName.INT64));
        final FieldList blobFields = FieldList.of(Field.of("a", StandardSQLTypeName.BYTES));
        final FieldValue pair = struct(PAIR, verifyCell("7"), verifyCell(null));
        final FieldValue stamps = struct(stampFields, verifyCell(TIMESTAMP_TEXT), verifyCell(null));
        final FieldValue repeated = struct(repeatedFields, fixBqRepeated(verifyCell("1"), verifyCell("2")));
        final FieldValue blob = struct(blobFields, verifyCell("AQID"));
        final FieldValue one = struct(ONE, verifyCell("7"));
        final FieldList fields = FieldList.of(Field.newBuilder("numbers", StandardSQLTypeName.STRUCT, PAIR).build(),
                Field.newBuilder("plainNumbers", StandardSQLTypeName.STRUCT, PAIR).build(),
                Field.newBuilder("stamps", StandardSQLTypeName.STRUCT, stampFields).build(),
                Field.newBuilder("plainStamps", StandardSQLTypeName.STRUCT, stampFields).build(),
                Field.newBuilder("lists", StandardSQLTypeName.STRUCT, repeatedFields).build(),
                Field.newBuilder("blobs", StandardSQLTypeName.STRUCT, blobFields).build(),
                Field.newBuilder("javaOptionals", StandardSQLTypeName.STRUCT, PAIR).build(),
                Field.newBuilder("nested", StandardSQLTypeName.STRUCT, ONE).build(), Field.newBuilder("objects", StandardSQLTypeName.STRUCT, ONE).build());
        final FieldValueList row = FieldValueList.of(List.of(pair, pair, stamps, stamps, repeated, blob, pair, one, one), fields);

        for (final WrapperArrays bean : List.of(BigQueryExecutor.toEntity(fields, row, WrapperArrays.class),
                BigQueryExecutor.toList(result(fields, row, row), WrapperArrays.class).get(1))) {
            assertArrayEquals(new Long[] { 7L, null }, bean.getPlainNumbers());
            assertArrayEquals(new Object[] { Optional.of(7L), Optional.empty() }, bean.getNumbers());
            assertArrayEquals(new Instant[] { INSTANT, null }, bean.getPlainStamps());
            assertArrayEquals(new Object[] { Holder.of(INSTANT), null }, bean.getStamps());
            assertArrayEquals(new Object[] { Optional.of(List.of(1L, 2L)) }, bean.getLists());
            assertArrayEquals(new byte[] { 1, 2, 3 }, bean.getBlobs()[0].get());
            assertArrayEquals(new Object[] { java.util.Optional.of(7L), java.util.Optional.empty() }, bean.getJavaOptionals());
            assertArrayEquals(new Object[] { Optional.of(Optional.of("7")) }, bean.getNested());
            // Object content has nothing to read the field for: the field's text, as before.
            assertArrayEquals(new Object[] { Optional.of("7") }, bean.getObjects());
        }

        final WrapperArrayRecord record = BigQueryExecutor.toEntity(FieldList.of(fields.get(0), fields.get(2), fields.get(4)),
                FieldValueList.of(List.of(pair, stamps, repeated), FieldList.of(fields.get(0), fields.get(2), fields.get(4))), WrapperArrayRecord.class);
        assertArrayEquals(new Object[] { Optional.of(7L), Optional.empty() }, record.numbers());
        assertArrayEquals(new Object[] { Holder.of(INSTANT), null }, record.stamps());
        assertArrayEquals(new Object[] { Optional.of(List.of(1L, 2L)) }, record.lists());

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), WrapperArrays.class);
        assertArrayEquals(new Object[] { Optional.of(7L), Optional.empty() }, (Object[]) dataset.getColumn("numbers").get(0));
        assertArrayEquals(new Object[] { Holder.of(INSTANT), null }, (Object[]) dataset.getColumn("stamps").get(0));
        assertArrayEquals(new Object[] { Optional.of(List.of(1L, 2L)) }, (Object[]) dataset.getColumn("lists").get(0));
    }

    /**
     * A STRUCT cell read into an array whose component type has type arguments holds one element per field, each read as a
     * property of the component type reads that field's cell. The fields were read for the raw component class: a
     * {@code List<Long>[]} held a {@code List<String>}, a {@code Map<String, Long>[]} a map of text, a {@code Box<Long>[]} element
     * the text "7" as its {@code Long} value.
     */
    @Test
    public void structIntoArrayOfParameterizedComponentsReadsEachFieldForTheComponentType() {
        final FieldList listFields = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), fixBqRepeatedField("r", StandardSQLTypeName.INT64));
        final FieldList nestedPair = FieldList.of(Field.newBuilder("s", StandardSQLTypeName.STRUCT, PAIR).build());
        final FieldList nestedOne = FieldList.of(Field.newBuilder("s", StandardSQLTypeName.STRUCT, ONE).build());
        final FieldValue lists = struct(listFields, verifyCell("7"), fixBqRepeated(verifyCell("1"), verifyCell("2")));
        final FieldValue pair = struct(PAIR, verifyCell("1"), verifyCell("2"));
        final FieldValue mapStruct = struct(nestedPair, struct(PAIR, verifyCell("1"), verifyCell("2")));
        final FieldValue boxStruct = struct(nestedOne, struct(ONE, verifyCell("7")));
        final FieldList fields = FieldList.of(Field.newBuilder("lists", StandardSQLTypeName.STRUCT, listFields).build(),
                Field.newBuilder("sets", StandardSQLTypeName.STRUCT, PAIR).build(), Field.newBuilder("maps", StandardSQLTypeName.STRUCT, nestedPair).build(),
                Field.newBuilder("boxes", StandardSQLTypeName.STRUCT, nestedOne).build(),
                Field.newBuilder("nested", StandardSQLTypeName.STRUCT, nestedOne).build(), Field.newBuilder("plain", StandardSQLTypeName.STRUCT, PAIR).build());
        final FieldValueList row = FieldValueList.of(List.of(lists, pair, mapStruct, boxStruct, boxStruct, pair), fields);

        for (final ParameterizedArrays bean : List.of(BigQueryExecutor.toEntity(fields, row, ParameterizedArrays.class),
                BigQueryExecutor.toList(result(fields, row, row), ParameterizedArrays.class).get(1))) {
            assertArrayEquals(new Object[] { List.of(7L), List.of(1L, 2L) }, bean.getLists());
            assertArrayEquals(new Object[] { Set.of(1L), Set.of(2L) }, bean.getSets());
            assertArrayEquals(new Object[] { Map.of("a", 1L, "b", 2L) }, bean.getMaps());
            assertEquals(7L, assertInstanceOf(Long.class, (Object) bean.getBoxes()[0].getA()));
            assertEquals(List.of(7L), bean.getNested()[0][0]);
            assertArrayEquals(new Long[] { 1L, 2L }, bean.getPlain());
        }

        final ParameterizedArrayRecord record = BigQueryExecutor.toEntity(FieldList.of(fields.get(0), fields.get(3)),
                FieldValueList.of(List.of(lists, boxStruct), FieldList.of(fields.get(0), fields.get(3))), ParameterizedArrayRecord.class);
        assertArrayEquals(new Object[] { List.of(7L), List.of(1L, 2L) }, record.lists());
        assertEquals(7L, assertInstanceOf(Long.class, (Object) record.boxes()[0].getA()));

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), ParameterizedArrays.class);
        assertArrayEquals(new Object[] { List.of(7L), List.of(1L, 2L) }, (Object[]) dataset.getColumn("lists").get(0));
        assertArrayEquals(new Object[] { Map.of("a", 1L, "b", 2L) }, (Object[]) dataset.getColumn("maps").get(0));

        // A field the component type cannot be read from fails as a property of that type does.
        final FieldList stampFields = FieldList.of(Field.of("a", StandardSQLTypeName.TIMESTAMP));
        final FieldList stampList = FieldList.of(Field.newBuilder("lists", StandardSQLTypeName.STRUCT, stampFields).build());
        assertThrows(NumberFormatException.class, () -> BigQueryExecutor.toEntity(stampList,
                FieldValueList.of(List.of(struct(stampFields, verifyCell(TIMESTAMP_TEXT))), stampList), ParameterizedArrays.class));
    }

    /**
     * An {@code Iterable} that is neither a Collection nor a bean holds only Iterable values wherever a property declares it: a
     * scalar cell or field is rejected as by a plain {@code Iterable<Object>} property (the type conversion kept its text, as
     * {@code Optional("7")} where an {@code Iterable} is declared), and a REPEATED column is read into it as the List of its
     * elements (its own codec returned their JSON text, which a plain {@code Iterable<Object>} property rejected).
     */
    @Test
    public void iterableContentHoldsOnlyIterables() {
        final FieldValue one = struct(ONE, verifyCell("7"));
        final FieldValue numbers = fixBqRepeated(verifyCell("2"), verifyCell("1"));
        final FieldList repeatedFields = FieldList.of(fixBqRepeatedField("r", StandardSQLTypeName.INT64));
        final FieldValue repeatedStruct = struct(repeatedFields, fixBqRepeated(verifyCell("1"), verifyCell("2")));

        // A one-field STRUCT into an array or list of Iterables (or of wrappers of one), and a scalar cell into a wrapper of one.
        for (final String name : List.of("plainArray", "wrappedArray", "list", "wrappedList", "wrapped", "plain")) {
            final boolean scalar = name.equals("wrapped") || name.equals("plain");
            final FieldList fields = FieldList
                    .of(scalar ? Field.of(name, StandardSQLTypeName.INT64) : Field.newBuilder(name, StandardSQLTypeName.STRUCT, ONE).build());
            final FieldValueList row = FieldValueList.of(List.of(scalar ? verifyCell("7") : one), fields);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, row, IterableHolders.class),
                    name);
            assertTrue(e.getMessage().contains("java.lang.Iterable"), name + ": " + e.getMessage());
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.extractData(result(fields, row), IterableHolders.class), name);
        }

        // A repeated scalar column is one-dimensional. Its individual numbers are not iterables.
        for (final String name : List.of("list", "wrappedList", "longList")) {
            final FieldList scalarElements = FieldList.of(fixBqRepeatedField(name, StandardSQLTypeName.INT64));
            final FieldValueList values = FieldValueList.of(List.of(numbers), scalarElements);
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(scalarElements, values, IterableHolders.class), name);
        }

        final FieldList json = FieldList.of(Field.of("numbers", StandardSQLTypeName.JSON));
        final FieldValueList encoded = FieldValueList.of(List.of(verifyCell("[1, 2]")), json);
        assertEquals(Optional.of(List.of(1L, 2L)), BigQueryExecutor.toEntity(json, encoded, IterableHolders.class).getNumbers());

        // A REPEATED column is the List of its elements, also as a wrapper's content, typed for an Iterable<Long>.
        final FieldList fields = FieldList.of(fixBqRepeatedField("plain", StandardSQLTypeName.INT64), fixBqRepeatedField("wrapped", StandardSQLTypeName.INT64),
                fixBqRepeatedField("numbers", StandardSQLTypeName.INT64), Field.newBuilder("plainArray", StandardSQLTypeName.STRUCT, repeatedFields).build(),
                Field.newBuilder("wrappedArray", StandardSQLTypeName.STRUCT, repeatedFields).build());
        final FieldValueList row = FieldValueList.of(List.of(numbers, numbers, numbers, repeatedStruct, repeatedStruct), fields);

        for (final IterableHolders bean : List.of(BigQueryExecutor.toEntity(fields, row, IterableHolders.class),
                BigQueryExecutor.toList(result(fields, row), IterableHolders.class).get(0))) {
            assertEquals(List.of("2", "1"), bean.getPlain());
            assertEquals(Optional.of(List.of("2", "1")), bean.getWrapped());
            assertEquals(Optional.of(List.of(2L, 1L)), bean.getNumbers());
            assertArrayEquals(new Object[] { List.of("1", "2") }, bean.getPlainArray());
            assertArrayEquals(new Object[] { Optional.of(List.of("1", "2")) }, bean.getWrappedArray());
        }

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), IterableHolders.class);
        assertEquals(List.of("2", "1"), dataset.getColumn("plain").get(0));
        assertEquals(Optional.of(List.of(2L, 1L)), dataset.getColumn("numbers").get(0));
    }

    /**
     * An {@code Iterable<Long>} read from a field of a STRUCT holding a REPEATED value holds Longs, as an {@code Iterable<Long>}
     * property reading a REPEATED column does, whether it is an array element or the element (value) of a collection (map) read
     * from the STRUCT; it held the elements' text. A STRUCT field read into such an element is rejected as a STRUCT cell read
     * into an {@code Iterable<Long>} is; it held the field values' text.
     */
    @Test
    public void typedIterableFromStructFieldsHoldsItsElementType() {
        final FieldList repeatedFields = FieldList.of(fixBqRepeatedField("r", StandardSQLTypeName.INT64));
        final FieldValue repeatedStruct = struct(repeatedFields, fixBqRepeated(verifyCell("1"), verifyCell("2")));
        final FieldList fields = FieldList.of(Field.newBuilder("longArray", StandardSQLTypeName.STRUCT, repeatedFields).build(),
                Field.newBuilder("longMap", StandardSQLTypeName.STRUCT, repeatedFields).build(),
                Field.newBuilder("longList", StandardSQLTypeName.STRUCT, repeatedFields).build());
        final FieldValueList row = FieldValueList.of(List.of(repeatedStruct, repeatedStruct, repeatedStruct), fields);

        for (final IterableHolders bean : List.of(BigQueryExecutor.toEntity(fields, row, IterableHolders.class),
                BigQueryExecutor.toList(result(fields, row), IterableHolders.class).get(0))) {
            assertArrayEquals(new Object[] { List.of(1L, 2L) }, bean.getLongArray());
            assertEquals(Map.of("r", List.of(1L, 2L)), bean.getLongMap());
            assertEquals(List.of(List.of(1L, 2L)), bean.getLongList());
        }

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), IterableHolders.class);
        assertEquals(Map.of("r", List.of(1L, 2L)), dataset.getColumn("longMap").get(0));
        assertArrayEquals(new Object[] { List.of(1L, 2L) }, (Object[]) dataset.getColumn("longArray").get(0));

        // A STRUCT field read into an Iterable<Long> element is rejected as a STRUCT cell of that type is.
        final FieldList address = FieldList.of(Field.of("city", StandardSQLTypeName.STRING), Field.of("zip", StandardSQLTypeName.INT64));
        final FieldList nested = FieldList.of(Field.newBuilder("x", StandardSQLTypeName.STRUCT, address).build());
        for (final String name : List.of("longList", "longArray")) {
            final FieldList structFields = FieldList.of(Field.newBuilder(name, StandardSQLTypeName.STRUCT, nested).build());
            final FieldValueList structRow = FieldValueList.of(List.of(struct(nested, struct(address, verifyCell("c"), verifyCell("5")))), structFields);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> BigQueryExecutor.toEntity(structFields, structRow, IterableHolders.class), name);
            assertTrue(e.getMessage().contains("cannot be read into the Iterable type java.lang.Iterable"), name + ": " + e.getMessage());
        }

        // A scalar field into an Iterable<Long>[] element fails as an Iterable<Long> property does (not with ArrayStoreException).
        final FieldList scalarFields = FieldList.of(Field.newBuilder("longArray", StandardSQLTypeName.STRUCT, ONE).build());
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> BigQueryExecutor.toEntity(scalarFields, FieldValueList.of(List.of(struct(ONE, verifyCell("7"))), scalarFields), IterableHolders.class));
        assertTrue(e.getMessage().contains("java.lang.Iterable"), e.getMessage());
    }

    /**
     * An {@code Iterable<E>} reads a REPEATED column exactly as a {@code List<E>} does, natively decoded: it held the DATE text
     * of an {@code Iterable<com.google.cloud.Date>} (or failed), and failed on the epoch seconds of an {@code Iterable<Instant>},
     * the fractional TIME of an {@code Iterable<java.sql.Time>}, the base64 of an {@code Iterable<byte[]>} and the STRUCT elements
     * of an {@code Iterable<List<Long>>}. A map read from a STRUCT uses the nested field schema too.
     */
    @Test
    public void iterableReadsARepeatedColumnAsAListOfItsElementType() {
        final FieldValue dates = fixBqRepeated(verifyCell("2024-06-21"), verifyCell("2024-06-22"));
        final List<com.google.cloud.Date> expectedDates = List.of(com.google.cloud.Date.fromYearMonthDay(2024, 6, 21),
                com.google.cloud.Date.fromYearMonthDay(2024, 6, 22));
        final FieldValue stamps = fixBqRepeated(verifyCell(TIMESTAMP_TEXT));
        final FieldValue rows = fixBqRepeated(pairElement("1", "2"), pairElement("3", null));
        final FieldList repeatedDates = FieldList.of(fixBqRepeatedField("r", StandardSQLTypeName.DATE));
        final FieldValue dateStruct = struct(repeatedDates, dates);
        final FieldList fields = FieldList.of(fixBqRepeatedField("dates", StandardSQLTypeName.DATE), fixBqRepeatedField("dateList", StandardSQLTypeName.DATE),
                fixBqRepeatedField("optionalDates", StandardSQLTypeName.DATE), fixBqRepeatedField("stamps", StandardSQLTypeName.TIMESTAMP),
                fixBqRepeatedField("stampList", StandardSQLTypeName.TIMESTAMP), fixBqRepeatedField("times", StandardSQLTypeName.TIME),
                fixBqRepeatedField("blobs", StandardSQLTypeName.BYTES), verifyRepeatedStruct("rows", PAIR), verifyRepeatedStruct("rowList", PAIR),
                Field.newBuilder("dateArray", StandardSQLTypeName.STRUCT, repeatedDates).build());
        final FieldValueList row = FieldValueList.of(List.of(dates, dates, dates, stamps, stamps, fixBqRepeated(verifyCell("12:34:56.789")),
                fixBqRepeated(verifyCell("AQID")), rows, rows, dateStruct), fields);

        for (final DecodedIterables bean : List.of(BigQueryExecutor.toEntity(fields, row, DecodedIterables.class),
                BigQueryExecutor.toList(result(fields, row), DecodedIterables.class).get(0))) {
            assertEquals(expectedDates, bean.getDateList());
            assertEquals(bean.getDateList(), bean.getDates());
            assertEquals(Optional.of(expectedDates), bean.getOptionalDates());
            assertEquals(List.of(INSTANT), bean.getStampList());
            assertEquals(bean.getStampList(), bean.getStamps());
            assertEquals(java.sql.Time.class, bean.getTimes().iterator().next().getClass());
            assertArrayEquals(new byte[] { 1, 2, 3 }, bean.getBlobs().iterator().next());
            assertEquals(List.of(List.of(1L, 2L), Arrays.asList(3L, null)), bean.getRowList());
            assertEquals(bean.getRowList(), bean.getRows());
            assertArrayEquals(new Object[] { expectedDates }, bean.getDateArray());
        }

        final Dataset dataset = BigQueryExecutor.extractData(result(fields, row), DecodedIterables.class);
        assertEquals(expectedDates, dataset.getColumn("dates").get(0));
        assertEquals(List.of(INSTANT), dataset.getColumn("stamps").get(0));

        // A repeated DATE field inside a STRUCT uses the same native conversion as a repeated column.
        final FieldList mapFields = FieldList.of(Field.newBuilder("dateMap", StandardSQLTypeName.STRUCT, repeatedDates).build());
        final FieldValueList mapRow = FieldValueList.of(List.of(dateStruct), mapFields);
        assertEquals(Map.of("r", expectedDates), BigQueryExecutor.toEntity(mapFields, mapRow, DecodedIterables.class).getDateMap());
    }

    /**
     * A one-field STRUCT whose field is NULL, read with a wrapper or primitive-optional row or value class, is the class's empty
     * value, as a NULL cell is; it was a null row (toList, list, stream), Nullable[null] from queryForSingleValue and a
     * NullPointerException from queryForSingleNonNull.
     */
    @Test
    public void oneFieldStructWithNullFieldIntoWrapperRowClassIsTheEmptyValue() throws Exception {
        final FieldList fields = FieldList.of(Field.newBuilder("s", StandardSQLTypeName.STRUCT, ONE).build());
        final FieldValueList nullField = FieldValueList.of(List.of(struct(ONE, verifyCell(null))), fields);
        final FieldValueList present = FieldValueList.of(List.of(struct(ONE, verifyCell("7"))), fields);
        final FieldValueList nullCell = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, null)), fields);

        final Object[][] cases = { { Optional.class, Optional.empty(), Optional.of("7") }, { Nullable.class, Nullable.empty(), Nullable.of("7") },
                { Holder.class, new Holder<>(), Holder.of("7") }, { java.util.Optional.class, java.util.Optional.empty(), java.util.Optional.of("7") },
                { java.util.OptionalLong.class, java.util.OptionalLong.empty(), java.util.OptionalLong.of(7L) },
                { com.landawn.abacus.util.u.OptionalLong.class, com.landawn.abacus.util.u.OptionalLong.empty(), com.landawn.abacus.util.u.OptionalLong.of(7L) },
                { com.landawn.abacus.util.u.OptionalInt.class, com.landawn.abacus.util.u.OptionalInt.empty(), com.landawn.abacus.util.u.OptionalInt.of(7) } };

        for (final Object[] c : cases) {
            final Class<?> rowClass = (Class<?>) c[0];
            final Object empty = c[1];
            final Object value = c[2];
            final String label = rowClass.getName();

            assertEquals(Arrays.asList(empty, value, empty), BigQueryExecutor.toList(result(fields, nullField, present, nullCell), rowClass), label);

            final TableResult rows = result(fields, nullField, present);
            when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(rows);
            assertEquals(Arrays.asList(empty, value), executor.stream(rowClass, "SELECT s FROM t").toList(), label);
            assertEquals(Arrays.asList(empty, value), executor.list(rowClass, "SELECT s FROM t"), label);
            assertEquals(Nullable.of(empty), executor.queryForSingleValue(rowClass, "SELECT s FROM t"), label);
            assertEquals(Optional.of(empty), executor.queryForSingleNonNull(rowClass, "SELECT s FROM t"), label);
        }

        // An ordinary reference class still reads such a STRUCT as null, and a primitive class as its default.
        assertEquals(Arrays.asList((Object) null), BigQueryExecutor.toList(result(fields, nullField), Long.class));
        assertEquals(List.of(0L), BigQueryExecutor.toList(result(fields, nullField), long.class));
    }
}
