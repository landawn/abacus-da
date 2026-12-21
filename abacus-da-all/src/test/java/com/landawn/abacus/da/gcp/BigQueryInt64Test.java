package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedSet;
import java.util.Set;
import java.util.concurrent.atomic.DoubleAccumulator;
import java.util.concurrent.atomic.DoubleAdder;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.common.util.concurrent.AtomicDouble;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableDouble;
import com.landawn.abacus.util.MutableFloat;

/** Cross-checks Java numbers, client cells and text-encoded records against the field schema. */
class BigQueryInt64Test extends BigQueryExecutorTestSupport {
    private static final Field N = Field.of("n", StandardSQLTypeName.INT64);
    private static final Field TOTAL = Field.of("total", StandardSQLTypeName.INT64);
    private static final FieldList ROWS = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(N, TOTAL)));

    public record Scalar(Optional<Long> n) {
    }

    public record Longs(List<List<Long>> rows) {
    }

    public record Shorts(List<List<Optional<Short>>> rows) {
    }

    public record Integers(List<int[]> rows) {
    }

    public record Bytes(List<Byte[]> rows) {
    }

    public record Sets(List<Set<Long>> rows) {
    }

    public record ByName(List<Map<String, BigInteger>> rows) {
    }

    public record ByNumber(List<Map<Long, Optional<Long>>> rows) {
    }

    public record Fields(List<Long> items, Map<String, BigInteger> named, int[] counts) {
    }

    private static FieldValue cell(final Object value) {
        return FieldValue.of(FieldValue.Attribute.PRIMITIVE, value);
    }

    private static FieldValueList row(final FieldValue... cells) {
        return FieldValueList.of(List.of(cells));
    }

    private static FieldValueList records(final Object... records) {
        return row(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(records)));
    }

    @Test
    void mutableFloatsAreReadAtTheirBinaryValueWithoutRoundingTheLastDigits() {
        // Double.toString is a shortest round-trip representation. At this magnitude
        // its last decimal digits differ from those of the exact integer.
        final double value = Math.nextUp(0x1p60);
        final long expected = (1L << 60) + 256;
        final var sum = new DoubleAdder();
        sum.add(value);
        final var accumulator = new DoubleAccumulator(Double::sum, 0);
        accumulator.accumulate(value);
        for (final Number input : List.of(value, sum, accumulator, new AtomicDouble(value), MutableDouble.of(value))) {
            final var pair = List.of(input, Holder.of(input));
            assertEquals(List.of(List.of(expected, expected)), BigQueryExecutor.toEntity(ROWS, records(pair), Longs.class).rows());
            assertEquals(new Scalar(Optional.of(expected)), BigQueryExecutor.toEntity(FieldList.of(N), row(cell(input)), Scalar.class));
        }

        final var pair = List.of(MutableFloat.of(Math.nextUp(0x1p30f)), MutableDouble.of(Long.MIN_VALUE));
        assertEquals(List.of(List.of((1L << 30) + 128, Long.MIN_VALUE)), BigQueryExecutor.toEntity(ROWS, records(pair), Longs.class).rows());
        for (final Number invalid : List.of(MutableFloat.of(0x1p63f), MutableDouble.of(Math.nextDown(-0x1p63)), new AtomicDouble(Double.NaN))) {
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(FieldList.of(N), row(cell(invalid)), Scalar.class));
        }
    }

    @Test
    void wrappedCellsAreCheckedBeforeAnErasedOptionalAcceptsTheWrongType() throws Exception {
        final var fields = FieldList.of(N);
        final var input = row(cell(Optional.of(new BigDecimal("7.00"))));
        final var expected = new Scalar(Optional.of(7L));
        assertEquals(expected, BigQueryExecutor.toEntity(fields, input, Scalar.class));
        fixBqStubResult(fields, input);
        assertEquals(List.of(expected), BigQueryExecutor.toList(mockTableResult, Scalar.class));
        assertEquals(List.of(expected.n()), BigQueryExecutor.extractData(mockTableResult, Scalar.class).getColumn("n"));
        for (final Object invalid : List.of(Optional.of(1.5), Holder.of(BigInteger.ONE.shiftLeft(63)))) {
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(cell(invalid)), Scalar.class));
        }
    }

    @Test
    void repeatedCellsRetainTheirValuesInsideAndOutsideWrappers() {
        final var fields = FieldList.of(fixBqRepeatedField("items", StandardSQLTypeName.INT64));
        final var valid = records(Optional.of(cell(1L)), Holder.of(cell("2")), cell(Holder.of(3.0)));
        assertEquals(List.of(1L, 2L, 3L), BigQueryExecutor.toEntity(fields, valid, Fields.class).items());
        final var invalid = records(1L, Holder.of(cell(new BigDecimal("2.00000000000000001"))));
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, invalid, Fields.class));
    }

    @Test
    void namedAndPositionalStructsCheckTheNumberBeforeCallingTheContainerCodec() {
        final var fields = FieldList.of(Field.of("items", StandardSQLTypeName.STRUCT, N), Field.of("named", StandardSQLTypeName.STRUCT, N),
                Field.of("counts", StandardSQLTypeName.STRUCT, N));
        final var item = fixBqRecord(cell(new BigDecimal("17.00")));
        final var decoded = BigQueryExecutor.toEntity(fields, row(item, item, item), Fields.class);
        assertEquals(List.of(17L), decoded.items());
        assertEquals(Map.of("n", BigInteger.valueOf(17)), decoded.named());
        assertArrayEquals(new int[] { 17 }, decoded.counts());

        for (final Field field : fields) {
            for (final Object value : List.of(1.25, Optional.of(-1.5), BigInteger.ONE.shiftLeft(63))) {
                final var input = row(fixBqRecord(cell(value)));
                assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(FieldList.of(field), input, Fields.class));
            }
        }
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(ROWS, records(fixBqRecord(cell(1), cell(1.5))), Shorts.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(ROWS, records(List.of(1, cell(Holder.of(1.5)))), Integers.class));
    }

    @Test
    void aConvertedMapKeyStillIdentifiesTheFieldForIntegralConversion() {
        final var number = Field.of("01", StandardSQLTypeName.INT64);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(number)));
        final var named = Map.of("01", new BigDecimal("17.00"));
        final var convertedKey = Map.of(1L, Holder.of(new BigDecimal("17.00")));
        final var ready = Map.of(1L, Optional.of(17L));
        final var decoded = BigQueryExecutor.toEntity(fields, records(named, convertedKey, ready), ByNumber.class).rows();
        assertEquals(Collections.nCopies(3, ready), decoded);
        assertSame(ready, decoded.getLast());

        final var fraction = records(Map.of(1L, Optional.of(1.5)));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, fraction, ByNumber.class));
        final var other = Field.of("1", StandardSQLTypeName.STRING);
        final var ambiguous = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(other, number)));
        assertSame(ready, BigQueryExecutor.toEntity(ambiguous, records(ready), ByNumber.class).rows().getFirst());
        final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(ambiguous, records(convertedKey), ByNumber.class));
        assertTrue(error.getCause().getMessage().contains("No unique field"), error::getMessage);
    }

    @Test
    void encodedIntegerRecordsCheckDecimalsBeforeBuildingArraysSetsAndMaps() {
        final var rows = records("[1.00,2e1]", verifyCell("[1,20]"), Holder.of("[10e-1,20.0]"));
        assertEquals(Collections.nCopies(3, List.of(1L, 20L)), BigQueryExecutor.toEntity(ROWS, rows, Longs.class).rows());
        for (final int[] numbers : BigQueryExecutor.toEntity(ROWS, rows, Integers.class).rows()) {
            assertArrayEquals(new int[] { 1, 20 }, numbers);
        }
        assertEquals(List.of(Set.of(1L)), BigQueryExecutor.toEntity(ROWS, records("[1.00,1e0]"), Sets.class).rows());
        final var named = records("{\"total\":-9.223372036854775808e18, \"n\":9223372036854775807.0}", "{\"n\":1.00}");
        assertEquals(List.of(Map.of("n", BigInteger.valueOf(Long.MAX_VALUE), "total", BigInteger.valueOf(Long.MIN_VALUE)), Map.of("n", BigInteger.ONE)),
                BigQueryExecutor.toEntity(ROWS, named, ByName.class).rows());
        final var nulls = BigQueryExecutor.toEntity(ROWS, records("[-128, null]"), Bytes.class).rows();
        assertArrayEquals(new Byte[] { -128, null }, nulls.getFirst());
        assertEquals(List.of(List.of(Optional.of((short) 1), Optional.empty())), BigQueryExecutor.toEntity(ROWS, records("[1,null]"), Shorts.class).rows());
    }

    @Test
    void encodedRecordsRejectFractionsInt64OverflowAndNarrowingOverflow() {
        for (final String token : List.of("1.25", "-0.5", "1.00000000000000001", "1e-25", "9223372036854775808", "-9223372036854775809")) {
            for (final var type : List.of(Longs.class, Shorts.class, Integers.class, Bytes.class, Sets.class, ByName.class)) {
                final String input = type == ByName.class ? "{\"n\":" + token + "}" : "[1," + token + "]";
                final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(ROWS, records(input), type),
                        () -> type + " accepted " + input);
                assertTrue(error.getMessage().contains("rows[0]"), error::getMessage);
                assertTrue(error.getCause() instanceof ArithmeticException, error::toString);
            }
        }
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(ROWS, records("[0,128]"), Bytes.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(ROWS, records("[32768,0]"), Shorts.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(ROWS, records("[0,-2147483649]"), Integers.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(ROWS, records("{\"other\":1}"), ByName.class));
    }

    @Test
    void textAndNestedRecordsUseTheSchemaOfEachField() {
        final var amount = Field.of("total", StandardSQLTypeName.NUMERIC);
        final var struct = Field.of("items", StandardSQLTypeName.STRUCT, N, amount);
        final var fields = FieldList.of(struct);
        final var input = verifyCell("[1e0,2.00]");
        assertEquals(List.of(1L, 2L), BigQueryExecutor.toEntity(fields, row(input), Fields.class).items());
        final var bad = verifyCell("[1.25,2.00]");
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(bad), Fields.class));
        final var nested = FieldList.of(verifyRepeatedStruct("rows", fields));
        final var named = records(Map.of("items", Holder.of(input)));
        assertEquals(List.of(1L, 2L), BigQueryExecutor.toEntity(nested, named, Nested.class).rows().getFirst().items());
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(nested, records(Map.of("items", bad)), Nested.class));
    }

    public record Nested(List<Fields> rows) {
    }

    @Test
    void wrappedTextInAPrimitiveCellIsDecodedBeforeWrapperAssignment() {
        for (final Object value : List.of(Optional.of("7"), Holder.of("7"), Optional.of(Holder.of("7")), Holder.of(verifyCell("7")))) {
            final var input = row(cell(value));
            assertEquals(new Scalar(Optional.of(7L)), BigQueryExecutor.toEntity(FieldList.of(N), input, Scalar.class));
            final var held = BigQueryExecutor.toEntity(FieldList.of(N), input, Held.class);
            assertEquals(7L, held.n().value());
        }
        for (final String text : List.of("1.25", "not-a-number")) {
            final var input = row(cell(Optional.of(text)));
            assertThrows(NumberFormatException.class, () -> BigQueryExecutor.toEntity(FieldList.of(N), input, Scalar.class));
        }
        final var overflow = row(cell(Optional.of("9223372036854775808")));
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(FieldList.of(N), overflow, Scalar.class));
    }

    public record Held(Holder<Long> n) {
    }

    @Test
    void singletonRecordsUseTheSameRangeAndPrecisionChecksAsArrays() {
        final var one = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(N)));
        final var valid = records("7.0", "'7'", "7e0", "[7e0]", new BigDecimal("7.000"), verifyCell("7"));
        assertEquals(Collections.nCopies(6, List.of(7L)), BigQueryExecutor.toEntity(one, valid, Longs.class).rows());
        for (final int[] values : BigQueryExecutor.toEntity(one, valid, Integers.class).rows()) {
            assertArrayEquals(new int[] { 7 }, values);
        }
        for (final var input : List.of("1.5", "1.000000000000000001", "9223372036854775808", new BigDecimal("0.5"), "['']", "['1.5']")) {
            for (final var type : List.of(Longs.class, Shorts.class, Integers.class, Bytes.class, Sets.class)) {
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(one, records(input), type), () -> type + " accepted " + input);
            }
        }
    }

    @Test
    void missingTextAndMixedFractionsCannotSilentlyBecomeIntegers() {
        final var mixed = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(N, Field.of("total", StandardSQLTypeName.NUMERIC))));
        for (final String input : List.of("[1,]", "[1,\"\"]", "[1,2.5]", "[1.0,2.000000000000000001]", "[1,1e-400]")) {
            for (final var type : List.of(Longs.class, Shorts.class, Integers.class, Bytes.class, Sets.class)) {
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(mixed, records(input), type), () -> type + " accepted " + input);
            }
        }
        final String large = "{\"n\":1,\"total\":9223372036854775808.0}";
        final var expected = Map.of("n", BigInteger.ONE, "total", BigInteger.ONE.shiftLeft(63));
        assertEquals(List.of(expected), BigQueryExecutor.toEntity(mixed, records(large), ByName.class).rows());
    }

    public record Grouped(List<List<List<Long>>> rows) {
    }

    public record NamedGroups(List<Map<String, List<Long>>> rows) {
    }

    public record Box<T>(@Column(name = "n") T count) {
    }

    public record Boxes(List<Box<Optional<Long>>> rows) {
    }

    public record NestedBoxes(List<Box<Box<BigInteger>>> rows) {
    }

    @Test
    void nestedEncodedBeansUseTheInnerSchemaForAliasesAndRangeChecks() {
        // The same Java property is a STRUCT in the parent and an INT64 in the child.
        // The unused field has no corresponding Java property and must not shift that binding.
        final var child = Field.of("n", StandardSQLTypeName.STRUCT, Field.of("other", StandardSQLTypeName.STRING), N);
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(child)));
        final var input = records("{\"count\":{\"n\":9223372036854775807.0}}", "{\"n\":\"{\\\"count\\\":-9223372036854775808}\"}");
        final var expected = List.of(new Box<>(new Box<>(BigInteger.valueOf(Long.MAX_VALUE))), new Box<>(new Box<>(BigInteger.valueOf(Long.MIN_VALUE))));
        assertEquals(expected, BigQueryExecutor.toEntity(schema, input, NestedBoxes.class).rows());

        for (final String invalid : List.of("1.00000000000000001", "9223372036854775808", "-9223372036854775809")) {
            final var values = records("{\"n\":{\"count\":" + invalid + "}}");
            final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, values, NestedBoxes.class));
            assertTrue(error.getMessage().contains("rows[0]"), error::getMessage);
        }
    }

    public record RepeatedBoxes(List<Box<List<Long>>> rows) {
    }

    public record Formatted(@Column(name = "n") Long count, @JsonXmlField(numberFormat = "#,##0.00") Number total) {
    }

    public record Amounts(List<Formatted> rows) {
    }

    @Test
    void nestedStructNumbersAreCheckedBeforeTheOuterContainerIsBuilt() {
        final var numbers = Field.of("n", StandardSQLTypeName.STRUCT, N, TOTAL);
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(numbers)));
        final var pair = List.of(7L, 11L);
        final var input = verifyCell("[7.00,11e0]");
        final var group = records(fixBqRecord(input), "[[7e0,11.0]]", List.of(input));
        assertEquals(Collections.nCopies(3, List.of(pair)), BigQueryExecutor.toEntity(schema, group, Grouped.class).rows());
        final var named = records(fixBqRecord(input), "{\"n\":[7,11e0]}", Map.of("n", input));
        assertEquals(Collections.nCopies(3, Map.of("n", pair)), BigQueryExecutor.toEntity(schema, named, NamedGroups.class).rows());
        assertEquals(Collections.nCopies(3, new Box<>(pair)), BigQueryExecutor.toEntity(schema, named, RepeatedBoxes.class).rows());

        for (final String array : List.of("[7]", "[7,11,12]", "[7,1.1]", "[7,1.00000000000000001]", "[7,1e-300]")) {
            final boolean wrongWidth = array.equals("[7]") || array.equals("[7,11,12]");
            final Class<? extends RuntimeException> failure = wrongWidth ? IllegalArgumentException.class : ArithmeticException.class;
            final var client = records(fixBqRecord(verifyCell(array)));
            assertThrows(failure, () -> BigQueryExecutor.toEntity(schema, client, Grouped.class));
            for (final var row : List.of("[" + array + "]", List.of(verifyCell(array)))) {
                final var ex = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, records(row), Grouped.class));
                assertTrue(ex.getMessage().contains("rows[0]"), ex::getMessage);
                assertTrue(failure.isInstance(ex.getCause()), ex::toString);
            }
            for (final var type : List.of(NamedGroups.class, RepeatedBoxes.class)) {
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, records("{\"n\":" + array + "}"), type));
            }
        }
    }

    @Test
    void encodedBeanPropertiesHonorTheirAliasesFormatsAndGenericArguments() {
        final var amounts = records("{\"n\":7e0, \"total\":\"1,234.00\"}");
        assertEquals(List.of(new Formatted(7L, 1234L)), BigQueryExecutor.toEntity(ROWS, amounts, Amounts.class).rows());

        final var box = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(N)));
        final var input = records("{\"n\":7.00}", verifyCell("{\"n\":7e0}"), Holder.of("{\"n\":7}"));
        assertEquals(Collections.nCopies(3, new Box<>(Optional.of(7L))), BigQueryExecutor.toEntity(box, input, Boxes.class).rows());
        final var repeated = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64))));
        final var values = records("{\"n\":[7.0,11e0]}");
        assertEquals(List.of(new Box<>(List.of(7L, 11L))), BigQueryExecutor.toEntity(repeated, values, RepeatedBoxes.class).rows());
        for (final var bad : List.of("1.25", "1e-400", "9223372036854775808")) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(box, records("{\"n\":" + bad + "}"), Boxes.class));
            final var row = records("{\"n\":[7," + bad + "]}");
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(repeated, row, RepeatedBoxes.class));
        }
    }

    @Test
    void anEncodedObjectIsNeverReadInMapOrderAsAPositionalRow() {
        final var numbers = Field.of("n", StandardSQLTypeName.STRUCT, N, TOTAL);
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(numbers)));
        final var reversed = records("[{\"total\":11,\"n\":7}]");
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, reversed, Grouped.class));
        final var named = records("{\"n\":{\"total\":11,\"n\":7}}");
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, named, NamedGroups.class));
    }

    public record PrimitiveGroups(List<List<long[]>> rows) {
    }

    public record NestedArrays(List<int[][]> rows) {
    }

    public record IteratedValues(List<Box<Iterable<Long>>> rows) {
    }

    public record NamedIterables(Map<String, Iterable<Long>> named) {
    }

    @Test
    void primitiveArraysInClientStructsUseTheSchemaOfTheirNestedRecord() {
        final var pair = Field.of("n", StandardSQLTypeName.STRUCT, N, TOTAL);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(pair)));
        final var input = records(fixBqRecord(verifyCell("[7e0,11.00]")), "[[7.00,11e0]]", List.of("[7,11]"));
        final var lists = BigQueryExecutor.toEntity(fields, input, PrimitiveGroups.class).rows();
        final var arrays = BigQueryExecutor.toEntity(fields, input, NestedArrays.class).rows();
        assertEquals(3, arrays.size());
        assertEquals(3, lists.size());
        for (int i = 0; i < 3; i++) {
            assertArrayEquals(new long[] { 7L, 11L }, lists.get(i).getFirst());
            assertArrayEquals(new int[] { 7, 11 }, arrays.get(i)[0]);
        }
        final var bad = records(fixBqRecord(verifyCell("[7.1,11]")));
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, bad, PrimitiveGroups.class));
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, bad, NestedArrays.class));
    }

    @Test
    void encodedRepeatedFieldsCheckIterableElementsBeforeAssignment() {
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64))));
        final var input = records("{\"n\":[7.00,11e0]}");
        assertEquals(List.of(7L, 11L), BigQueryExecutor.toEntity(schema, input, IteratedValues.class).rows().getFirst().count());
        final var fraction = records("{\"n\":[7.125,11]}");
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, fraction, IteratedValues.class));
    }

    @Test
    void encodedScalarFieldsCheckInt64BeforeWrappingInAnIterable() {
        final var schema = FieldList.of(Field.of("named", StandardSQLTypeName.STRUCT, N));
        for (final String token : List.of("1.25", "9223372036854775808", "-9223372036854775809")) {
            final var input = row(verifyCell("{\"n\":" + token + "}"));
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(schema, input, NamedIterables.class), token);
        }

        final var exact = row(verifyCell("{\"n\":9.223372036854775807e18}"));
        assertEquals(Map.of("n", List.of(Long.MAX_VALUE)), BigQueryExecutor.toEntity(schema, exact, NamedIterables.class).named());
    }

    public record BigBoxes(List<Box<BigInteger>> rows) {
    }

    @Test
    void encodedBeanNamesResolveAgainstTheActualFieldBeforeTryingAnAlias() {
        final var columnName = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(N)));
        final var beanName = Field.of("count", StandardSQLTypeName.INT64);
        final var propertyName = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(beanName)));
        final var input = records("{\"n\":7e0}", "{\"count\":7.0}", "{\"n\":6,\"count\":5,\"n\":7}");
        final var expected = Collections.nCopies(3, new Box<>(Optional.of(7L)));
        for (final var fields : List.of(columnName, propertyName)) {
            assertEquals(expected, BigQueryExecutor.toEntity(fields, input, Boxes.class).rows());
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, records("{\"count\":7.25}"), Boxes.class));
        }

        final var both = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(N, Field.of("count", StandardSQLTypeName.NUMERIC))));
        final var big = BigInteger.ONE.shiftLeft(63);
        assertEquals(List.of(new Box<>(big)), BigQueryExecutor.toEntity(both, records("{\"count\":" + big + "}"), BigBoxes.class).rows());
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(both, records("{\"n\":" + big + "}"), BigBoxes.class));
    }

    @Test
    void nestedSingletonsAndQuotedArraysUseTheSameChecksAsExplicitArrays() {
        final var one = Field.of("n", StandardSQLTypeName.STRUCT, N);
        final var repeated = fixBqRepeatedField("n", StandardSQLTypeName.INT64);
        for (final Field member : List.of(N, one, repeated)) {
            final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(member)));
            final var valid = records("{\"n\":7e0}", "{\"n\":\"7\"}", "{\"n\":\"[7.0]\"}", "{\"n\":[7.0]}");
            assertEquals(Collections.nCopies(4, new Box<>(List.of(7L))), BigQueryExecutor.toEntity(schema, valid, RepeatedBoxes.class).rows());

            for (final String bad : List.of("1.25", "\"1.5\"", "\"[1.5]\"", "[1.000000000000000001]")) {
                final var input = records("{\"n\":" + bad + "}");
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, input, RepeatedBoxes.class), bad);
            }
        }
    }

    public record GroupedById(List<Map<Long, Optional<List<BigInteger>>>> rows) {
    }

    @Test
    void anInt64FieldCanFillOneNestedSlotInNamedAndPositionalRows() {
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(N)));
        final var client = fixBqRecord(cell(new BigDecimal("9223372036854775807.00")));
        final var expected = List.of(Long.MAX_VALUE);
        final var byIndex = records("[9223372036854775807.0]", "[[9223372036854775807.00]]", client);
        final var byName = records("{\"n\":9223372036854775807.0}", "{\"n\":[9223372036854775807.00]}", client);
        assertEquals(Collections.nCopies(3, List.of(expected)), BigQueryExecutor.toEntity(fields, byIndex, Grouped.class).rows());
        assertEquals(Collections.nCopies(3, Map.of("n", expected)), BigQueryExecutor.toEntity(fields, byName, NamedGroups.class).rows());
        assertEquals(Collections.nCopies(3, new Box<>(expected)), BigQueryExecutor.toEntity(fields, byName, RepeatedBoxes.class).rows());
        for (final String number : List.of("1.00000000000001", "1.5", "9223372036854775808")) {
            final var named = records("{\"n\":[" + number + "]}");
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, named, NamedGroups.class));
            final var positional = records("[" + number + "]");
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, positional, Grouped.class));
            final var invalid = records(fixBqRecord(cell(new BigDecimal(number))));
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, invalid, Grouped.class));
        }
    }

    @Test
    void aConvertedKeyIdentifiesTheRangeOfValuesInsideNestedOptionalCollections() {
        final var integer = Field.of("01", StandardSQLTypeName.INT64);
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(integer)));
        final var max = BigInteger.valueOf(Long.MAX_VALUE);
        final var valid = records(Map.of(1L, new BigDecimal(max).setScale(2)), "{\"01\":\"9223372036854775807\"}", "{\"01\":[9223372036854775807.00]}");
        assertEquals(Collections.nCopies(3, Map.of(1L, Optional.of(List.of(max)))), BigQueryExecutor.toEntity(schema, valid, GroupedById.class).rows());
        final var invalid = max.add(BigInteger.ONE);
        for (final Object input : List.of(Map.of(1L, invalid), "{\"01\":\"" + invalid + "\"}", "{\"01\":[" + invalid + "]}", Map.of(1L, 1.125))) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, records(input), GroupedById.class));
        }
        final var ambiguous = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(integer, Field.of("1", StandardSQLTypeName.NUMERIC))));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(ambiguous, records(Map.of(1L, max)), GroupedById.class));
    }

    public record NamedCount(Long myCount) {
    }

    public record Counts(List<NamedCount> rows) {
    }

    @Test
    void encodedRecordsReuseTheSameBeanNamesAsClientRows() {
        for (final var name : List.of("my_count", "myCount")) {
            final var column = Field.of(name, StandardSQLTypeName.INT64);
            final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(column)));
            final var input = records("{\"myCount\":7.0}", "{\"my_count\":7e0}", "{\"MY_COUNT\":7}", fixBqRecord(verifyCell("7")));
            assertEquals(Collections.nCopies(4, new NamedCount(7L)), BigQueryExecutor.toEntity(schema, input, Counts.class).rows());
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, records("{\"myCount\":1.5}"), Counts.class));
        }
    }

    @Test
    void nestedEncodedStructsRejectBareIterablesAndMissingIntegerText() {
        final var one = Field.of("n", StandardSQLTypeName.STRUCT, N);
        final var schema = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(one)));
        for (final var source : List.of(fixBqRecord(fixBqRecord(verifyCell("1"))), "{\"n\":[1]}", "{\"n\":1.1}", "{\"n\":\"[1.1]\"}")) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, records(source), IteratedValues.class));
        }
        for (final var source : List.of("{\"n\":\"\"}", "{\"n\":\"null\"}", "{\"n\":\"1e0\"}", "{\"n\":\"[1,]\"}")) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, records(source), RepeatedBoxes.class));
        }
        assertEquals(List.of(new Box<>(List.of(7L))), BigQueryExecutor.toEntity(schema, records("{\"n\":7e0}"), RepeatedBoxes.class).rows());
    }

    @Test
    void aNumericScalarInASingleFieldStructIsStillCheckedInsideRepeatedValues() {
        final var nested = verifyRepeatedStruct("n", FieldList.of(N));
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(nested)));
        final var values = records("{\"n\":[7e0,11.00]}");
        assertEquals(List.of(new Box<>(List.of(7L, 11L))), BigQueryExecutor.toEntity(fields, values, RepeatedBoxes.class).rows());
        for (final var input : List.of("1.5", "1e-400", "9223372036854775808", "\"\"")) {
            final var row = records("{\"n\":[1," + input + "]}");
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, row, RepeatedBoxes.class));
        }
        final var pair = verifyRepeatedStruct("n", FieldList.of(N, TOTAL));
        final var wider = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(pair)));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(wider, values, RepeatedBoxes.class));
    }

    public record FormattedCount<T>(@JsonXmlField(numberFormat = "#,##0.00") T n) {
    }

    public record FormattedLongs(List<FormattedCount<Long>> rows) {
    }

    public record FormattedBytes(List<FormattedCount<Byte>> rows) {
    }

    public record FormattedBig(List<FormattedCount<BigInteger>> rows) {
    }

    public record FormattedOptionals(List<FormattedCount<Optional<Long>>> rows) {
    }

    public record Percentage(@JsonXmlField(numberFormat = "0%") Long n) {
    }

    public record Percentages(List<Percentage> rows) {
    }

    private static Object[] formattedRecords(final String text) {
        return new Object[] { "{\"n\":\"" + text + "\"}", Map.of("n", text), fixBqRecord(verifyCell(text)), fixBqRecord(cell(Optional.of(text))),
                Map.of("n", Holder.of(text)) };
    }

    @Test
    void groupedNumbersAreCheckedBeforeFormattedPropertiesAreNarrowed() {
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(N)));
        final var valid = records(formattedRecords("1,234.00"));
        assertEquals(Collections.nCopies(5, new FormattedCount<>(1234L)), BigQueryExecutor.toEntity(fields, valid, FormattedLongs.class).rows());
        assertEquals(Collections.nCopies(5, new FormattedCount<>(Optional.of(1234L))),
                BigQueryExecutor.toEntity(fields, valid, FormattedOptionals.class).rows());
        final var max = records(formattedRecords("9,223,372,036,854,775,807.00"));
        assertEquals(Collections.nCopies(5, new FormattedCount<>(BigInteger.valueOf(Long.MAX_VALUE))),
                BigQueryExecutor.toEntity(fields, max, FormattedBig.class).rows());
        assertEquals(List.of(new FormattedCount<>(null)), BigQueryExecutor.toEntity(fields, records("{\"n\":null}"), FormattedLongs.class).rows());

        for (final String number : List.of("1.125", "1,234.000000000000000001", "9,223,372,036,854,775,808.00")) {
            for (final var type : List.of(FormattedLongs.class, FormattedBytes.class, FormattedBig.class, FormattedOptionals.class)) {
                final var cells = formattedRecords(number);
                // Check each representation independently. A bad first record must
                // not hide unchecked later records in the same batch.
                for (final Object cell : cells) {
                    final Class<? extends RuntimeException> error = cell instanceof FieldValue ? ArithmeticException.class : IllegalArgumentException.class;
                    assertThrows(error, () -> BigQueryExecutor.toEntity(fields, records(cell), type), () -> type + " accepted " + number);
                }
            }
        }
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, records(formattedRecords("128.00")), FormattedBytes.class));
        for (final String token : List.of("1.5", "1.0000000000000000001", "9223372036854775808")) {
            final var values = records("{\"n\":" + token + "}");
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, values, FormattedBig.class));
        }
    }

    @Test
    void integerChecksFollowPercentScaling() {
        final var fields = FieldList.of(N);
        assertEquals(new Percentage(1L), BigQueryExecutor.toEntity(fields, row(verifyCell("100%")), Percentage.class));
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(verifyCell("25%")), Percentage.class));
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(cell(Optional.of("25%"))), Percentage.class));

        final var repeated = FieldList.of(verifyRepeatedStruct("rows", fields));
        // An unquoted JSON number is already numeric. Both spellings of the
        // formatted text must be scaled before checking integer precision.
        final var valid = records("{\"n\":1e0}", "{\"n\":\"100%\"}", "{\"n\":100%}");
        assertEquals(Collections.nCopies(3, new Percentage(1L)), BigQueryExecutor.toEntity(repeated, valid, Percentages.class).rows());
        for (final String invalid : List.of("0.25", "\"25%\"", "25%")) {
            final var input = records("{\"n\":" + invalid + "}");
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(repeated, input, Percentages.class));
        }
    }

    public record Single(Optional<List<Long>> n) {
    }

    public record SingleSet(SequencedSet<Long> n) {
    }

    public record SingleByte(Byte[] n) {
    }

    public record Decimals(Set<Number> n) {
    }

    @Test
    void jsonSetMembersKeepTheirSignificantScale() {
        final var fields = FieldList.of(Field.of("n", StandardSQLTypeName.JSON));
        final var result = BigQueryExecutor.toEntity(fields, row(cell("[1.0,1.00,1.00]")), Decimals.class);
        assertEquals(Set.of(1d, new BigDecimal("1.00")), result.n());
    }

    public record ScalarBig(BigInteger n) {
    }

    public record WrappedBig(Optional<BigInteger> n) {
    }

    public record Binary(ByteBuffer n) {
    }

    public record BufferList(List<ByteBuffer> n) {
    }

    public record BufferSet(Set<ByteBuffer> n) {
    }

    public record BufferArray(ByteBuffer[] n) {
    }

    public record WrappedBuffers(Optional<List<ByteBuffer>> n) {
    }

    public record BufferOptions(List<Optional<ByteBuffer>> n) {
    }

    public record BufferFields(Map<String, List<ByteBuffer>> named) {
    }

    public record NestedBig(ScalarBig n) {
    }

    @Test
    void scalarBigIntegersUseTheSameInt64RangeAsContainerMembers() {
        final var fields = FieldList.of(N);
        for (final String invalid : List.of("9223372036854775808", "-9223372036854775809", "1.25")) {
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(cell(invalid)), ScalarBig.class));
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(cell(invalid)), WrappedBig.class));
        }
        assertEquals(BigInteger.valueOf(Long.MAX_VALUE), BigQueryExecutor.toEntity(fields, row(cell("9.223372036854775807e18")), ScalarBig.class).n());
        assertEquals(Optional.of(BigInteger.valueOf(Long.MIN_VALUE)),
                BigQueryExecutor.toEntity(fields, row(cell("-9223372036854775808")), WrappedBig.class).n());
    }

    @Test
    void emptyScalarInt64TextKeepsTheNullableBigIntegerConventions() {
        final var fields = FieldList.of(N);
        assertNull(BigQueryExecutor.toEntity(fields, row(cell("")), ScalarBig.class).n());
        assertEquals(Optional.empty(), BigQueryExecutor.toEntity(fields, row(cell("")), WrappedBig.class).n());
        assertThrows(NumberFormatException.class, () -> BigQueryExecutor.toEntity(fields, row(cell(" ")), ScalarBig.class));
        assertThrows(NumberFormatException.class, () -> BigQueryExecutor.toEntity(fields, row(cell("invalid")), WrappedBig.class));
    }

    @Test
    void onlyBinaryAndTextColumnsSupplyBase64Buffers() {
        for (final var kind : List.of(StandardSQLTypeName.INT64, StandardSQLTypeName.BOOL)) {
            final var fields = FieldList.of(Field.of("n", kind));
            final var value = cell(kind == StandardSQLTypeName.BOOL ? "true" : "123");
            for (final var type : List.of(Binary.class, BufferList.class, BufferSet.class, BufferArray.class, WrappedBuffers.class, BufferOptions.class)) {
                final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, row(value), type), type.getName());
                assertTrue(error.getMessage().contains("Base64"), error.getMessage());
            }
            final var nested = FieldList.of(Field.of("named", StandardSQLTypeName.STRUCT, fields.get(0)));
            for (final var record : List.of(fixBqRecord(value), cell("{\"n\":" + value.getValue() + "}"))) {
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(nested, row(record), BufferFields.class));
            }
        }
        final var expected = ByteBuffer.wrap(new byte[] { 65 });
        for (final var kind : List.of(StandardSQLTypeName.STRING, StandardSQLTypeName.BYTES, StandardSQLTypeName.JSON)) {
            final var fields = FieldList.of(Field.of("n", kind));
            final String text = kind == StandardSQLTypeName.JSON ? "\"QQ==\"" : "QQ==";
            final var input = row(cell(text));
            assertEquals(expected, BigQueryExecutor.toEntity(fields, input, Binary.class).n());
            assertEquals(List.of(expected), BigQueryExecutor.toEntity(fields, input, BufferList.class).n());
            assertEquals(Set.of(expected), BigQueryExecutor.toEntity(fields, input, BufferSet.class).n());
            assertArrayEquals(new ByteBuffer[] { expected }, BigQueryExecutor.toEntity(fields, input, BufferArray.class).n());
            assertEquals(Optional.of(List.of(expected)), BigQueryExecutor.toEntity(fields, input, WrappedBuffers.class).n());
            assertEquals(List.of(Optional.of(expected)), BigQueryExecutor.toEntity(fields, input, BufferOptions.class).n());
        }
    }

    @Test
    void suppliedStructKeysMustBeStringFieldNames() {
        final var fields = FieldList.of(Field.of("n", StandardSQLTypeName.STRUCT, N));
        for (final Object invalid : new Object[] { null, 1 }) {
            final var values = row(cell(Collections.singletonMap(invalid, "1")));
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, values, NestedBig.class));
        }
    }

    public record SingleBig(BigInteger[] n) {
    }

    public record SingleNested(List<Optional<List<Long>>> n) {
    }

    @Test
    void aSingleNumberIsCheckedAtTheDeclaredIntegerSlotInsideAContainer() {
        final var fields = FieldList.of(N);
        final var max = new BigDecimal("9223372036854775807.00");
        final var expected = List.of(Long.MAX_VALUE);
        for (final Object value : List.of(max, Optional.of(max), Holder.of(cell(max)))) {
            final var input = row(cell(value));
            assertEquals(Optional.of(expected), BigQueryExecutor.toEntity(fields, input, Single.class).n());
            assertEquals(Set.of(Long.MAX_VALUE), BigQueryExecutor.toEntity(fields, input, SingleSet.class).n());
            assertEquals(List.of(Optional.of(expected)), BigQueryExecutor.toEntity(fields, input, SingleNested.class).n());
            assertArrayEquals(new BigInteger[] { BigInteger.valueOf(Long.MAX_VALUE) }, BigQueryExecutor.toEntity(fields, input, SingleBig.class).n());
        }
        assertArrayEquals(new Byte[] { -128 }, BigQueryExecutor.toEntity(fields, row(cell(-128.0)), SingleByte.class).n());
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(cell(128)), SingleByte.class));

        for (final var type : List.of(Single.class, SingleSet.class, SingleByte.class, SingleBig.class, SingleNested.class)) {
            for (final Object value : List.of(1.5d, new BigDecimal("1.00000000000000001"), BigInteger.ONE.shiftLeft(63))) {
                assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(cell(value)), type), type::getSimpleName);
            }
        }
    }

    @Test
    void textualInt64CellsAreCheckedBeforeConstructingContainers() {
        final var fields = FieldList.of(N);
        final var max = row(cell("9.223372036854775807e18"));
        assertEquals(Optional.of(List.of(Long.MAX_VALUE)), BigQueryExecutor.toEntity(fields, max, Single.class).n());
        assertArrayEquals(new BigInteger[] { BigInteger.valueOf(Long.MIN_VALUE), BigInteger.TEN },
                BigQueryExecutor.toEntity(fields, row(cell("[-9223372036854775808,1e1]")), SingleBig.class).n());
        assertEquals(List.of(Optional.of(List.of(1L, 2L))), BigQueryExecutor.toEntity(fields, row(cell("[[1.00,2]]")), SingleNested.class).n());
        assertEquals(Set.of(7L), BigQueryExecutor.toEntity(fields, row(cell("7")), SingleSet.class).n());
        assertArrayEquals(new Byte[] { -128, 127 }, BigQueryExecutor.toEntity(fields, row(cell("[-128,127]")), SingleByte.class).n());
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(cell("128")), SingleByte.class));

        for (final Class<?> type : List.of(Single.class, SingleSet.class, SingleBig.class, SingleNested.class, InheritedValues.class)) {
            for (final String token : List.of("1.25", "1.00000000000000001", "9223372036854775808", "-9223372036854775809", "[1,2.5]")) {
                assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(cell(token)), type), type.getSimpleName() + " " + token);
            }
        }
    }

    @Test
    void eachRepeatedScalarCanSupplyItsOwnNestedSingleton() {
        final var fields = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64));
        final var max = new BigDecimal("9223372036854775807.00");
        final var values = records(cell(max), Holder.of(7.0), Optional.of(cell(-11)));
        final var expected = List.of(Optional.of(List.of(Long.MAX_VALUE)), Optional.of(List.of(7L)), Optional.of(List.of(-11L)));
        assertEquals(expected, BigQueryExecutor.toEntity(fields, values, SingleNested.class).n());
        final var fraction = records(cell(1L), Holder.of(cell(new BigDecimal("1.00000000000000001"))));
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, fraction, SingleNested.class));
        assertEquals(List.of(Optional.of(List.of(10L)), Optional.of(List.of(2L, 3L))),
                BigQueryExecutor.toEntity(fields, records(cell("1e1"), "[2,3.0]"), SingleNested.class).n());
        for (final String invalid : List.of("1.25", "9223372036854775808")) {
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, records(cell(invalid)), SingleNested.class));
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, records(cell(invalid)), SingleBig.class));
        }
    }

    public record WrappedArray(Optional<Byte[]> n) {
    }

    public record WrappedLongs(Holder<long[]> n) {
    }

    @Test
    void aWrappedArrayReceivesItsDeclaredComponentTypeAfterRepeatedConversion() throws Exception {
        final var values = new Object[] { 1L, 2L, 127L, -128L };
        final var expected = new Byte[] { 1, 2, 127, -128 };
        final var repeated = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64));
        for (final var input : List.of(cell(values), cell(Optional.of(values)), cell(Holder.of(values)), cell(new long[] { 1, 2, 127, -128 }))) {
            final var row = row(input);
            final var result = BigQueryExecutor.toEntity(repeated, row, WrappedArray.class);
            assertArrayEquals(expected, result.n().orElseThrow());
            fixBqStubResult(repeated, row);
            final var dataset = BigQueryExecutor.extractData(mockTableResult, WrappedArray.class);
            assertArrayEquals(expected, dataset.<Optional<Byte[]>> getColumn("n").getFirst().orElseThrow());
        }
        assertArrayEquals(new Object[] { 1L, 2L, 127L, -128L }, values);
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(repeated, row(cell(new Object[] { 127L, 128L })), WrappedArray.class));
    }

    @Test
    void primitiveAndBoxedSequencesAreValidatedBeforeTheArrayIsWrapped() {
        final var repeated = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64));
        final double large = Math.nextDown(0x1p63);
        final long[] expected = { 0L, (long) large };
        for (final var schema : List.of(FieldList.of(N), repeated)) {
            for (final Object values : List.of(new double[] { -0.0, large }, new Object[] { -0.0, large }, List.of(cell(-0.0), cell(large)))) {
                final var input = row(cell(values));
                assertArrayEquals(expected, BigQueryExecutor.toEntity(schema, input, WrappedLongs.class).n().value());
                assertEquals(Optional.of(List.of(0L, (long) large)), BigQueryExecutor.toEntity(schema, input, Single.class).n());
            }

            for (final Object values : List.of(new double[] { 1, 1.5 }, new float[] { -0.25f }, new Object[] { 1L, Math.nextUp(1.0) })) {
                assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(schema, row(cell(values)), WrappedLongs.class));
            }
        }
    }

    @Test
    void primitiveRecordMembersKeepTheirBinaryPrecisionAtEachDepth() {
        final float large = Math.nextUp(0x1p30f);
        final var fields = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(N)));
        final var expected = List.of(List.of(List.of((long) large)));
        assertEquals(expected, BigQueryExecutor.toEntity(fields, records(new float[] { large }), Grouped.class).rows());
        final var nested = records(List.of(new float[] { large }));
        assertEquals(expected, BigQueryExecutor.toEntity(fields, nested, Grouped.class).rows());
        final var primitives = BigQueryExecutor.toEntity(fields, nested, PrimitiveGroups.class).rows();
        assertArrayEquals(new long[] { (long) large }, primitives.getFirst().getFirst());
        final var converted = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("01", StandardSQLTypeName.INT64))));
        final var mapped = records(Map.of(1L, new float[] { large }));
        assertEquals(List.of(Map.of(1L, Optional.of(List.of(BigInteger.valueOf((long) large))))),
                BigQueryExecutor.toEntity(converted, mapped, GroupedById.class).rows());

        final var fractional = new double[] { Math.nextUp(1.0) };
        for (final Object value : List.of(fractional, List.of(fractional))) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, records(value), Grouped.class));
        }
        final var bad = records(Map.of(1L, fractional));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(converted, bad, GroupedById.class));
    }

    public static final class LongValues extends ArrayList<Long> {
        private static final long serialVersionUID = 1L;
    }

    public record InheritedValues(LongValues n) {
    }

    @Test
    void singletonConversionRetainsTheConcreteCollectionAndItsInheritedIntegerType() {
        final var schema = FieldList.of(N);
        for (final long boundary : new long[] { Long.MIN_VALUE, Long.MAX_VALUE }) {
            final var values = BigQueryExecutor.toEntity(schema, row(cell(BigInteger.valueOf(boundary))), InheritedValues.class).n();
            assertEquals(LongValues.class, values.getClass());
            assertEquals(List.of(boundary), values);
        }
        for (final Number invalid : List.of(BigInteger.ONE.shiftLeft(63), BigInteger.valueOf(Long.MIN_VALUE).subtract(BigInteger.ONE), new BigDecimal("1.5"))) {
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(schema, row(cell(invalid)), InheritedValues.class));
        }
    }

    public static final class Tree<T> extends ArrayList<Tree<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public record Hierarchy(Tree<Long> n) {
    }

    public static final class Recursive<T extends Recursive<T>> extends ArrayList<T> {
        private static final long serialVersionUID = 1L;
    }

    public record BoundedHierarchy(Recursive<?> n) {
    }

    @Test
    void selfBoundedCollectionRejectsAnIntegerDuringRowMapping() {
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(FieldList.of(N), row(cell(7)), BoundedHierarchy.class));
    }

    @Test
    void singletonPromotionRejectsAnExpandingCollectionType() {
        final var input = row(cell(7));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(FieldList.of(N), input, Hierarchy.class));
    }

    public record TwoNames(@Column(name = "UPC") BigInteger first, @Column(name = "upc") BigInteger second) {
    }

    public record Codes(List<TwoNames> rows) {
    }

    @Test
    void aCaseInsensitiveSchemaLookupCannotSupplyAnUnrelatedProperty() {
        final var lower = Field.of("upc", StandardSQLTypeName.INT64);
        final var upper = Field.of("UPC", StandardSQLTypeName.NUMERIC);
        final var onlyLower = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(lower)));
        final var both = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(upper, lower)));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(onlyLower, records("{\"UPC\":7}"), Codes.class));
        final var big = BigInteger.ONE.shiftLeft(63);
        final var values = records("{\"upc\":7,\"UPC\":" + big + "}");
        assertEquals(List.of(new TwoNames(big, BigInteger.valueOf(7))), BigQueryExecutor.toEntity(both, values, Codes.class).rows());
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(both, records("{\"upc\":" + big + "}"), Codes.class));
    }

    public record RepeatedBigIntegers(List<BigInteger> values) {
    }

    public record RepeatedOptionalBigIntegers(List<Optional<BigInteger>> values) {
    }

    @Test
    void repeatedInt64BigIntegerTreatsEmptyStringLikeNullAndOptionalEmpty() {
        final FieldList fields = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.INT64));
        final FieldValueList input = FieldValueList.of(List.of(fixBqRepeated(verifyCell("42"), verifyCell(""), verifyCell(null))), fields);

        assertEquals(Arrays.asList(BigInteger.valueOf(42L), null, null), BigQueryExecutor.toEntity(fields, input, RepeatedBigIntegers.class).values());
        assertEquals(List.of(Optional.of(BigInteger.valueOf(42L)), Optional.empty(), Optional.empty()),
                BigQueryExecutor.toEntity(fields, input, RepeatedOptionalBigIntegers.class).values());

        final String overflow = BigInteger.ONE.shiftLeft(63).toString();
        assertThrows(ArithmeticException.class,
                () -> BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(fixBqRepeated(verifyCell(overflow))), fields), RepeatedBigIntegers.class));
        assertThrows(ArithmeticException.class,
                () -> BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(fixBqRepeated(verifyCell("1.5"))), fields), RepeatedBigIntegers.class));
    }
}
