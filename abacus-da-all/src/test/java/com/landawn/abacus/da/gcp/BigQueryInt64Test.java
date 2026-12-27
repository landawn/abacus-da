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

    public record WholeNumbers(List<Long> longs, Set<Integer> integers, Optional<List<Optional<Short>>> shorts, List<List<BigInteger>> nested,
            Map<String, List<Long>> named) {
    }

    @Test
    void aCollectionOfIntegersRejectsTheFractionOfAnyScalarCell() {
        for (final StandardSQLTypeName type : List.of(StandardSQLTypeName.FLOAT64, StandardSQLTypeName.NUMERIC, StandardSQLTypeName.BIGNUMERIC,
                StandardSQLTypeName.STRING, StandardSQLTypeName.TIMESTAMP)) {
            final var fields = FieldList.of(Field.of("longs", type), Field.of("integers", type), Field.of("shorts", type), Field.of("nested", type),
                    Field.of("named", StandardSQLTypeName.STRUCT, Field.of("n", type)));
            for (final var sample : Map.of("2.0", 2, "-7", -7, "1e3", 1000, "0.0", 0).entrySet()) {
                final int number = sample.getValue();
                final var cell = cell(sample.getKey());
                final var expected = new WholeNumbers(List.of((long) number), Set.of(number), Optional.of(List.of(Optional.of((short) number))),
                        List.of(List.of(BigInteger.valueOf(number))), Map.of("n", List.of((long) number)));
                assertEquals(expected, BigQueryExecutor.toEntity(fields, row(cell, cell, cell, cell, fixBqRecord(cell)), WholeNumbers.class), type.name());
            }
            for (final String text : List.of("1.5", "-0.5", "1704164645.123456")) {
                for (final Field field : fields) {
                    final var input = row(field.getSubFields() == null ? cell(text) : fixBqRecord(cell(text)));
                    assertThrows(NumberFormatException.class, () -> BigQueryExecutor.toEntity(FieldList.of(field), input, WholeNumbers.class),
                            () -> type + " " + field.getName() + " " + text);
                }
            }
        }

        // Several numbers in one text cell, and values beyond a long.
        final var text = FieldList.of(Field.of("longs", StandardSQLTypeName.STRING));
        for (final String numbers : List.of("[2.0,3]", "2.0, 3")) {
            assertEquals(List.of(2L, 3L), BigQueryExecutor.toEntity(text, row(cell(numbers)), WholeNumbers.class).longs());
        }
        for (final String numbers : List.of("[1.5,2]", "1.5, 2", " 1.5")) {
            assertThrows(NumberFormatException.class, () -> BigQueryExecutor.toEntity(text, row(cell(numbers)), WholeNumbers.class), numbers);
        }
        final var nested = FieldList.of(Field.of("nested", StandardSQLTypeName.STRING));
        final String wide = "99999999999999999999";
        assertEquals(List.of(List.of(new BigInteger(wide))), BigQueryExecutor.toEntity(nested, row(cell(wide)), WholeNumbers.class).nested());
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(nested, row(cell("1e999999999")), WholeNumbers.class));
        // A JSON column keeps the rules of the JSON reader.
        final var json = FieldList.of(Field.of("longs", StandardSQLTypeName.JSON));
        assertEquals(List.of(1L), BigQueryExecutor.toEntity(json, row(cell("[1.5]")), WholeNumbers.class).longs());
    }

    public record NestedWholeNumbers(List<Long>[] array, List<List<Long>> lists, Optional<List<Long>>[] wrapped, Long[] longs) {
    }

    public record GroupedNumbers(@JsonXmlField(numberFormat = "#,##0") List<Long> numbers) {
    }

    @Test
    void exponentNotationIsConvertedAtEachIntegerSlotBeforeTheJsonRoundTrip() {
        for (final StandardSQLTypeName source : List.of(StandardSQLTypeName.NUMERIC, StandardSQLTypeName.STRING, StandardSQLTypeName.FLOAT64)) {
            final var fields = FieldList.of(Field.of("array", source), fixBqRepeatedField("lists", source), fixBqRepeatedField("wrapped", source),
                    fixBqRepeatedField("longs", source));
            final var result = BigQueryExecutor.toEntity(fields, row(cell("[[1e3,20e-1],[3.0]]"), fixBqRepeated(cell("1e3"), cell("[2E3,4]")),
                    fixBqRepeated(cell("[-2e+3]"), cell(null)), fixBqRepeated(cell("2e3"), cell("3.0"))), NestedWholeNumbers.class);
            assertArrayEquals(new List<?>[] { List.of(1000L, 2L), List.of(3L) }, result.array());
            assertEquals(List.of(List.of(1000L), List.of(2000L, 4L)), result.lists());
            assertArrayEquals(new Optional<?>[] { Optional.of(List.of(-2000L)), Optional.empty() }, result.wrapped());
            assertArrayEquals(new Long[] { 2000L, 3L }, result.longs());
        }
        final var text = FieldList.of(Field.of("longs", StandardSQLTypeName.STRING));
        for (final String input : List.of("[2e3,4]", "2e3,4", "[\"2e3\",4]")) {
            assertEquals(List.of(2000L, 4L), BigQueryExecutor.toEntity(text, row(cell(input)), WholeNumbers.class).longs());
        }
        for (final String input : List.of("[15e-1,2]", "15e-1,2", "[2,\"15e-1\"]")) {
            assertThrows(NumberFormatException.class, () -> BigQueryExecutor.toEntity(text, row(cell(input)), WholeNumbers.class));
        }
        assertEquals(List.of(0L), BigQueryExecutor.toEntity(text, row(cell("[0e401]")), WholeNumbers.class).longs());
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(text, row(cell("[1e19]")), WholeNumbers.class));
        final var wide = FieldList.of(Field.of("nested", StandardSQLTypeName.STRING));
        assertEquals(List.of(List.of(BigInteger.TEN.pow(30))), BigQueryExecutor.toEntity(wide, row(cell("[[1e30]]")), WholeNumbers.class).nested());
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(wide, row(cell("[[1e999999999]]")), WholeNumbers.class));
    }

    @Test
    void listsOfIntegersInsideAnArrayOrRepeatedColumnRejectAFraction() {
        for (final StandardSQLTypeName type : List.of(StandardSQLTypeName.FLOAT64, StandardSQLTypeName.NUMERIC, StandardSQLTypeName.STRING)) {
            final var fields = FieldList.of(Field.of("array", type), fixBqRepeatedField("lists", type), fixBqRepeatedField("wrapped", type),
                    Field.of("longs", type));
            final var whole = cell("2.0");
            final var result = BigQueryExecutor.toEntity(fields, row(whole, fixBqRepeated(whole, cell("3")), fixBqRepeated(whole), cell("2")),
                    NestedWholeNumbers.class);
            assertArrayEquals(new List<?>[] { List.of(2L) }, result.array());
            assertEquals(List.of(List.of(2L), List.of(3L)), result.lists());
            assertArrayEquals(new Optional<?>[] { Optional.of(List.of(2L)) }, result.wrapped());
            assertArrayEquals(new Long[] { 2L }, result.longs());

            for (final String text : List.of("1.5", "15e-1")) {
                for (final Field field : fields) {
                    final var input = row(field.getMode() == Field.Mode.REPEATED ? fixBqRepeated(cell("1"), cell(text)) : cell(text));
                    assertThrows(NumberFormatException.class, () -> BigQueryExecutor.toEntity(FieldList.of(field), input, NestedWholeNumbers.class),
                            () -> type + " " + field.getName() + " " + text);
                }
            }
        }
        final var text = FieldList.of(Field.of("array", StandardSQLTypeName.STRING), fixBqRepeatedField("lists", StandardSQLTypeName.STRING));
        final var encoded = BigQueryExecutor.toEntity(text, row(cell("[[1,2],[3]]"), fixBqRepeated(cell("[1,2.0]"), cell(null))), NestedWholeNumbers.class);
        assertArrayEquals(new List<?>[] { List.of(1L, 2L), List.of(3L) }, encoded.array());
        assertEquals(java.util.Arrays.asList(List.of(1L, 2L), null), encoded.lists());
        assertThrows(NumberFormatException.class,
                () -> BigQueryExecutor.toEntity(text, row(cell("[[1,2],[3]]"), fixBqRepeated(cell("[1,2.5]"))), NestedWholeNumbers.class));
    }

    @Test
    void aFormattedNumericCellIsReadWithItsNumberFormat() {
        final var fields = FieldList.of(Field.of("numbers", StandardSQLTypeName.NUMERIC));
        assertEquals(List.of(1234L), BigQueryExecutor.toEntity(fields, row(cell("1,234")), GroupedNumbers.class).numbers());
    }

    public record IterableNumbers(Iterable<Long> numbers) {
    }

    @Test
    void anIterableOfIntegersRejectsTheFractionOfAScalarCell() {
        for (final StandardSQLTypeName type : List.of(StandardSQLTypeName.NUMERIC, StandardSQLTypeName.STRING)) {
            final var fields = FieldList.of(Field.of("numbers", type));
            assertEquals(List.of(2L, 3L), BigQueryExecutor.toEntity(fields, row(cell("[2.0,3]")), IterableNumbers.class).numbers());
            assertThrows(NumberFormatException.class, () -> BigQueryExecutor.toEntity(fields, row(cell("[1.5,2]")), IterableNumbers.class));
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
        // String cell on INT64 invokes isIntegralSequence(Tree<Long>) -> singletonTarget == null (L1474)
        assertThrows(RuntimeException.class, () -> BigQueryExecutor.toEntity(FieldList.of(N), row(cell("7")), Hierarchy.class));
        // String array cell on INT64 targeting Iterable<Long> covers targetClass == Iterable.class (L3848)
        assertEquals(List.of(1L, 2L), BigQueryExecutor.toEntity(FieldList.of(N), row(cell("[1,2]")), IterableInt64Holder.class).n());
    }

    public record IterableInt64Holder(Iterable<Long> n) {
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

    public record NonIntegralContainers(List<String> flat, List<List<String>> nested, String[][] matrix) {
    }

    public record RepeatedNonIntegralLists(List<List<String>> n) {
    }

    public record RepeatedNestedLongArrays(List<Long[]> n) {
    }

    public record AllIntegralTargets(long pLong, Long bLong, int pInt, Integer bInt, short pShort, Short bShort, byte pByte, Byte bByte, BigInteger big) {
    }

    public record FormattedBigIntBean(@JsonXmlField(numberFormat = "#,##0") BigInteger plain,
            @JsonXmlField(numberFormat = "#,##0") Optional<BigInteger> wrapped, @JsonXmlField(numberFormat = "#,##0.00") Double decimal,
            @JsonXmlField(numberFormat = "#,##0") List<Long> formattedList, @JsonXmlField(numberFormat = "#,##0") Map<String, Long> formattedMap) {
    }

    public record EncodedFormattedHolder(FormattedBigIntBean bean) {
    }

    public record PlainNumberArrays(long[] longs, int[] ints, double[] doubles, float[] floats, short[] shorts, boolean[] bools, Long[] boxedLongs,
            Integer[] boxedInts, Double[] boxedDoubles, Float[] boxedFloats, String[] strings, List<Long> listLongs, List<Integer> listInts,
            List<Double> listDoubles, List<Float> listFloats) {
    }

    public record WrappedPlainStructs(List<Optional<List<Long>>> longLists, List<Optional<List<String>>> stringLists, List<List<Double>> doubleLists,
            List<List<Boolean>> boolLists) {
    }

    public record EncodedNumericBigInt(BigInteger n) {
    }

    public record EncodedNumericBigIntHolder(List<EncodedNumericBigInt> rows) {
    }

    public record StructManualNumbers(Map<String, Long> longs, Map<String, String> texts) {
    }

    public record SuppliedScalarTargets(BigDecimal decimal, String text, Boolean flag, int primitiveInt, int[] intArray, double[] doubleArray, byte[] bytes) {
    }

    @Test
    void nonIntegralSingletonTargetsFallbackCleanlyForScalarAndRepeatedInt64() throws Exception {
        final FieldList scalarFields = FieldList.of(Field.of("flat", StandardSQLTypeName.INT64), Field.of("nested", StandardSQLTypeName.INT64),
                Field.of("matrix", StandardSQLTypeName.INT64));
        final FieldValueList scalarRow = FieldValueList.of(List.of(cell(7L), cell(8L), cell(9L)), scalarFields);
        final NonIntegralContainers containers = BigQueryExecutor.toEntity(scalarFields, scalarRow, NonIntegralContainers.class);
        assertEquals(List.of("7"), containers.flat());
        assertEquals(List.of(List.of("8")), containers.nested());
        assertArrayEquals(new String[][] { { "9" } }, containers.matrix());

        // Class-only queryForSingleValue (declaredType == null) for Long[] vs String[] on INT64
        final FieldList oneInt = FieldList.of(N);
        fixBqStubResult(oneInt, FieldValueList.of(List.of(cell(42L)), oneInt));
        assertArrayEquals(new Long[] { 42L }, executor.queryForSingleValue(Long[].class, "SELECT n FROM t").orElseThrow());
        assertArrayEquals(new String[] { "42" }, executor.queryForSingleValue(String[].class, "SELECT n FROM t").orElseThrow());
        fixBqStubResult(oneInt, FieldValueList.of(List.of(cell("[1,2]")), oneInt));
        assertArrayEquals(new Long[] { 1L, 2L }, executor.queryForSingleValue(Long[].class, "SELECT n FROM t").orElseThrow());
        assertArrayEquals(new String[] { "[1,2]" }, executor.queryForSingleValue(String[].class, "SELECT n FROM t").orElseThrow());

        // REPEATED INT64 into List<List<String>> (singleton=true, integralSequence=false) and List<Long[]> with null element
        final FieldList repeatedFields = FieldList.of(fixBqRepeatedField("n", StandardSQLTypeName.INT64));
        final RepeatedNonIntegralLists repStr = BigQueryExecutor.toEntity(repeatedFields,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(cell(5L), cell(null)))), repeatedFields),
                RepeatedNonIntegralLists.class);
        assertEquals(Arrays.asList(List.of("5"), null), repStr.n());

        final RepeatedNestedLongArrays repArr = BigQueryExecutor.toEntity(repeatedFields,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(cell(11L), cell(null)))), repeatedFields),
                RepeatedNestedLongArrays.class);
        assertArrayEquals(new Long[] { 11L }, repArr.n().get(0));
        assertNull(repArr.n().get(1));

        // Supplied Number on INT64 into List<String> / String[] via readSuppliedValue
        final FieldValueList suppliedNonIntegral = FieldValueList.of(List.of(cell(Optional.of(7L)), cell(Optional.of(8L)), cell(Optional.of(9L))),
                scalarFields);
        final NonIntegralContainers suppliedResult = BigQueryExecutor.toEntity(scalarFields, suppliedNonIntegral, NonIntegralContainers.class);
        assertEquals(List.of("7"), suppliedResult.flat());
        assertEquals(List.of(List.of("8")), suppliedResult.nested());
        assertArrayEquals(new String[][] { { "9" } }, suppliedResult.matrix());
    }

    @Test
    void allIntegralTargetTypesAndFormattedBigIntegerBranches() {
        final FieldList fields = FieldList.of(Field.of("p_long", StandardSQLTypeName.INT64), Field.of("b_long", StandardSQLTypeName.INT64),
                Field.of("p_int", StandardSQLTypeName.INT64), Field.of("b_int", StandardSQLTypeName.INT64), Field.of("p_short", StandardSQLTypeName.INT64),
                Field.of("b_short", StandardSQLTypeName.INT64), Field.of("p_byte", StandardSQLTypeName.INT64), Field.of("b_byte", StandardSQLTypeName.INT64),
                Field.of("big", StandardSQLTypeName.INT64));
        final FieldValueList values = FieldValueList
                .of(List.of(cell(1L), cell(2L), cell(3), cell(4), cell((short) 5), cell((short) 6), cell((byte) 7), cell((byte) 8), cell("")), fields);
        final AllIntegralTargets targets = BigQueryExecutor.toEntity(fields, values, AllIntegralTargets.class);
        assertEquals(1L, targets.pLong());
        assertEquals(2L, targets.bLong());
        assertEquals(3, targets.pInt());
        assertEquals(4, targets.bInt());
        assertEquals((short) 5, targets.pShort());
        assertEquals((short) 6, targets.bShort());
        assertEquals((byte) 7, targets.pByte());
        assertEquals((byte) 8, targets.bByte());
        assertNull(targets.big());

        // Formatted BigInteger / Optional<BigInteger> / Double / array / object in both direct and encoded STRUCT reads
        final FieldList fmtSubFields = FieldList.of(Field.of("plain", StandardSQLTypeName.INT64), Field.of("wrapped", StandardSQLTypeName.INT64),
                Field.of("decimal", StandardSQLTypeName.INT64), Field.of("formatted_list", StandardSQLTypeName.INT64),
                Field.of("formatted_map", StandardSQLTypeName.JSON));
        final FieldValueList directRow = FieldValueList.of(List.of(cell(null), cell("1,000"), cell("25"), cell(null), cell(null)), fmtSubFields);
        final FormattedBigIntBean direct = BigQueryExecutor.toEntity(fmtSubFields, directRow, FormattedBigIntBean.class);
        assertNull(direct.plain());
        assertEquals(Optional.of(BigInteger.valueOf(1000L)), direct.wrapped());
        assertEquals(25.0, direct.decimal());

        // BigInteger with numberFormat on NUMERIC (non-INT64) column
        final FieldList numericFmtFields = FieldList.of(Field.of("plain", StandardSQLTypeName.NUMERIC));
        final FormattedBigIntBean numericDirect = BigQueryExecutor.toEntity(numericFmtFields, FieldValueList.of(List.of(cell("2,500")), numericFmtFields),
                FormattedBigIntBean.class);
        assertEquals(BigInteger.valueOf(2500L), numericDirect.plain());

        // Encoded STRUCT bean with formatted properties: bare Double on INT64, array input, object input
        final FieldList structFields = FieldList.of(fixBq2Struct("bean", fmtSubFields));
        final FieldValueList encodedRow = FieldValueList.of(
                List.of(cell("{\"plain\":\"1,200\",\"wrapped\":\"3,400\",\"decimal\":12,\"formattedList\":[4,5],\"formattedMap\":{\"a\":6}}")), structFields);
        final FormattedBigIntBean encoded = BigQueryExecutor.toEntity(structFields, encodedRow, EncodedFormattedHolder.class).bean();
        assertEquals(BigInteger.valueOf(1200L), encoded.plain());
        assertEquals(Optional.of(BigInteger.valueOf(3400L)), encoded.wrapped());
        assertEquals(12.0, encoded.decimal());
        assertEquals(List.of(4L, 5L), encoded.formattedList());
        assertEquals(Map.of("a", 6L), encoded.formattedMap());

        // Encoded NUMERIC BigInteger with both quoted and unquoted tokens exceeding Long.MAX_VALUE
        final BigInteger huge = BigInteger.ONE.shiftLeft(80);
        final FieldList numericRows = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("n", StandardSQLTypeName.NUMERIC))));
        final List<EncodedNumericBigInt> decoded = BigQueryExecutor
                .toEntity(numericRows, records("{\"n\":\"" + huge + "\"}", "{\"n\":" + huge + "}"), EncodedNumericBigIntHolder.class)
                .rows();
        assertEquals(List.of(new EncodedNumericBigInt(huge), new EncodedNumericBigInt(huge)), decoded);
    }

    @Test
    void plainNumberFastPathAndFallbackCoverAllNumericTypesAndSpellings() throws Exception {
        final FieldList fields = FieldList.of(fixBqRepeatedField("longs", StandardSQLTypeName.INT64), fixBqRepeatedField("ints", StandardSQLTypeName.INT64),
                fixBqRepeatedField("doubles", StandardSQLTypeName.FLOAT64), fixBqRepeatedField("floats", StandardSQLTypeName.FLOAT64),
                fixBqRepeatedField("shorts", StandardSQLTypeName.INT64), fixBqRepeatedField("bools", StandardSQLTypeName.BOOL),
                fixBqRepeatedField("boxed_longs", StandardSQLTypeName.INT64), fixBqRepeatedField("boxed_ints", StandardSQLTypeName.INT64),
                fixBqRepeatedField("boxed_doubles", StandardSQLTypeName.FLOAT64), fixBqRepeatedField("boxed_floats", StandardSQLTypeName.FLOAT64),
                fixBqRepeatedField("strings", StandardSQLTypeName.STRING), fixBqRepeatedField("list_longs", StandardSQLTypeName.INT64),
                fixBqRepeatedField("list_ints", StandardSQLTypeName.INT64), fixBqRepeatedField("list_doubles", StandardSQLTypeName.FLOAT64),
                fixBqRepeatedField("list_floats", StandardSQLTypeName.FLOAT64));
        final FieldValueList validRow = FieldValueList.of(List.of(fixBqRepeated(cell("-1"), cell("2")), fixBqRepeated(cell("-3"), cell("4")),
                fixBqRepeated(cell("-1.5"), cell("2e-1"), cell("3E+1")), fixBqRepeated(cell("1.25"), cell("-2.5")), fixBqRepeated(cell("7"), cell("8")),
                fixBqRepeated(cell("true"), cell("false")), fixBqRepeated(cell("10"), cell(null)), fixBqRepeated(cell("20"), cell(null)),
                fixBqRepeated(cell("1.5"), cell(null)), fixBqRepeated(cell("2.5"), cell(null)), fixBqRepeated(cell("a"), cell(null)),
                fixBqRepeated(cell("100"), cell(null)), fixBqRepeated(cell("200")), fixBqRepeated(cell("3.5")), fixBqRepeated(cell("4.5"))), fields);
        final PlainNumberArrays parsed = BigQueryExecutor.toEntity(fields, validRow, PlainNumberArrays.class);
        assertArrayEquals(new long[] { -1L, 2L }, parsed.longs());
        assertArrayEquals(new int[] { -3, 4 }, parsed.ints());
        assertArrayEquals(new double[] { -1.5, 0.2, 30.0 }, parsed.doubles());
        assertArrayEquals(new float[] { 1.25f, -2.5f }, parsed.floats());
        assertArrayEquals(new short[] { 7, 8 }, parsed.shorts());
        assertArrayEquals(new boolean[] { true, false }, parsed.bools());
        assertArrayEquals(new Long[] { 10L, null }, parsed.boxedLongs());
        assertArrayEquals(new Integer[] { 20, null }, parsed.boxedInts());
        assertArrayEquals(new Double[] { 1.5, null }, parsed.boxedDoubles());
        assertArrayEquals(new Float[] { 2.5f, null }, parsed.boxedFloats());
        assertArrayEquals(new String[] { "a", null }, parsed.strings());
        assertEquals(Arrays.asList(100L, null), parsed.listLongs());
        assertEquals(List.of(200), parsed.listInts());
        assertEquals(List.of(3.5), parsed.listDoubles());
        assertEquals(List.of(4.5f), parsed.listFloats());

        // Trigger plainNumber fallback branches: trailing '.', mid-string '-', '+' sign, non-decimal '.', float NaN, overflow
        final FieldList fallbackFields = FieldList.of(fixBqRepeatedField("ints", StandardSQLTypeName.INT64),
                fixBqRepeatedField("doubles", StandardSQLTypeName.FLOAT64), fixBqRepeatedField("floats", StandardSQLTypeName.FLOAT64));
        final FieldValueList fallbackRow = FieldValueList
                .of(List.of(fixBqRepeated(cell("+5")), fixBqRepeated(cell("1."), cell("NaN")), fixBqRepeated(cell("2.5e1"), cell("Infinity"))), fallbackFields);
        final PlainNumberArrays fallback = BigQueryExecutor.toEntity(fallbackFields, fallbackRow, PlainNumberArrays.class);
        assertArrayEquals(new int[] { 5 }, fallback.ints());
        assertEquals(1.0, fallback.doubles()[0]);
        assertTrue(Double.isNaN(fallback.doubles()[1]));
        assertEquals(25.0f, fallback.floats()[0]);
        assertTrue(Float.isInfinite(fallback.floats()[1]));

        // Schema-less REPEATED -> short[] (hits field == null at convertRepeatedValue)
        final FieldValueList schemaless = FieldValueList.of(List.of(fixBqRepeated(cell("3"), cell("4"))));
        when(mockTableResult.getSchema()).thenReturn(null);
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getValues()).thenReturn(List.of(schemaless));
        when(mockBigQuery.query(any(com.google.cloud.bigquery.QueryJobConfiguration.class))).thenReturn(mockTableResult);
        assertArrayEquals(new short[] { 3, 4 }, executor.queryForSingleValue(short[].class, "SELECT x FROM t").orElseThrow());
    }

    @Test
    void readPlainStructCoversNumericArrayTypesWrappedTargetsAndNonIntegralArrays() {
        final FieldList fields = FieldList.of(verifyRepeatedStruct("long_lists", FieldList.of(N, TOTAL)),
                verifyRepeatedStruct("string_lists", FieldList.of(Field.of("a", StandardSQLTypeName.STRING), Field.of("b", StandardSQLTypeName.STRING))),
                verifyRepeatedStruct("double_lists", FieldList.of(Field.of("x", StandardSQLTypeName.FLOAT64), Field.of("y", StandardSQLTypeName.FLOAT64))),
                verifyRepeatedStruct("bool_lists", FieldList.of(Field.of("p", StandardSQLTypeName.BOOL), Field.of("q", StandardSQLTypeName.BOOL))));
        final FieldValueList input = FieldValueList.of(List.of(
                FieldValue.of(FieldValue.Attribute.REPEATED,
                        Arrays.asList(new long[] { 1L, 2L }, new int[] { 3, 4 }, new short[] { 5, 6 }, new byte[] { 7, 8 }, new double[] { 9.0, 10.0 },
                                new float[] { 11.0f, 12.0f }, "[13,14]")),
                FieldValue.of(FieldValue.Attribute.REPEATED, List.of("[\"u\",\"v\"]")),
                FieldValue.of(FieldValue.Attribute.REPEATED, List.of(new int[] { 1, 2 })),
                FieldValue.of(FieldValue.Attribute.REPEATED, List.of(new boolean[] { true, false }))), fields);

        final WrappedPlainStructs result = BigQueryExecutor.toEntity(fields, input, WrappedPlainStructs.class);
        assertEquals(List.of(Optional.of(List.of(1L, 2L)), Optional.of(List.of(3L, 4L)), Optional.of(List.of(5L, 6L)), Optional.of(List.of(7L, 8L)),
                Optional.of(List.of(9L, 10L)), Optional.of(List.of(11L, 12L)), Optional.of(List.of(13L, 14L))), result.longLists());
        assertEquals(List.of(Optional.of(List.of("u", "v"))), result.stringLists());
        assertEquals(List.of(List.of(1.0, 2.0)), result.doubleLists());
        assertEquals(List.of(List.of(true, false)), result.boolLists());
    }

    @Test
    void manualNumbersInStructsAndSuppliedScalarsCoverDirectAndNumericByteConversions() {
        // typedStructElementType manual Number on INT64 vs FLOAT64 with Map<String, Long> and Map<String, String>
        final FieldList structFields = FieldList.of(
                fixBq2Struct("longs", FieldList.of(Field.of("i", StandardSQLTypeName.INT64), Field.of("f", StandardSQLTypeName.FLOAT64))),
                fixBq2Struct("texts", FieldList.of(Field.of("i", StandardSQLTypeName.INT64), Field.of("f", StandardSQLTypeName.FLOAT64))));
        final FieldValueList structRow = FieldValueList.of(List.of(fixBqRecord(cell(10L), cell(20.0)), fixBqRecord(cell(11L), cell(21.5))), structFields);
        final StructManualNumbers structNums = BigQueryExecutor.toEntity(structFields, structRow, StructManualNumbers.class);
        assertEquals(Map.of("i", 10L, "f", 20L), structNums.longs());
        assertEquals(Map.of("i", "11", "f", "21.5"), structNums.texts());

        // Supplied scalar conversions: Short/Byte/Integer/Long -> BigDecimal/String/Boolean, primitive int on STRUCT, primitive arrays, numericByte Character & errors
        final FieldList scalarFields = FieldList.of(Field.of("decimal", StandardSQLTypeName.INT64), Field.of("text", StandardSQLTypeName.STRING),
                Field.of("flag", StandardSQLTypeName.BOOL), fixBq2Struct("primitive_int", FieldList.of(Field.of("v", StandardSQLTypeName.INT64))),
                fixBqRepeatedField("int_array", StandardSQLTypeName.INT64), fixBqRepeatedField("double_array", StandardSQLTypeName.FLOAT64),
                Field.of("bytes", StandardSQLTypeName.BYTES));
        final FieldValueList supplied = FieldValueList.of(List.of(cell(Optional.of((short) 12)), cell(Optional.of((byte) 9)), cell(Optional.of(Boolean.TRUE)),
                cell(Optional.of(42L)), cell(Optional.of(new Object[] { 1L, 2L })), cell(Optional.of(List.of(1.5, 2.5))), cell(List.of('A', "66", (byte) 67))),
                scalarFields);
        final SuppliedScalarTargets out = BigQueryExecutor.toEntity(scalarFields, supplied, SuppliedScalarTargets.class);
        assertEquals(BigDecimal.valueOf(12), out.decimal());
        assertEquals("9", out.text());
        assertEquals(Boolean.TRUE, out.flag());
        assertEquals(42, out.primitiveInt());
        assertArrayEquals(new int[] { 1, 2 }, out.intArray());
        assertArrayEquals(new double[] { 1.5, 2.5 }, out.doubleArray());
        assertArrayEquals(new byte[] { 65, 66, 67 }, out.bytes());

        // Non-numeric scalar conversions via readSuppliedValue: char / int[] / Map -> String, and numericByte rejecting Map/Iterable/Object[]
        final FieldList textOnly = FieldList.of(Field.of("text", StandardSQLTypeName.STRING));
        assertEquals("Z",
                BigQueryExecutor.toEntity(textOnly, FieldValueList.of(List.of(cell(Optional.of('Z'))), textOnly), SuppliedScalarTargets.class).text());
        assertEquals("[1, 2]",
                BigQueryExecutor.toEntity(textOnly, FieldValueList.of(List.of(cell(Optional.of(new int[] { 1, 2 }))), textOnly), SuppliedScalarTargets.class)
                        .text());
        assertEquals(com.landawn.abacus.util.N.toJson(Map.of("k", 1)),
                BigQueryExecutor.toEntity(textOnly, FieldValueList.of(List.of(cell(Optional.of(Map.of("k", 1)))), textOnly), SuppliedScalarTargets.class)
                        .text());

        final FieldList bytesOnly = FieldList.of(Field.of("bytes", StandardSQLTypeName.BYTES));
        for (final Object invalidByte : List.of(Map.of("a", 1), List.of(1), new Object[] { 1 })) {
            assertThrows(IllegalArgumentException.class,
                    () -> BigQueryExecutor.toEntity(bytesOnly, FieldValueList.of(List.of(cell(List.of(invalidByte))), bytesOnly), SuppliedScalarTargets.class));
        }

        // Non-REPEATED INT64 with Object[] -> int[] and double[]
        final FieldList scalarIntArr = FieldList.of(Field.of("int_array", StandardSQLTypeName.INT64), Field.of("double_array", StandardSQLTypeName.INT64));
        final SuppliedScalarTargets nonRepArr = BigQueryExecutor.toEntity(scalarIntArr,
                FieldValueList.of(List.of(cell(Optional.of(new Object[] { 3L, 4L })), cell(Optional.of(new double[] { 5.0, 6.0 }))), scalarIntArr),
                SuppliedScalarTargets.class);
        assertArrayEquals(new int[] { 3, 4 }, nonRepArr.intArray());
        assertArrayEquals(new double[] { 5.0, 6.0 }, nonRepArr.doubleArray());
    }
}
