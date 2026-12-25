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
import java.nio.file.Path;
import java.time.Instant;
import java.util.AbstractList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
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
import com.landawn.abacus.util.u.Nullable;

class BigQuerySuppliedIterableTest extends BigQueryExecutorTestSupport {
    private static final FieldList JSON = FieldList.of(Field.of("values", StandardSQLTypeName.JSON));
    private static final FieldList REPEATED = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.JSON));

    public record Numbers(Iterable<Long> values) {
    }

    public record Untyped(List<Object> values) {
    }

    public record Wrapped(Optional<Iterable<Long>> values) {
    }

    public record Rows(List<Iterable<Long>> values) {
    }

    public record Groups(List<Optional<Iterable<Long>>> values) {
    }

    public record Sets(Set<Iterable<Long>> values) {
    }

    public record Maps(Map<String, Iterable<Long>> values) {
    }

    public record ArraysOfNumbers(Iterable<Long>[] values) {
    }

    private static Iterable<Object> once(final Object... values) {
        return new Iterable<>() {
            boolean opened;

            @Override
            public java.util.Iterator<Object> iterator() {
                if (opened) {
                    throw new AssertionError("Iterable read twice");
                }
                opened = true;
                return Arrays.asList(values).iterator();
            }
        };
    }

    private static FieldValueList row(final Object value) {
        return FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, value)));
    }

    private static FieldValueList repeated(final Object... values) {
        return FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(values))));
    }

    @Test
    void nestedIterableSingletonsCheckTheInnermostInt64() {
        final var fields = FieldList.of(Field.of("values", StandardSQLTypeName.INT64));
        for (final Object value : List.of(1.25d, new BigDecimal("1.00000000000000001"), 0x1p63, "1.25", "[[1.25]]")) {
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(value), Rows.class));
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(value), Groups.class));
        }
        for (final Object value : List.of(10.0d, "1e1", "[[10]]")) {
            assertEquals(List.of(List.of(10L)), BigQueryExecutor.toEntity(fields, row(value), Rows.class).values());
            assertEquals(List.of(Optional.of(List.of(10L))), BigQueryExecutor.toEntity(fields, row(value), Groups.class).values());
        }
    }

    @Test
    void primitiveNumericArraysUseTheDeclaredIterableElementType() {
        final var repeated = fixBqRepeatedField("values", StandardSQLTypeName.INT64);
        final var fields = FieldList.of(repeated);
        final var nested = FieldList.of(Field.of("values", StandardSQLTypeName.STRUCT, repeated));
        for (final Object values : List.of(new int[] { 1, 2 }, new long[] { 1, 2 }, new double[] { 1, 2 }, new Integer[] { 1, 2 }, List.of(1, 2))) {
            assertEquals(List.of(1L, 2L), BigQueryExecutor.toEntity(fields, row(values), Numbers.class).values());
            assertEquals(Optional.of(List.of(1L, 2L)), BigQueryExecutor.toEntity(fields, row(values), Wrapped.class).values());
            assertEquals(Map.of("values", List.of(1L, 2L)), BigQueryExecutor.toEntity(nested, row(Map.of("values", values)), Maps.class).values());
        }
        assertEquals(List.of(), BigQueryExecutor.toEntity(fields, row(new int[0]), Numbers.class).values());
        for (final double bad : new double[] { 1.25, 0x1p63 }) {
            // A top-level numeric conversion reports arithmetic failures directly.
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(fields, row(new double[] { 1, bad }), Numbers.class));
        }
    }

    @Test
    void oneShotValuesCanBeReadAgainAfterMapping() throws Exception {
        final var typed = BigQueryExecutor.toEntity(JSON, row(once(1L, 2L)), Numbers.class);
        assertIterableEquals(List.of(1L, 2L), typed.values());
        assertIterableEquals(List.of(1L, 2L), typed.values());
        assertIterableEquals(List.of(), BigQueryExecutor.toEntity(JSON, row(once()), Numbers.class).values());

        final var expected = Optional.of(Arrays.asList(1L, null, 3L));
        assertEquals(expected, BigQueryExecutor.toEntity(JSON, row(once(1, null, "3")), Wrapped.class).values());
        fixBqStubResult(JSON, row(once("1", null, 3L)));
        assertEquals(expected, BigQueryExecutor.toList(mockTableResult, Wrapped.class).getFirst().values());
        fixBqStubResult(JSON, row(once(1L, null, "3")));
        assertEquals(List.of(expected), BigQueryExecutor.extractData(mockTableResult, Wrapped.class).getColumn("values"));
    }

    @Test
    void repeatedValuesCanMixIteratorsClientCellsAndJsonText() {
        final var input = repeated(once("1", 2), fixBqRepeated(verifyCell("3"), verifyCell("4")), "[5,6]",
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, once("7", "8")));
        assertEquals(List.of(List.of(1L, 2L), List.of(3L, 4L), List.of(5L, 6L), List.of(7L, 8L)),
                BigQueryExecutor.toEntity(REPEATED, input, Rows.class).values());

        final var groups = repeated(Optional.of(once("2")), null, Optional.empty(), verifyCell("[3,4]"));
        assertEquals(List.of(Optional.of(List.of(2L)), Optional.empty(), Optional.empty(), Optional.of(List.of(3L, 4L))),
                BigQueryExecutor.toEntity(REPEATED, groups, Groups.class).values());
    }

    @Test
    void decodingPreservesSuppliedArraysSetsAndMaps() {
        final var source = List.of("1", "2");
        final var array = new Iterable<?>[] { source };
        final var set = new LinkedHashSet<>(List.of(source));
        final var map = new LinkedHashMap<>(Map.of("a", source));
        final var result = List.of(1L, 2L);
        assertEquals(result, BigQueryExecutor.toEntity(JSON, row(array), ArraysOfNumbers.class).values()[0]);
        assertEquals(Set.of(result), BigQueryExecutor.toEntity(JSON, row(set), Sets.class).values());
        assertEquals(Map.of("a", result), BigQueryExecutor.toEntity(JSON, row(map), Maps.class).values());
        assertSame(source, array[0]);
        assertSame(source, set.getFirst());
        assertSame(source, map.get("a"));
        assertEquals(Map.of("k", result), BigQueryExecutor.toEntity(JSON, row(Map.of("k", once(1L, "2"))), Maps.class).values());
    }

    @Test
    void aLaterBadValueLeavesEarlierArrayElementsIntact() {
        final var first = List.of("1");
        final var array = new Iterable<?>[] { first, List.of("not a number") };
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(JSON, row(array), ArraysOfNumbers.class));
        assertSame(first, array[0]);
        final var input = repeated(once(1, 2), verifyCell("3"));
        final var error = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(REPEATED, input, Rows.class));
        assertTrue(error.getMessage().contains("values[1]"), error.getMessage());
    }

    public record Times(List<Iterable<Instant>> values) {
    }

    public record Blobs(Iterable<ByteBuffer> values) {
    }

    @Test
    void numericJsonEpochsAndNativeCellsKeepTheirOwnUnitsAndBytes() {
        assertEquals(List.of(List.of(Instant.ofEpochMilli(1), Instant.ofEpochMilli(2))),
                BigQueryExecutor.toEntity(REPEATED, repeated(List.of(1L, 2)), Times.class).values());
        final var timestamp = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.TIMESTAMP));
        assertEquals(List.of(List.of(Instant.ofEpochSecond(1, 1000))), BigQueryExecutor.toEntity(timestamp, repeated(once("1.000001")), Times.class).values());

        final var buffer = ByteBuffer.wrap(new byte[] { 1, 2 }).asReadOnlyBuffer();
        final var bytes = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.BYTES));
        final var result = BigQueryExecutor.toEntity(bytes, row(once(buffer, "AQI=", verifyCell("AQI="))), Blobs.class);
        assertIterableEquals(List.of(buffer, buffer, buffer), result.values());
        assertSame(buffer, result.values().iterator().next());
        assertEquals(0, buffer.position());
    }

    @Test
    void repeatedColumnsUseTheSameElementDecoderForListsArraysSetsAndIterators() {
        final var integers = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.INT64));
        for (final Object input : List.of(List.of(1, "2", 3L), new Object[] { 1, "2", 3L }, new LinkedHashSet<>(List.of(1, "2", 3L)), once(1, "2", 3L))) {
            assertEquals(Optional.of(List.of(1L, 2L, 3L)), BigQueryExecutor.toEntity(integers, row(input), Wrapped.class).values());
        }
        assertEquals(Optional.of(List.of(1L, 2L)), BigQueryExecutor.toEntity(integers, row(Optional.of(once(1, verifyCell("2")))), Wrapped.class).values());

        // A repeated JSON field contains separate cells. A scalar cell cannot supply a missing array dimension.
        for (final Object input : List.of(List.of(1), new Object[] { 1 }, Set.of(1), once(1))) {
            assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(REPEATED, row(input), Rows.class));
        }
    }

    public record Binaries(Iterable<byte[]> values) {
    }

    public record BinaryLists(List<Optional<ByteBuffer>> values) {
    }

    @Test
    void manualBinaryValuesWorkInEitherRepresentationWithoutMovingTheSource() {
        final var bytes = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.BYTES));
        final byte[] data = { 1, 2 };
        final var source = ByteBuffer.allocateDirect(4).put(new byte[] { 8, 1, 2, 9 }).flip().position(1).limit(3).asReadOnlyBuffer();
        final ByteBuffer expected = ByteBuffer.wrap(data);
        for (final Object input : List.of(List.of(data, source, "AQI="), once(data, source, verifyCell("AQI=")),
                new Object[] { verifyCell("AQI="), data, source })) {
            assertIterableEquals(List.of(expected, expected, expected), BigQueryExecutor.toEntity(bytes, row(input), Blobs.class).values());
        }
        final var row = repeated(source, FieldValue.of(FieldValue.Attribute.PRIMITIVE, data), "AQI=");
        final var arrays = BigQueryExecutor.toEntity(bytes, row, Binaries.class).values().iterator();
        assertArrayEquals(data, arrays.next());
        assertSame(data, arrays.next());
        assertArrayEquals(data, arrays.next());
        assertEquals(List.of(Optional.of(expected), Optional.of(expected), Optional.of(expected)),
                BigQueryExecutor.toEntity(bytes, row, BinaryLists.class).values());
        final var manual = BigQueryExecutor.toEntity(bytes, row(once(expected, data, verifyCell("AQI="))), BinaryLists.class);
        assertEquals(List.of(Optional.of(expected), Optional.of(expected), Optional.of(expected)), manual.values());
        assertSame(source, BigQueryExecutor.toEntity(REPEATED, repeated(source), Blobs.class).values().iterator().next());
        final var wrapped = BigQueryExecutor.toEntity(REPEATED, repeated(Optional.of(source), Optional.of(data)), BinaryLists.class);
        assertEquals(List.of(Optional.of(expected), Optional.of(expected)), wrapped.values());
        assertSame(source, wrapped.values().getFirst().orElseThrow());
        assertEquals(1, source.position());
        assertEquals(3, source.limit());
    }

    private static List<Object> sequentialList(final Object... items) {
        final Iterable<Object> values = once(items);
        return new AbstractList<>() {
            @Override
            public Object get(final int index) {
                throw new AssertionError("Expected sequential reads");
            }

            @Override
            public int size() {
                return items.length;
            }

            @Override
            public java.util.Iterator<Object> iterator() {
                return values.iterator();
            }
        };
    }

    @Test
    void detectingDecodedBytesDoesNotTraverseTheOriginalListTwice() {
        final var data = ByteBuffer.wrap(new byte[] { 1, 2 });
        final var result = BigQueryExecutor.toEntity(REPEATED, row(sequentialList(data, null)), Blobs.class);
        assertIterableEquals(Arrays.asList(data, null), result.values());
    }

    @Test
    void repeatedNumbersKeepTheirPrefixWhenTheFastPathEncountersAManualValue() {
        final var fields = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.INT64));
        final var values = sequentialList(verifyCell("1"), 2L, verifyCell("3"));
        assertIterableEquals(List.of(1L, 2L, 3L), BigQueryExecutor.toEntity(fields, row(values), Numbers.class).values());
    }

    @Test
    void repeatedRecordsAreValidatedDuringTheOnlyTraversal() {
        final var fields = FieldList.of(verifyRepeatedStruct("values", FieldList.of(Field.of("n", StandardSQLTypeName.INT64))));
        final var values = sequentialList(fixBqRecord(verifyCell("1")), fixBqRecord(verifyCell("2")));
        assertEquals(List.of(Map.of("n", "1"), Map.of("n", "2")), BigQueryExecutor.toEntity(fields, row(values), Untyped.class).values());
    }

    @Test
    void binarySequencesWithoutASchemaKeepRemainingBytesAndDecodeText() throws Exception {
        final byte[] bytes = { 1, 2 };
        final ByteBuffer source = ByteBuffer.wrap(new byte[] { 9, 1, 2 }).asReadOnlyBuffer().position(1);
        final ByteBuffer expected = ByteBuffer.wrap(bytes);
        fixBqStubResult(REPEATED, repeated(verifyCell("AQI="), source, bytes, null));
        org.mockito.Mockito.doReturn(null).when(mockTableResult).getSchema();
        final ByteBuffer[] result = executor.queryForSingleValue(ByteBuffer[].class, "SELECT values FROM t").get();
        assertArrayEquals(new ByteBuffer[] { expected, expected, expected, null }, result);
        assertSame(source, result[1]);
        assertEquals(1, source.position());
    }

    @Test
    void repeatedJsonCanMixReadableBuffersAndNumericArrays() {
        final byte[] bytes = { 1, 2 };
        final ByteBuffer source = ByteBuffer.wrap(new byte[] { 9, 1, 2 }).asReadOnlyBuffer().position(1);
        final var arrays = BigQueryExecutor.toEntity(REPEATED, repeated(source, bytes, verifyCell("[1,2]"), verifyCell("null")), Binaries.class)
                .values()
                .iterator();
        assertArrayEquals(bytes, arrays.next());
        assertSame(bytes, arrays.next());
        assertArrayEquals(bytes, arrays.next());
        assertNull(arrays.next());
        assertEquals(1, source.position());
    }

    @Test
    void supplyingANativeByteArrayDoesNotChangeHowAnotherArrayIsDecoded() {
        final byte[] bytes = { 1, 2 };
        for (final Object input : List.of(List.of(1, 2), new Byte[] { 1, 2 }, fixBqRepeated(verifyCell("1"), verifyCell("2")))) {
            final var arrays = BigQueryExecutor.toEntity(REPEATED, repeated(input, bytes), Binaries.class).values().iterator();
            assertArrayEquals(bytes, arrays.next());
            assertSame(bytes, arrays.next());
        }
    }

    public record ByteValues(byte[] values) {
    }

    public record WrappedByteValues(Optional<byte[]> values) {
    }

    public record WrappedBinaries(List<Optional<byte[]>> values) {
    }

    @Test
    void numericBytesAreCheckedAndUnwrappedInOnePass() {
        final byte[] expected = { -128, 0, 127 };
        final var ints = FieldList.of(fixBqRepeatedField("values", StandardSQLTypeName.INT64));
        final var client = repeated(verifyCell("-128"), verifyCell("0"), verifyCell("127"));
        assertArrayEquals(expected, BigQueryExecutor.toEntity(ints, client, ByteValues.class).values());
        assertArrayEquals(expected, BigQueryExecutor.toEntity(ints, client, WrappedByteValues.class).values().orElseThrow());
        assertArrayEquals(expected, BigQueryExecutor.toEntity(ints, row(once(-128, 0L, 127d)), ByteValues.class).values());

        final var supplied = List.of(-128L, verifyCell("0"), new BigDecimal("127.00"));
        final var groups = BigQueryExecutor
                .toEntity(REPEATED, repeated(supplied, new short[] { -128, 0, 127 }, once(-128, 0, 127), Optional.of(new Double[] { -128d, 0d, 127d })),
                        WrappedBinaries.class)
                .values();
        assertEquals(4, groups.size());
        for (final var group : groups) {
            assertArrayEquals(expected, group.orElseThrow());
        }
    }

    @Test
    void numericBytesNeverTruncateFractionsOrWrapAnOverflow() {
        final var bytes = new byte[] { 1 };
        for (final Object input : List.of(List.of(0.75), List.of(-128.5f), List.of(new BigDecimal("1.0000000000000000001")), new double[] { -1.25 },
                new Number[] { Double.NaN }, new short[] { -129 }, new int[] { 128 }, List.of(Long.MAX_VALUE),
                List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, 1.25)))) {
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(REPEATED, row(input), ByteValues.class));
            assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(REPEATED, repeated(bytes, input), Binaries.class));
        }
    }

    @Test
    void numericBytesUnwrapEachMemberWithoutFormattingNestedContainers() {
        final var input = List.of(Optional.of(1L), Nullable.of(verifyCell("2")), verifyCell("3"));
        final var result = BigQueryExecutor.toEntity(REPEATED, repeated(input), Binaries.class).values();
        assertArrayEquals(new byte[] { 1, 2, 3 }, result.iterator().next());

        final var fractional = List.of(Optional.of(new BigDecimal("2.0000000000000000001")));
        assertThrows(ArithmeticException.class, () -> BigQueryExecutor.toEntity(REPEATED, repeated(fractional), Binaries.class));
        final List<Object> a = new java.util.ArrayList<>();
        final List<Object> b = List.of(a);
        a.add(b);
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(REPEATED, repeated(a), Binaries.class));
    }

    public record RowMaps(List<Map<Long, Iterable<Long>>> values) {
    }

    public record Detail(Long count) {
    }

    public record Details(List<Iterable<Detail>> values) {
    }

    @Test
    void iteratorsWorkInsideWrappedAndKeyedJsonValues() {
        assertEquals(Optional.empty(), BigQueryExecutor.toEntity(JSON, row(Optional.empty()), Wrapped.class).values());
        final var numbers = List.of(1L, 2L);
        assertEquals(Optional.of(numbers), BigQueryExecutor.toEntity(JSON, row(Optional.of(once("1", "2"))), Wrapped.class).values());
        assertEquals(List.of(numbers), BigQueryExecutor.toEntity(JSON, row(once(List.of(1, "2"))), Rows.class).values());
        assertEquals(List.of(Map.of(3L, numbers)), BigQueryExecutor.toEntity(REPEATED, repeated(Map.of("3", once("1", 2L))), RowMaps.class).values());
        assertEquals(List.of(List.of(new Detail(2L))), BigQueryExecutor.toEntity(REPEATED, repeated(once(Map.of("count", "2"))), Details.class).values());
        final var source = Map.of("01", List.of("1"), "1", List.of("2"));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(REPEATED, repeated(source), RowMaps.class));
    }

    @Test
    void existingConvertedValuesDoNotNeedACopy() {
        final var input = Map.of("k", List.of(1L, 2L));
        assertSame(input, BigQueryExecutor.toEntity(JSON, row(input), Maps.class).values());
        final var ready = Optional.of(List.of(1L, 2L));
        assertSame(ready, BigQueryExecutor.toEntity(JSON, row(ready), Wrapped.class).values());

        // A positional STRUCT is still a record, even though both representations are iterable.
        final var schema = FieldList.of(verifyRepeatedStruct("values", FieldList.of(Field.of("id", StandardSQLTypeName.INT64))));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(schema, repeated(List.of("1")), Rows.class));
        assertEquals(List.of(), BigQueryExecutor.toEntity(schema, repeated(), Rows.class).values());
        assertEquals(List.of(Optional.empty()), BigQueryExecutor.toEntity(schema, repeated(Optional.empty()), Groups.class).values());
    }

    public record Texts(List<Iterable<Optional<String>>> values) {
    }

    public record Measurements(List<Iterable<Nullable<Number>>> values) {
    }

    public record Characters(List<Iterable<Character>> values) {
    }

    @Test
    void jsonElementConversionKeepsQuotesEscapesNumbersAndNullPresence() {
        final var texts = List.of(Optional.of("null"), Optional.of(""), Optional.of("\"a\"\nb"), Optional.empty());
        assertEquals(List.of(texts), BigQueryExecutor.toEntity(REPEATED, repeated(once("null", "", "\"a\"\nb", null)), Texts.class).values());
        assertEquals(List.of(List.of((char) 1, '1')), BigQueryExecutor.toEntity(REPEATED, repeated(once(1, "1")), Characters.class).values());
        final var decimal = new BigDecimal("1.0000000000000000001");
        final var numbers = BigQueryExecutor.toEntity(REPEATED, repeated(once("null", null, decimal)), Measurements.class).values().getFirst();
        assertIterableEquals(List.of(Nullable.of(null), Nullable.empty(), Nullable.of(decimal)), numbers);
    }

    public record NestedDates(Iterable<Optional<com.google.cloud.Date>> values) {
    }

    public record ListsOfDates(Iterable<Iterable<com.google.cloud.Date>> values) {
    }

    public record PathsArray(Path[] values) {
    }

    public interface Series<T> extends Iterable<T> {
    }

    public record CustomSeries(Series<Long> values) {
    }

    @Test
    void invalidElementsInsideNestedContainersAndUnsupportedTargetsFailAtReadTime() {
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(JSON, row("[1]"), NestedDates.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(JSON, row("[[1]]"), ListsOfDates.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(JSON, row(Set.of("a")), PathsArray.class));

        final Series<Long> input = () -> {
            throw new AssertionError("An unsupported subinterface must not be consumed");
        };
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(JSON, row(input), CustomSeries.class));
    }

    public record Paths(List<Path> values) {
    }

    public record Dates(Iterable<com.google.cloud.Date> values) {
    }

    @Test
    void aCodecCannotLeaveTheWrongTypeInsideATypedIterable() {
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(JSON, row("[\"a\"]"), Paths.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(JSON, row("[1]"), Dates.class));
    }

    @SuppressWarnings("rawtypes")
    public record RawIterableHolder(Iterable values) {
    }

    public static class InheritedLongMap extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class InheritedLongList extends java.util.ArrayList<Long> {
        private static final long serialVersionUID = 1L;
    }

    public record InheritedContainers(InheritedLongMap map, InheritedLongList list, Map<String, Optional<String>> optMap, Map<String, String> strMap,
            Map<String, Object> objMap) {
    }

    public record RepeatedListAndSet(List<Long> list, Set<Long> set) {
    }

    @Test
    void suppliedStructAndBinaryRawIterableCoverCheckStructTargetAndListTypeOf() {
        // Non-REPEATED STRUCT mapped to Iterable<Long> with supplied payload -> checkStructTarget at L3006
        final FieldList structFields = FieldList.of(fixBq2Struct("values", FieldList.of(Field.of("n", StandardSQLTypeName.INT64))));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(structFields, row(Map.of("n", 1L)), Numbers.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(structFields, row(Optional.of(List.of(1L))), Numbers.class));

        // Raw Iterable on BYTES column with byte[] -> acceptsBinaryElement + listTypeOf(raw Iterable) at L2894, L3617, L3188
        final FieldList bytesFields = FieldList.of(Field.of("values", StandardSQLTypeName.BYTES));
        final byte[] payload = { 1, 2, 3 };
        final RawIterableHolder rawResult = BigQueryExecutor.toEntity(bytesFields, row(payload), RawIterableHolder.class);
        final List<Object> collected = new java.util.ArrayList<>();
        rawResult.values().forEach(collected::add);
        assertEquals(1, collected.size());
        assertArrayEquals(payload, (byte[]) collected.getFirst());

        // Raw Iterable with non-Collection Iterable on JSON column (L4845, L4851) and null/scalar checkIterableValue (L4750)
        final RawIterableHolder fromOnce = BigQueryExecutor.toEntity(JSON, row(once("a", "b")), RawIterableHolder.class);
        assertIterableEquals(List.of("a", "b"), fromOnce.values());
        assertNull(BigQueryExecutor.toEntity(JSON, row(null), RawIterableHolder.class).values());
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(JSON, row(123), RawIterableHolder.class));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(JSON, row("123"), RawIterableHolder.class));

        // Path (non-Collection bare Iterable with no type params) read from STRING column covers matchesIterableTypes !supplied && empty params (L4845)
        final FieldList strFields = FieldList.of(Field.of("values", StandardSQLTypeName.STRING));
        assertEquals(Path.of("a/b"), BigQueryExecutor.toEntity(strFields, row(Path.of("a/b")), PathHolder.class).values());
    }

    public record PathHolder(Path values) {
    }

    @Test
    void matchesIterableTypesRejectsInheritedContainersNullOptionalsAndEmbeddedFieldValues() {
        final FieldList fields = FieldList.of(Field.of("map", StandardSQLTypeName.JSON), Field.of("list", StandardSQLTypeName.JSON),
                Field.of("opt_map", StandardSQLTypeName.JSON), Field.of("str_map", StandardSQLTypeName.JSON), Field.of("obj_map", StandardSQLTypeName.JSON));

        final InheritedLongMap inheritedMap = new InheritedLongMap();
        inheritedMap.put("a", 1L);
        final InheritedLongList inheritedList = new InheritedLongList();
        inheritedList.add(2L);
        final Map<String, Optional<String>> optWithNull = new LinkedHashMap<>();
        optWithNull.put("k", null);
        final Map<String, String> strWithNull = new LinkedHashMap<>();
        strWithNull.put("k", null);
        final Map<String, Object> objWithCell = new LinkedHashMap<>();
        objWithCell.put("k", FieldValue.of(FieldValue.Attribute.PRIMITIVE, "v"));

        final FieldValueList input = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, inheritedMap),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, inheritedList), FieldValue.of(FieldValue.Attribute.PRIMITIVE, optWithNull),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, strWithNull), FieldValue.of(FieldValue.Attribute.PRIMITIVE, objWithCell)), fields);
        final InheritedContainers res = BigQueryExecutor.toEntity(fields, input, InheritedContainers.class);
        assertEquals(Map.of("a", 1L), res.map());
        assertEquals(List.of(2L), res.list());
        assertEquals(Map.of("k", Optional.empty()), res.optMap());
        assertSame(strWithNull, res.strMap());
        assertEquals(Map.of("k", "v"), res.objMap());

        // REPEATED column with supplied List vs Set vs Object[] (L2994)
        final FieldList repFields = FieldList.of(fixBqRepeatedField("list", StandardSQLTypeName.INT64), fixBqRepeatedField("set", StandardSQLTypeName.INT64));
        final FieldValueList repInput = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, new Object[] { 1L, 2L }),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, new LinkedHashSet<>(List.of(3L, 4L)))), repFields);
        final RepeatedListAndSet repRes = BigQueryExecutor.toEntity(repFields, repInput, RepeatedListAndSet.class);
        assertEquals(List.of(1L, 2L), repRes.list());
        assertEquals(Set.of(3L, 4L), repRes.set());
    }
}
