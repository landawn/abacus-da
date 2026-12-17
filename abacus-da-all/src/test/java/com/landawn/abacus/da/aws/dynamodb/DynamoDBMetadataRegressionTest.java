package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.landawn.abacus.annotation.JsonXmlConfig;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.util.EnumType;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;

import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

public class DynamoDBMetadataRegressionTest {
    @Test
    public void nativeNestedBeansHonorReadMetadataWithAndWithoutBinaryValues() {
        for (final boolean withBinary : new boolean[] { false, true }) {
            final Map<String, Object> data = metadataValues();
            if (withBinary) {
                data.put("buffer", ByteBuffer.wrap(new byte[] { 1, 2, -3 }));
            }

            final Map<String, AttributeValue> legacyLeaf = DynamoDBExecutor.toItem(data);
            legacyLeaf.put("raw", new AttributeValue().withM(Map.of("a", new AttributeValue().withN("1"))));
            legacyLeaf.put("optionalNumbers", new AttributeValue().withL(new AttributeValue().withN("11")));
            final AttributeValue legacyLeaves = new AttributeValue().withL(new AttributeValue().withM(legacyLeaf));
            assertMetadata(DynamoDBExecutor.toEntity(Map.of("leaves", legacyLeaves), MetadataHolder.class).getLeaves().get(0), withBinary);

            final var v2Leaf = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(data);
            v2Leaf.put("raw", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                    .fromM(Map.of("a", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("1"))));
            v2Leaf.put("optionalNumbers", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                    .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("11"))));
            final var v2Leaves = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                    .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(v2Leaf)));
            assertMetadata(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("leaves", v2Leaves), MetadataHolder.class).getLeaves().get(0),
                    withBinary);
        }
    }

    @Test
    public void nativeNestedBeansHonorClassLevelFormats() {
        final Map<String, Object> data = Map.of("date", "31/12/2026", "number", "1,234.50", "status", 20);
        final AttributeValue legacyLeaves = new AttributeValue().withL(new AttributeValue().withM(DynamoDBExecutor.toItem(data)));
        assertClassMetadata(DynamoDBExecutor.toEntity(Map.of("configured", legacyLeaves), MetadataHolder.class).getConfigured().get(0));

        final var v2Leaves = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List
                .of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(data))));
        assertClassMetadata(
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("configured", v2Leaves), MetadataHolder.class).getConfigured().get(0));
    }

    @Test
    public void topLevelDatabaseMappingRetainsExistingFieldExposure() {
        final Map<String, Object> data = Map.of("readOnly", "from-database");
        assertEquals("from-database", DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(data), MetadataLeaf.class).getReadOnly());
        assertEquals("from-database",
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                        .toEntity(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(data), MetadataLeaf.class)
                        .getReadOnly());
    }

    @Test
    public void legacyNativeNestedNumberWrappersRetainJsonScalarInference() {
        for (final boolean numericAttribute : new boolean[] { false, true }) {
            for (final String value : List.of("20", "1.25")) {
                final AttributeValue attribute = numericAttribute ? new AttributeValue().withN(value) : new AttributeValue().withS(value);
                final AttributeValue leaf = new AttributeValue()
                        .withM(Map.of("optional", attribute, "abacus", attribute, "nullable", attribute, "held", attribute, "nested", attribute));
                final NumberHolder result = DynamoDBExecutor.toEntity(Map.of("leaves", new AttributeValue().withL(leaf)), NumberHolder.class);
                assertNumberWrappers(result.getLeaves().get(0), value);
            }
        }

        for (final AttributeValue attribute : List.of(new AttributeValue().withS("null"), new AttributeValue().withS(""),
                new AttributeValue().withNULL(true))) {
            final AttributeValue leaf = new AttributeValue().withM(Map.of("optional", attribute));
            assertEquals(Optional.empty(),
                    DynamoDBExecutor.toEntity(Map.of("leaves", new AttributeValue().withL(leaf)), NumberHolder.class).getLeaves().get(0).getOptional());
        }
    }

    @Test
    public void v2NativeNestedNumberWrappersRetainJsonScalarInference() {
        for (final boolean numericAttribute : new boolean[] { false, true }) {
            for (final String value : List.of("20", "1.25")) {
                final var attribute = numericAttribute ? software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN(value)
                        : software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS(value);
                final var leaf = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                        .fromM(Map.of("optional", attribute, "abacus", attribute, "nullable", attribute, "held", attribute, "nested", attribute));
                final NumberHolder result = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                        .toEntity(Map.of("leaves", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(leaf))), NumberHolder.class);
                assertNumberWrappers(result.getLeaves().get(0), value);
            }
        }

        for (final var attribute : List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("null"),
                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS(""),
                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNul(true))) {
            final var leaf = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(Map.of("optional", attribute));
            assertEquals(Optional.empty(),
                    com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                            .toEntity(Map.of("leaves", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(leaf))), NumberHolder.class)
                            .getLeaves()
                            .get(0)
                            .getOptional());
        }
    }

    @Test
    public void legacyAbstractNumberMapKeysRetainInferenceWithoutReencodingValues() {
        for (final String key : List.of("20", "1.25", "null", "")) {
            for (final boolean binaryValue : new boolean[] { false, true }) {
                final AttributeValue value = binaryValue ? new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1, -2 }))
                        : new AttributeValue().withS("value");
                final AttributeValue map = new AttributeValue().withM(Map.of(key, value));
                final NumberHolder result = DynamoDBExecutor.toEntity(Map.of("numberKeys", map, "optionalKeys", map), NumberHolder.class);
                assertNumberKeys(result, key);
                final Object expected = binaryValue ? ByteBuffer.wrap(new byte[] { 1, -2 }) : "value";
                assertEquals(expected, result.getNumberKeys().values().iterator().next());
                assertEquals(expected, result.getOptionalKeys().values().iterator().next());
            }
        }
    }

    @Test
    public void v2AbstractNumberMapKeysRetainInferenceWithoutReencodingValues() {
        for (final String key : List.of("20", "1.25", "null", "")) {
            for (final boolean binaryValue : new boolean[] { false, true }) {
                final var value = binaryValue
                        ? software.amazon.awssdk.services.dynamodb.model.AttributeValue
                                .fromB(software.amazon.awssdk.core.SdkBytes.fromByteArray(new byte[] { 1, -2 }))
                        : software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("value");
                final var map = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(Map.of(key, value));
                final NumberHolder result = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("numberKeys", map, "optionalKeys", map),
                        NumberHolder.class);
                assertNumberKeys(result, key);
                for (final Object actual : List.of(result.getNumberKeys().values().iterator().next(), result.getOptionalKeys().values().iterator().next())) {
                    if (binaryValue) {
                        assertArrayEquals(new byte[] { 1, -2 }, assertInstanceOf(byte[].class, actual));
                    } else {
                        assertEquals("value", actual);
                    }
                }
            }
        }
    }

    @Test
    public void legacyNestedNumbersAndMapKeysPreserveDistinctDecimals() {
        final AttributeValue number = new AttributeValue().withN("9007199254740993.01");
        final AttributeValue leaf = new AttributeValue().withM(Map.of("scalar", number, "wrapped", number));
        final AttributeValue keys = new AttributeValue()
                .withM(Map.of("9007199254740993.01", new AttributeValue("first"), "9007199254740993.02", new AttributeValue("second")));

        assertExactNumbers(DynamoDBExecutor.toEntity(Map.of("single", leaf, "children", new AttributeValue().withL(leaf), "numbers",
                new AttributeValue().withL(number), "keys", keys, "wrapped", number), ExactNumbers.class));
    }

    @Test
    public void v2NestedNumbersAndMapKeysPreserveDistinctDecimals() {
        final var number = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("9007199254740993.01");
        final var leaf = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(Map.of("scalar", number, "wrapped", number));
        final var keys = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(Map.of("9007199254740993.01", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("first"), "9007199254740993.02",
                        software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("second")));

        assertExactNumbers(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(
                Map.of("single", leaf, "children", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(leaf)), "numbers",
                        software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(number)), "keys", keys, "wrapped", number),
                ExactNumbers.class));
    }

    private static void assertExactNumbers(final ExactNumbers actual) {
        final BigDecimal first = new BigDecimal("9007199254740993.01");
        final DecimalLeaf expected = new DecimalLeaf(first, Optional.of(first));
        assertEquals(expected, actual.single());
        assertEquals(List.of(expected), actual.children());
        assertEquals(List.of(first), actual.numbers());
        assertEquals(Optional.of(first), actual.wrapped().value());
        // Both decimals would round to the same Double, losing an entire entry.
        assertEquals(Map.of(Optional.of(first), "first", Optional.of(new BigDecimal("9007199254740993.02")), "second"), actual.keys());
    }

    public record DecimalLeaf(Number scalar, Optional<Number> wrapped) {
    }

    public record Ratios(List<Number> measurements, Map<String, Number> lookup, DecimalLeaf child) {
    }

    public record Scores(Set<Number> scores, Map<Number, String> labels) {
    }

    @Test
    void distinctDecimalSpellingsInStoredKeysAndSetMembersRoundTrip() {
        final BigDecimal scaled = new BigDecimal("1.00");
        final Scores expected = new Scores(Set.of(1.0d, scaled), Map.of(1.0d, "double", scaled, "scaled"));
        DynamoDBTypedMappingRegressionTest.forEachSdk(sdk -> assertEquals(expected, sdk.roundTrip(expected, Scores.class)));
    }

    public record Statistics(List<Number> values, Optional<Number> average, DecimalLeaf details) {
    }

    public record NativeStatistics(DecimalLeaf child, List<DecimalLeaf> children, List<Optional<Number>> readings, Map<String, Optional<Number>> indexed) {
    }

    public record NativeKeys(Map<Optional<Number>, byte[]> bytes, Map<Optional<Number>, ByteBuffer> buffers, NativeIndex child) {
    }

    public record NativeIndex(SequencedMap<Optional<Number>, Optional<Number>> entries) {
    }

    @Test
    void nonFiniteWrapperTextBelongsToStringValuesAndNeverToNativeMapKeys() {
        DynamoDBTypedMappingRegressionTest.forEachSdk(sdk -> {
            final String key = "9007199254740993.12345678901234567890";
            final Optional<Number> expected = Optional.of(new BigDecimal(key));
            final NativeKeys item = sdk.read(Map.of("bytes", Map.of(key, ByteBuffer.wrap(new byte[] { 1, 2 })), "child", Map.of("entries", Map.of(key, "NaN"))),
                    NativeKeys.class);
            assertArrayEquals(new byte[] { 1, 2 }, item.bytes().get(expected));
            assertEquals(Map.of(expected, Optional.of(Double.NaN)), item.child().entries());

            for (final String invalid : List.of("NaN", "Infinity", "-Infinity")) {
                for (final String property : List.of("bytes", "buffers")) {
                    assertThrows(NumberFormatException.class,
                            () -> sdk.read(Map.of(property, Map.of(invalid, ByteBuffer.wrap(new byte[] { 1, 2 }))), NativeKeys.class));
                }
                assertThrows(NumberFormatException.class, () -> sdk.read(Map.of("child", Map.of("entries", Map.of(invalid, "1"))), NativeKeys.class));
            }
        });
    }

    @Test
    void nestedNativeStringsCanRepresentNonFiniteWrappersWithoutAcceptingNonFiniteNumbers() {
        DynamoDBTypedMappingRegressionTest.forEachSdk(sdk -> {
            for (final Double number : List.of(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
                final String text = number.toString();
                final DecimalLeaf leaf = new DecimalLeaf(7, Optional.of(number));
                final Map<String, Object> child = Map.of("scalar", 7, "wrapped", text);
                final Map<String, Object> item = Map.of("child", child, "children", List.of(child), "readings", List.of(text, 3), "indexed",
                        Map.of("key", text));
                assertEquals(new NativeStatistics(leaf, List.of(leaf), List.of(Optional.of(number), Optional.of(3)), Map.of("key", Optional.of(number))),
                        sdk.read(item, NativeStatistics.class));

                assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("child", Map.of("wrapped", number)), NativeStatistics.class));
                assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("readings", List.of(3, number)), NativeStatistics.class));
                assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("indexed", Map.of("key", number)), NativeStatistics.class));
            }
        });
    }

    @Test
    void stringAndNumberSetsRemainDistinctUntilTypedConversionInBothSdkVersions() {
        final var expected = List.of(Optional.of(Double.NaN), Optional.of(3));
        final var legacyStrings = Map.of("readings", new AttributeValue().withSS("NaN", "3"));
        final var legacyNumbers = Map.of("readings", new AttributeValue().withNS("NaN", "3"));
        assertEquals(expected, DynamoDBExecutor.toEntity(legacyStrings, NativeStatistics.class).readings());
        assertEquals(expected, DynamoDBExecutor.toList(new QueryResult().withItems(List.of(legacyStrings)), NativeStatistics.class).getFirst().readings());
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(legacyNumbers, NativeStatistics.class));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toList(new QueryResult().withItems(List.of(legacyNumbers)), NativeStatistics.class));
        assertEquals(List.of("NaN", "3"), DynamoDBExecutor.toMap(legacyNumbers).get("readings"));

        final var strings = Map.of("readings", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromSs(List.of("NaN", "3")));
        final var numbers = Map.of("readings", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNs(List.of("NaN", "3")));
        final QueryResponse stringPage = QueryResponse.builder().items(List.of(strings)).build();
        final QueryResponse numberPage = QueryResponse.builder().items(List.of(numbers)).build();
        assertEquals(expected, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(strings, NativeStatistics.class).readings());
        assertEquals(expected, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(stringPage, NativeStatistics.class).getFirst().readings());
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(numbers, NativeStatistics.class));
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(numberPage, NativeStatistics.class));
        assertEquals(List.of("NaN", "3"), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toMap(numbers).get("readings"));
    }

    @Test
    void typedNumericAttributesRejectSignedAndPaddedNonFiniteLiteralsInBothSdks() {
        for (final String text : List.of("+Infinity", "-NaN", "+NaN", "NaN ", " Infinity", "\t-Infinity\n")) {
            final var number = new AttributeValue().withN(text);
            final var numbers = new AttributeValue().withNS("2", text);
            assertThrows(NumberFormatException.class, () -> DynamoDBExecutor.toEntity(Map.of("single", number), FloatingPoint.class));
            assertThrows(NumberFormatException.class, () -> DynamoDBExecutor.toEntity(Map.of("values", numbers), FloatingPoint.class));
            assertThrows(NumberFormatException.class,
                    () -> DynamoDBExecutor.toEntity(Map.of("values", new AttributeValue().withL(number)), FloatingPoint.class));
            assertEquals(List.of("2", text), DynamoDBExecutor.toMap(Map.of("values", numbers)).get("values"));

            final var v2Number = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN(text);
            final var v2Numbers = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNs(List.of("2", text));
            final var v2List = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(v2Number));
            for (final var item : List.of(Map.of("single", v2Number), Map.of("values", v2Numbers), Map.of("values", v2List))) {
                assertThrows(NumberFormatException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(item, FloatingPoint.class));
            }
            assertEquals(List.of("2", text), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toMap(Map.of("values", v2Numbers)).get("values"));
        }
    }

    public record FloatingPoint(Double single, List<Double> values) {
    }

    @Test
    void storedStringsCanRepresentNonfiniteNumbersWhileNativeNumbersRemainFinite() {
        final Statistics expected = new Statistics(List.of(1, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY), Optional.of(Double.NaN),
                new DecimalLeaf(Double.NEGATIVE_INFINITY, Optional.of(Double.POSITIVE_INFINITY)));
        DynamoDBTypedMappingRegressionTest.forEachSdk(sdk -> {
            assertEquals(expected, sdk.roundTrip(expected, Statistics.class));
            assertThrows(IllegalArgumentException.class, () -> sdk.roundTrip(new DecimalLeaf(Double.NaN, Optional.empty()), DecimalLeaf.class));
            assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("average", Double.POSITIVE_INFINITY), Statistics.class));
        });
    }

    @Test
    void fractionsInJsonTextRoundTripAsNumbersInContainersAndNestedBeans() {
        final Fraction ratio = Fraction.of(3, 4);
        final Ratios expected = new Ratios(List.of(ratio), Map.of("part", ratio), new DecimalLeaf(ratio, Optional.of(ratio)));
        DynamoDBTypedMappingRegressionTest.forEachSdk(sdk -> assertEquals(expected, sdk.roundTrip(expected, Ratios.class)));
    }

    @Test
    public void jsonContainersPreserveExactNumberTokensInBothSdks() {
        final String decimal = "9007199254740993.12345678901234567890";
        final String leaf = "{\"scalar\":" + decimal + ",\"wrapped\":" + decimal + "}";
        final Map<String, Object> data = Map.of("single", leaf, "children", "[" + leaf + "]", "numbers", "[" + decimal + "]", "keys",
                "{\"9007199254740993.01\":\"first\",\"9007199254740993.02\":\"second\"}");
        final BigDecimal exact = new BigDecimal(decimal);
        final DecimalLeaf expected = new DecimalLeaf(exact, Optional.of(exact));

        for (final ExactNumbers actual : List.of(DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(data), ExactNumbers.class),
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(data),
                        ExactNumbers.class))) {
            assertEquals(expected, actual.single());
            assertEquals(List.of(expected), actual.children());
            assertEquals(List.of(exact), actual.numbers());
            assertEquals(Map.of(Optional.of(new BigDecimal("9007199254740993.01")), "first", Optional.of(new BigDecimal("9007199254740993.02")), "second"),
                    actual.keys());
        }
    }

    public static class FormattedNumbers {
        @JsonXmlField(numberFormat = "#,##0.####################")
        public Number direct;
        @JsonXmlField(numberFormat = "#,##0.####################")
        public Optional<Number> wrapped;
    }

    public record Prices(FormattedNumbers amounts) {
    }

    @Test
    public void formattedNumbersOnlyUseBigDecimalWhenInferenceWouldRound() {
        for (final String value : List.of("9,007,199,254,740,993.01", "12345678901234567890123456789012345678", "1,200.50")) {
            final String json = "{\"direct\":\"" + value + "\",\"wrapped\":\"" + value + "\"}";
            final Number expected = value.equals("1,200.50") ? (Number) Double.valueOf(1200.5) : new BigDecimal(value.replace(",", ""));
            final Prices prices = DynamoDBExecutor.toEntity(Map.of("amounts", new AttributeValue(json)), Prices.class);
            assertEquals(expected, prices.amounts().direct);
            assertEquals(Optional.of(expected), prices.amounts().wrapped);
        }
    }

    public record Keyed(Map<Long, String> ids, Map<Number, String> amounts, Map<Optional<Number>, String> wrapped) {
    }

    @Test
    public void nativeAndJsonMapsRejectConvertedKeysThatWouldOverwriteValues() {
        final var legacy = new AttributeValue().withM(Map.of("1", new AttributeValue("first"), "01", new AttributeValue("second")));
        final var v2 = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(Map.of("1", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("first"), "01",
                        software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("second")));
        final String json = "{\"1\":null,\"01\":\"second\"}";
        for (final String name : List.of("ids", "amounts", "wrapped")) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of(name, legacy), Keyed.class));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of(name, new AttributeValue(json)), Keyed.class));
            assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of(name, v2), Keyed.class));
            assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                    .toEntity(Map.of(name, software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS(json)), Keyed.class));
        }
    }

    public record ExactNumbers(DecimalLeaf single, List<DecimalLeaf> children, List<Number> numbers, Map<Optional<Number>, String> keys,
            Holder<Optional<Number>> wrapped) {
    }

    private static void assertNumberWrappers(final NumberLeaf leaf, final String value) {
        final Number expected = value.equals("20") ? (Number) Integer.valueOf(20) : Double.valueOf(1.25);
        assertEquals(Optional.of(expected), leaf.getOptional());
        assertEquals(com.landawn.abacus.util.u.Optional.of(expected), leaf.getAbacus());
        assertEquals(com.landawn.abacus.util.u.Nullable.of(expected), leaf.getNullable());
        assertEquals(expected, leaf.getHeld().value());
        assertEquals(Optional.of(Optional.of(expected)), leaf.getNested());
    }

    private static void assertNumberKeys(final NumberHolder holder, final String value) {
        final Number expected = value.isEmpty() || value.equals("null") ? null : value.equals("20") ? (Number) Integer.valueOf(20) : Double.valueOf(1.25);
        assertEquals(expected, holder.getNumberKeys().keySet().iterator().next());
        assertEquals(Optional.ofNullable(expected), holder.getOptionalKeys().keySet().iterator().next());
    }

    @Test
    public void abstractNumberMapKeysStillRejectMalformedNumbers() {
        for (final String key : List.of(" ", "oops", "1.2.3", "NaN")) {
            final AttributeValue legacy = new AttributeValue().withM(Map.of(key, new AttributeValue().withS("value")));
            final var v2 = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                    .fromM(Map.of(key, software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("value")));
            for (final String property : List.of("numberKeys", "optionalKeys")) {
                assertThrows(NumberFormatException.class, () -> DynamoDBExecutor.toEntity(Map.of(property, legacy), NumberHolder.class));
                assertThrows(NumberFormatException.class,
                        () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of(property, v2), NumberHolder.class));
            }
        }
    }

    private static Map<String, Object> metadataValues() {
        final Map<String, Object> data = new LinkedHashMap<>();
        data.put("date", "31/12/2026");
        data.put("timestamp", "2026-12-31 00:00");
        data.put("amount", "1,234.50");
        data.put("formattedNumber", "1,234.50");
        data.put("number", "1.25");
        data.put("status", 20);
        data.put("readOnly", "overwritten");
        data.put("typed", "20");
        data.put("untyped", 20);
        data.put("optionalBoolean", true);
        data.put("rawScalar", "text \"quoted\"");
        data.put("alias", "renamed");
        data.put("ignored", "overwritten");
        data.put("nullable", null);
        data.put("primitive", null);
        return data;
    }

    private static void assertMetadata(final MetadataLeaf leaf, final boolean withBinary) {
        assertEquals(LocalDate.of(2026, 12, 31), leaf.getDate());
        assertEquals(Instant.parse("2026-12-30T22:00:00Z"), leaf.getTimestamp().toInstant());
        assertEquals(new BigDecimal("1234.50"), leaf.getAmount());
        assertEquals(1234.5d, leaf.getFormattedNumber());
        assertEquals(1.25d, leaf.getNumber());
        assertEquals(Status.SECOND, leaf.getStatus());
        assertEquals("default", leaf.getReadOnly());
        assertEquals(20L, leaf.getTyped());
        assertEquals("20", leaf.getUntyped());
        assertEquals(Optional.of(List.of(11L)), leaf.getOptionalNumbers());
        assertEquals(Optional.of(true), leaf.getOptionalBoolean());
        assertEquals(Map.of("a", "1"), N.fromJson(leaf.getRaw(), Map.class));
        assertEquals("text \"quoted\"", leaf.getRawScalar());
        assertEquals("renamed", leaf.getRenamed());
        assertEquals("overwritten", leaf.getIgnored());
        assertNull(leaf.getNullable());
        assertEquals(0, leaf.getPrimitive());
        assertEquals("default", leaf.getOmitted());
        assertEquals(withBinary ? ByteBuffer.wrap(new byte[] { 1, 2, -3 }) : null, leaf.getBuffer());
    }

    private static void assertClassMetadata(final ConfiguredLeaf leaf) {
        assertEquals(LocalDate.of(2026, 12, 31), leaf.getDate());
        assertEquals(1234.5d, leaf.getNumber());
        assertEquals(Status.SECOND, leaf.getStatus());
    }

    public static class MetadataHolder {
        private List<MetadataLeaf> leaves;
        private List<ConfiguredLeaf> configured;

        public List<MetadataLeaf> getLeaves() {
            return leaves;
        }

        public void setLeaves(final List<MetadataLeaf> value) {
            leaves = value;
        }

        public List<ConfiguredLeaf> getConfigured() {
            return configured;
        }

        public void setConfigured(final List<ConfiguredLeaf> value) {
            configured = value;
        }
    }

    public static class NumberHolder {
        private List<NumberLeaf> leaves;
        private Map<Number, Object> numberKeys;
        private Map<Optional<Number>, Object> optionalKeys;

        public List<NumberLeaf> getLeaves() {
            return leaves;
        }

        public void setLeaves(final List<NumberLeaf> value) {
            leaves = value;
        }

        public Map<Number, Object> getNumberKeys() {
            return numberKeys;
        }

        public void setNumberKeys(final Map<Number, Object> value) {
            numberKeys = value;
        }

        public Map<Optional<Number>, Object> getOptionalKeys() {
            return optionalKeys;
        }

        public void setOptionalKeys(final Map<Optional<Number>, Object> value) {
            optionalKeys = value;
        }
    }

    public static class NumberLeaf {
        private Optional<Number> optional;
        private com.landawn.abacus.util.u.Optional<Number> abacus;
        private com.landawn.abacus.util.u.Nullable<Number> nullable;
        private Holder<Number> held;
        private Optional<Optional<Number>> nested;

        public Optional<Number> getOptional() {
            return optional;
        }

        public void setOptional(final Optional<Number> value) {
            optional = value;
        }

        public com.landawn.abacus.util.u.Optional<Number> getAbacus() {
            return abacus;
        }

        public void setAbacus(final com.landawn.abacus.util.u.Optional<Number> value) {
            abacus = value;
        }

        public com.landawn.abacus.util.u.Nullable<Number> getNullable() {
            return nullable;
        }

        public void setNullable(final com.landawn.abacus.util.u.Nullable<Number> value) {
            nullable = value;
        }

        public Holder<Number> getHeld() {
            return held;
        }

        public void setHeld(final Holder<Number> value) {
            held = value;
        }

        public Optional<Optional<Number>> getNested() {
            return nested;
        }

        public void setNested(final Optional<Optional<Number>> value) {
            nested = value;
        }
    }

    public enum Status {
        FIRST(10), SECOND(20);

        private final int code;

        Status(final int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }
    }

    public static class MetadataLeaf {
        @JsonXmlField(dateFormat = "dd/MM/uuuu")
        private LocalDate date;
        @JsonXmlField(dateFormat = "yyyy-MM-dd HH:mm", timeZone = "GMT+02:00")
        private Date timestamp;
        @JsonXmlField(numberFormat = "#,##0.00")
        private BigDecimal amount;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Number formattedNumber;
        private Number number;
        @JsonXmlField(enumerated = EnumType.CODE)
        private Status status;
        @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY)
        private String readOnly = "default";
        @JsonXmlField(type = "java.lang.Long")
        private Object typed;
        private Object untyped;
        private Optional<List<Long>> optionalNumbers;
        private Optional<Boolean> optionalBoolean;
        @JsonXmlField(isJsonRawValue = true)
        private String raw;
        @JsonXmlField(isJsonRawValue = true)
        private String rawScalar;
        @JsonXmlField(name = "canonical", aliases = { "alias" })
        private String renamed;
        @JsonXmlField(ignore = true)
        private String ignored = "default";
        private String nullable = "default";
        private int primitive = 7;
        private String omitted = "default";
        private ByteBuffer buffer;

        public LocalDate getDate() {
            return date;
        }

        public void setDate(final LocalDate value) {
            date = value;
        }

        public Date getTimestamp() {
            return timestamp;
        }

        public void setTimestamp(final Date value) {
            timestamp = value;
        }

        public BigDecimal getAmount() {
            return amount;
        }

        public void setAmount(final BigDecimal value) {
            amount = value;
        }

        public Number getFormattedNumber() {
            return formattedNumber;
        }

        public void setFormattedNumber(final Number value) {
            formattedNumber = value;
        }

        public Number getNumber() {
            return number;
        }

        public void setNumber(final Number value) {
            number = value;
        }

        public Status getStatus() {
            return status;
        }

        public void setStatus(final Status value) {
            status = value;
        }

        public String getReadOnly() {
            return readOnly;
        }

        public void setReadOnly(final String value) {
            readOnly = value;
        }

        public Object getTyped() {
            return typed;
        }

        public void setTyped(final Object value) {
            typed = value;
        }

        public Object getUntyped() {
            return untyped;
        }

        public void setUntyped(final Object value) {
            untyped = value;
        }

        public Optional<List<Long>> getOptionalNumbers() {
            return optionalNumbers;
        }

        public void setOptionalNumbers(final Optional<List<Long>> value) {
            optionalNumbers = value;
        }

        public Optional<Boolean> getOptionalBoolean() {
            return optionalBoolean;
        }

        public void setOptionalBoolean(final Optional<Boolean> value) {
            optionalBoolean = value;
        }

        public String getRaw() {
            return raw;
        }

        public void setRaw(final String value) {
            raw = value;
        }

        public String getRawScalar() {
            return rawScalar;
        }

        public void setRawScalar(final String value) {
            rawScalar = value;
        }

        public String getRenamed() {
            return renamed;
        }

        public void setRenamed(final String value) {
            renamed = value;
        }

        public String getIgnored() {
            return ignored;
        }

        public void setIgnored(final String value) {
            ignored = value;
        }

        public String getNullable() {
            return nullable;
        }

        public void setNullable(final String value) {
            nullable = value;
        }

        public int getPrimitive() {
            return primitive;
        }

        public void setPrimitive(final int value) {
            primitive = value;
        }

        public String getOmitted() {
            return omitted;
        }

        public void setOmitted(final String value) {
            omitted = value;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer value) {
            buffer = value;
        }
    }

    @JsonXmlConfig(dateFormat = "dd/MM/uuuu", numberFormat = "#,##0.00", enumerated = EnumType.CODE)
    public static class ConfiguredLeaf {
        private LocalDate date;
        private Number number;
        private Status status;

        public LocalDate getDate() {
            return date;
        }

        public void setDate(final LocalDate value) {
            date = value;
        }

        public Number getNumber() {
            return number;
        }

        public void setNumber(final Number value) {
            number = value;
        }

        public Status getStatus() {
            return status;
        }

        public void setStatus(final Status value) {
            status = value;
        }
    }
}
