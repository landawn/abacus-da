/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.forEachSdk;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.SequencedMap;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.landawn.abacus.annotation.JsonXmlConfig;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.TypedJson;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Sdk;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.EnumType;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.OptionalBoolean;

import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

/**
 * Shared cross-SDK (v1 and v2) contracts for read metadata, mapping contexts, exact decimal and
 * non-finite number inference, Fraction round-trips, and generic format cache isolation.
 */
public class DynamoDBSharedMetadataAndNumberContractTest {

    private static final long DATE_TOKEN = 20240102L;
    private static final Date FORMATTED_DATE = Date.from(Instant.parse("2024-01-02T00:00:00Z"));

    @BeforeEach
    void resetFormatCaches() throws Exception {
        final ClassValue<?> formats = formatCache();
        for (final Class<?> owner : List.of(DateBox.class, NumberBox.class, FormattedDateBox.class, UnformattedDateBox.class, MixedBox.class)) {
            formats.remove(owner);
        }
    }

    @Test
    void keyValidationLooksThroughWrappersWithoutChangingStringKeyEncoding() {
        for (final Object key : List.of(OptionalBoolean.of(false), Optional.of(Holder.of(OptionalBoolean.of(true))), Optional.of(Double.NaN),
                Holder.of(Float.NEGATIVE_INFINITY), OptionalDouble.of(Double.POSITIVE_INFINITY), Optional.of(OptionalDouble.of(Double.NaN)))) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("pk", key));
            assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.asKey("pk", "a", "sk", key));
        }

        for (final Object key : List.of(Optional.of("NaN"), "Infinity", OptionalDouble.of(1.5), Holder.of(42))) {
            final String text = DynamoDBExecutor.toAttributeValue(key).getS();
            assertEquals(text, DynamoDBExecutor.asKey("pk", key).get("pk").getS());
            assertEquals(text, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.asKey("pk", key).get("pk").s());
        }
    }

    // ---- Property/class read metadata & mapping contexts ----

    @Test
    void nativeNestedBeansHonorReadMetadataAndClassFormatsWithAndWithoutBinary() {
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

        final Map<String, Object> classData = Map.of("date", "31/12/2026", "number", "1,234.50", "status", 20);
        final AttributeValue legacyConfigured = new AttributeValue().withL(new AttributeValue().withM(DynamoDBExecutor.toItem(classData)));
        assertClassMetadata(DynamoDBExecutor.toEntity(Map.of("configured", legacyConfigured), MetadataHolder.class).getConfigured().get(0));

        final var v2Configured = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(
                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(classData))));
        assertClassMetadata(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("configured", v2Configured), MetadataHolder.class)
                .getConfigured()
                .get(0));

        final Map<String, Object> exposure = Map.of("readOnly", "from-database");
        assertEquals("from-database", DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(exposure), MetadataLeaf.class).getReadOnly());
        assertEquals("from-database",
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                        .toEntity(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(exposure), MetadataLeaf.class)
                        .getReadOnly());
    }

    @ParameterizedTest
    @EnumSource(Sdk.class)
    void nativeBeansAndArraysRetainTheirOriginalMappingContexts(final Sdk sdk) {
        final Map<String, Object> direct = contextLeafMap(true);
        final Map<String, Object> json = contextLeafMap(false);
        final ContextHolder holder = sdk.read(Map.of("direct", direct, "array", List.of(direct), "list", List.of(json), "arrays", List.of(List.of(json))),
                ContextHolder.class);

        assertContextLeaf(holder.getDirect(), true);
        assertContextLeaf(holder.getArray()[0], true);
        assertContextLeaf(holder.getList().get(0), false);
        assertContextLeaf(holder.getArrays().get(0)[0], false);
    }

    // ---- Number inference, exact decimals, non-finite numbers, and key collisions ----

    @ParameterizedTest
    @EnumSource(Sdk.class)
    void nativeNestedNumberWrappersAndMapKeysRetainScalarInferenceAndDistinctDecimals(final Sdk sdk) {
        for (final boolean numericAttribute : new boolean[] { false, true }) {
            for (final String text : List.of("20", "1.25")) {
                final Object value = numericAttribute ? (text.equals("20") ? (Object) Integer.valueOf(20) : Double.valueOf(1.25)) : text;
                final Map<String, Object> leaf = Map.of("optional", value, "abacus", value, "nullable", value, "held", value, "nested", value);
                final NumberHolder result = sdk.read(Map.of("leaves", List.of(leaf)), NumberHolder.class);
                assertNumberWrappers(result.getLeaves().get(0), text);
            }
        }

        for (final Object emptyValue : java.util.Arrays.asList("null", "", null)) {
            final Map<String, Object> leaf = new LinkedHashMap<>();
            leaf.put("optional", emptyValue);
            assertEquals(Optional.empty(), sdk.read(Map.of("leaves", List.of(leaf)), NumberHolder.class).getLeaves().get(0).getOptional());
        }

        for (final String key : List.of("20", "1.25", "null", "")) {
            for (final boolean binaryValue : new boolean[] { false, true }) {
                final Object value = binaryValue ? ByteBuffer.wrap(new byte[] { 1, -2 }) : "value";
                final Map<String, Object> map = Map.of(key, value);
                final NumberHolder result = sdk.read(Map.of("numberKeys", map, "optionalKeys", map), NumberHolder.class);
                assertNumberKeys(result, key);
                for (final Object actual : List.of(result.getNumberKeys().values().iterator().next(), result.getOptionalKeys().values().iterator().next())) {
                    if (binaryValue) {
                        if (sdk == Sdk.V1) {
                            assertEquals(ByteBuffer.wrap(new byte[] { 1, -2 }), actual);
                        } else {
                            assertArrayEquals(new byte[] { 1, -2 }, assertInstanceOf(byte[].class, actual));
                        }
                    } else {
                        assertEquals("value", actual);
                    }
                }
            }
        }

        final BigDecimal number = new BigDecimal("9007199254740993.01");
        final Map<String, Object> leaf = Map.of("scalar", number, "wrapped", number);
        final Map<String, Object> keys = Map.of("9007199254740993.01", "first", "9007199254740993.02", "second");
        assertExactNumbers(
                sdk.read(Map.of("single", leaf, "children", List.of(leaf), "numbers", List.of(number), "keys", keys, "wrapped", number), ExactNumbers.class));
    }

    @Test
    void distinctDecimalSpellingsNonFiniteNumbersAndFractionsRoundTripAcrossSdks() {
        final BigDecimal scaled = new BigDecimal("1.00");
        final Scores expectedScores = new Scores(Set.of(1.0d, scaled), Map.of(1.0d, "double", scaled, "scaled"));
        final Statistics expectedStats = new Statistics(List.of(1, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY), Optional.of(Double.NaN),
                new DecimalLeaf(Double.NEGATIVE_INFINITY, Optional.of(Double.POSITIVE_INFINITY)));
        final Fraction ratio = Fraction.of(3, 4);
        final Ratios expectedRatios = new Ratios(List.of(ratio), Map.of("part", ratio), new DecimalLeaf(ratio, Optional.of(ratio)));

        forEachSdk(sdk -> {
            assertEquals(expectedScores, sdk.roundTrip(expectedScores, Scores.class));
            assertEquals(expectedStats, sdk.roundTrip(expectedStats, Statistics.class));
            assertThrows(IllegalArgumentException.class, () -> sdk.roundTrip(new DecimalLeaf(Double.NaN, Optional.empty()), DecimalLeaf.class));
            assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("average", Double.POSITIVE_INFINITY), Statistics.class));
            assertEquals(expectedRatios, sdk.roundTrip(expectedRatios, Ratios.class));

            final String key = "9007199254740993.12345678901234567890";
            final Optional<Number> expectedKey = Optional.of(new BigDecimal(key));
            final NativeKeys item = sdk.read(Map.of("bytes", Map.of(key, ByteBuffer.wrap(new byte[] { 1, 2 })), "child", Map.of("entries", Map.of(key, "NaN"))),
                    NativeKeys.class);
            assertArrayEquals(new byte[] { 1, 2 }, item.bytes().get(expectedKey));
            assertEquals(Map.of(expectedKey, Optional.of(Double.NaN)), item.child().entries());

            for (final String invalid : List.of("NaN", "Infinity", "-Infinity")) {
                for (final String property : List.of("bytes", "buffers")) {
                    assertThrows(NumberFormatException.class,
                            () -> sdk.read(Map.of(property, Map.of(invalid, ByteBuffer.wrap(new byte[] { 1, 2 }))), NativeKeys.class));
                }
                assertThrows(NumberFormatException.class, () -> sdk.read(Map.of("child", Map.of("entries", Map.of(invalid, "1"))), NativeKeys.class));
            }

            for (final Double number : List.of(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
                final String text = number.toString();
                final DecimalLeaf leaf = new DecimalLeaf(7, Optional.of(number));
                final Map<String, Object> child = Map.of("scalar", 7, "wrapped", text);
                final Map<String, Object> statsItem = Map.of("child", child, "children", List.of(child), "readings", List.of(text, 3), "indexed",
                        Map.of("key", text));
                assertEquals(new NativeStatistics(leaf, List.of(leaf), List.of(Optional.of(number), Optional.of(3)), Map.of("key", Optional.of(number))),
                        sdk.read(statsItem, NativeStatistics.class));

                assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("child", Map.of("wrapped", number)), NativeStatistics.class));
                assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("readings", List.of(3, number)), NativeStatistics.class));
                assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("indexed", Map.of("key", number)), NativeStatistics.class));
            }
        });
    }

    @Test
    void stringAndNumberSetsAndNonFiniteNumericLiteralsRemainDistinctAcrossSdks() {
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

        for (final String text : List.of("+Infinity", "-NaN", "+NaN", "NaN ", " Infinity", "\t-Infinity\n")) {
            final var number = new AttributeValue().withN(text);
            final var numSet = new AttributeValue().withNS("2", text);
            assertThrows(NumberFormatException.class, () -> DynamoDBExecutor.toEntity(Map.of("single", number), FloatingPoint.class));
            assertThrows(NumberFormatException.class, () -> DynamoDBExecutor.toEntity(Map.of("values", numSet), FloatingPoint.class));
            assertThrows(NumberFormatException.class,
                    () -> DynamoDBExecutor.toEntity(Map.of("values", new AttributeValue().withL(number)), FloatingPoint.class));
            assertEquals(List.of("2", text), DynamoDBExecutor.toMap(Map.of("values", numSet)).get("values"));

            final var v2Number = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN(text);
            final var v2Numbers = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNs(List.of("2", text));
            final var v2List = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(v2Number));
            for (final var item : List.of(Map.of("single", v2Number), Map.of("values", v2Numbers), Map.of("values", v2List))) {
                assertThrows(NumberFormatException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(item, FloatingPoint.class));
            }
            assertEquals(List.of("2", text), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toMap(Map.of("values", v2Numbers)).get("values"));
        }
    }

    @Test
    void jsonContainersPreserveExactNumberTokensFormattedNumbersAndRejectKeyCollisions() {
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

        for (final String value : List.of("9,007,199,254,740,993.01", "12345678901234567890123456789012345678", "1,200.50")) {
            final String json = "{\"direct\":\"" + value + "\",\"wrapped\":\"" + value + "\"}";
            final Number expectedNum = value.equals("1,200.50") ? (Number) Double.valueOf(1200.5) : new BigDecimal(value.replace(",", ""));
            final Prices prices = DynamoDBExecutor.toEntity(Map.of("amounts", new AttributeValue(json)), Prices.class);
            assertEquals(expectedNum, prices.amounts().direct);
            assertEquals(Optional.of(expectedNum), prices.amounts().wrapped);
        }

        final var legacyColliding = new AttributeValue().withM(Map.of("1", new AttributeValue("first"), "01", new AttributeValue("second")));
        final var v2Colliding = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(Map.of("1", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("first"), "01",
                        software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("second")));
        final String collidingJson = "{\"1\":null,\"01\":\"second\"}";
        for (final String name : List.of("ids", "amounts", "wrapped")) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of(name, legacyColliding), Keyed.class));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of(name, new AttributeValue(collidingJson)), Keyed.class));
            assertThrows(IllegalArgumentException.class,
                    () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of(name, v2Colliding), Keyed.class));
            assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                    .toEntity(Map.of(name, software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS(collidingJson)), Keyed.class));
        }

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

    // ---- Fraction round-trips and malformed fraction text ----

    @Test
    void numberSlotsReadFractionRoundTripsAndRejectMalformedFractionText() {
        final Map<String, AttributeValue> v1Written = DynamoDBExecutor.toItem(writtenFractionBean());
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Written = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                .toItem(writtenFractionBean());

        final Map<String, AttributeValue> v1NumberMap = Map.of("number", new AttributeValue().withS("1/4"));
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2NumberMap = Map.of("number",
                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("1/4"));

        assertAll(() -> assertEquals("3/4", v1Written.get("number").getS()), () -> assertEquals("3/4", v2Written.get("number").s()),
                () -> assertFractionReadBack(DynamoDBExecutor.toEntity(v1Written, FractionNumbers.class), "v1"),
                () -> assertFractionReadBack(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Written, FractionNumbers.class), "v2"),
                () -> assertEquals(List.of(Fraction.of(1, 3), 5),
                        DynamoDBExecutor
                                .toEntity(Map.of("numbers", new AttributeValue().withL(new AttributeValue("1/3"), new AttributeValue().withN("5"))),
                                        FractionNumbers.class)
                                .getNumbers()),
                () -> assertEquals(List.of(Fraction.of(1, 3), 5),
                        com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                                .toEntity(Map
                                        .of("numbers",
                                                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(
                                                        software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("1/3"),
                                                        software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("5")))),
                                        FractionNumbers.class)
                                .getNumbers()),
                () -> assertEquals(Fraction.of(1, 4),
                        DynamoDBExecutor.toEntity(Map.of("direct", new AttributeValue().withM(v1NumberMap)), FractionOuter.class).getDirect().getNumber()),
                () -> assertEquals(Fraction.of(1, 4), DynamoDBExecutor
                        .toEntity(Map.of("list", new AttributeValue().withL(new AttributeValue().withM(v1NumberMap))), FractionOuter.class)
                        .getList()
                        .get(0)
                        .getNumber()),
                () -> assertEquals(Fraction.of(1, 4),
                        com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                                .toEntity(Map.of("direct", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(v2NumberMap)),
                                        FractionOuter.class)
                                .getDirect()
                                .getNumber()),
                () -> assertEquals(Fraction.of(1, 4),
                        com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                                .toEntity(
                                        Map.of("list",
                                                software.amazon.awssdk.services.dynamodb.model.AttributeValue
                                                        .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(v2NumberMap)))),
                                        FractionOuter.class)
                                .getList()
                                .get(0)
                                .getNumber()),
                () -> assertEquals(Fraction.of(3, 4),
                        DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", new AttributeValue("3/4")))), Number.class).get(0)),
                () -> assertEquals(Fraction.of(3, 4), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(
                        QueryResponse.builder().items(List.of(Map.of("v", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("3/4")))).build(),
                        Number.class).get(0)),
                () -> assertThrows(NumberFormatException.class, () -> DynamoDBExecutor.toEntity(Map.of("number", new AttributeValue("abc")),
                        FractionNumbers.class)),
                () -> assertThrows(NumberFormatException.class,
                        () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("number",
                                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("abc")), FractionNumbers.class)),
                () -> assertThrows(NumberFormatException.class,
                        () -> DynamoDBExecutor.toEntity(Map.of("number", new AttributeValue("1/0")), FractionNumbers.class)),
                () -> assertThrows(NumberFormatException.class, () -> DynamoDBExecutor.toEntity(Map.of("number", new AttributeValue(" 3/4")),
                        FractionNumbers.class)),
                () -> assertThrows(NumberFormatException.class,
                        () -> DynamoDBExecutor.toEntity(Map.of("number", new AttributeValue("3/-4")), FractionNumbers.class)),
                () -> assertThrows(NumberFormatException.class,
                        () -> DynamoDBExecutor.toEntity(Map.of("numbers", new AttributeValue().withL(new AttributeValue("1/0"))), FractionNumbers.class)),
                () -> assertEquals(5, DynamoDBExecutor.toEntity(Map.of("number", new AttributeValue().withN("5")), FractionNumbers.class).getNumber()),
                () -> assertEquals(1.5, DynamoDBExecutor.toEntity(Map.of("number", new AttributeValue().withN("1.5")), FractionNumbers.class).getNumber()),
                () -> assertEquals(Optional.of(7),
                        DynamoDBExecutor.toEntity(Map.of("optionalNumber", new AttributeValue().withN("7")), FractionNumbers.class).getOptionalNumber()));
    }

    // ---- Generic format cache isolation ----

    @Test
    void oneEntryPerPropertySupportsNumericTemporalAndOrdinaryBindings() throws ReflectiveOperationException {
        for (int round = 0; round < 2; round++) {
            assertEquals(FORMATTED_DATE, readMixed("date", "20240102"));
            assertEquals(0.5d, readMixed("number", "\"50%\""));
            assertEquals(Optional.of(50L), readMixed("wrapper", "50"));
            assertEquals("20240102", readMixed("text", "\"20240102\""));
        }

        final Map<?, ?> cached = (Map<?, ?>) formatCache().get(MixedBox.class);
        assertEquals(List.of("value"), List.copyOf(cached.keySet()));
    }

    @ParameterizedTest
    @CsvSource({ "false, false, false", "false, false, true", "false, true, false", "false, true, true", "true, false, false", "true, false, true",
            "true, true, false", "true, true, true" })
    void classDateFormatsAreIndependentOfGenericReadOrder(final boolean sdkV2, final boolean wrapperFirst, final boolean nativeWarmup) {
        if (wrapperFirst) {
            assertDateWrapper(sdkV2, nativeWarmup);
            assertFormattedDate(sdkV2, false);
        } else {
            assertFormattedDate(sdkV2, false);
            assertDateWrapper(sdkV2, nativeWarmup);
        }

        for (final boolean nativeContainers : List.of(false, true)) {
            assertFormattedDate(sdkV2, nativeContainers);
            assertDateWrapper(sdkV2, nativeContainers);
        }
    }

    @ParameterizedTest
    @CsvSource({ "false, false, false", "false, false, true", "false, true, false", "false, true, true", "true, false, false", "true, false, true",
            "true, true, false", "true, true, true" })
    void classNumberFormatsAreIndependentOfGenericReadOrder(final boolean sdkV2, final boolean wrapperFirst, final boolean nativeWarmup) {
        if (wrapperFirst) {
            assertNumberWrapper(sdkV2, nativeWarmup);
            assertMissingPercentRejected(sdkV2);
        } else {
            assertMissingPercentRejected(sdkV2);
            assertNumberWrapper(sdkV2, nativeWarmup);
        }

        for (final boolean nativeContainers : List.of(false, true)) {
            final NumberCacheRoot root = readFormatCache(sdkV2, NumberCacheRoot.class, "numbers", "50%", nativeContainers);
            assertEquals(0.5d, root.numbers.get(0).value);
            assertNumberWrapper(sdkV2, nativeContainers);
        }
        assertMissingPercentRejected(sdkV2);
    }

    @ParameterizedTest
    @CsvSource({ "false, false", "false, true", "true, false", "true, true" })
    void inheritedPropertiesUseTheOwningBeansFormatConfiguration(final boolean sdkV2, final boolean formattedFirst) {
        if (formattedFirst) {
            assertInheritedFormattedDate(sdkV2);
            assertInheritedUnformattedDate(sdkV2);
        } else {
            assertInheritedUnformattedDate(sdkV2);
            assertInheritedFormattedDate(sdkV2);
        }
        assertInheritedFormattedDate(sdkV2);
        assertInheritedUnformattedDate(sdkV2);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void genericFormatsRemainIndependentDuringConcurrentCacheInitialization(final boolean sdkV2) throws Exception {
        final var workers = Executors.newFixedThreadPool(2);
        final CountDownLatch start = new CountDownLatch(1);
        try {
            final var dates = workers.submit(() -> {
                start.await();
                for (int i = 0; i < 50; i++) {
                    assertFormattedDate(sdkV2, false);
                }
                return null;
            });
            final var wrappers = workers.submit(() -> {
                start.await();
                for (int i = 0; i < 50; i++) {
                    assertDateWrapper(sdkV2, false);
                }
                return null;
            });
            start.countDown();
            dates.get(10, TimeUnit.SECONDS);
            wrappers.get(10, TimeUnit.SECONDS);
        } finally {
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(10, TimeUnit.SECONDS), "Cache initialization workers must stop before the next cold-cache test");
        }
    }

    // ---- Helpers & fixtures ----

    private static ClassValue<?> formatCache() throws ReflectiveOperationException {
        final Field field = TypedJson.class.getDeclaredField("propertyFormats");
        field.setAccessible(true);
        return (ClassValue<?>) field.get(null);
    }

    private static Object readMixed(final String binding, final String token) throws ReflectiveOperationException {
        final Type<?> type = Type.of(MixedBindings.class.getField(binding).getGenericType());
        return ((MixedBox<?>) TypedJson.read("{\"value\":" + token + "}", type)).value;
    }

    private static void assertFormattedDate(final boolean sdkV2, final boolean nativeContainers) {
        final DateCacheRoot root = readFormatCache(sdkV2, DateCacheRoot.class, "dates", DATE_TOKEN, nativeContainers);
        assertEquals(FORMATTED_DATE, root.dates.get(0).value);
    }

    private static void assertDateWrapper(final boolean sdkV2, final boolean nativeContainers) {
        final DateCacheRoot root = readFormatCache(sdkV2, DateCacheRoot.class, "wrappers", 7L, nativeContainers);
        assertEquals(Optional.of(7L), root.wrappers.get(0).value);
    }

    private static void assertNumberWrapper(final boolean sdkV2, final boolean nativeContainers) {
        final NumberCacheRoot root = readFormatCache(sdkV2, NumberCacheRoot.class, "wrappers", 50L, nativeContainers);
        assertEquals(Optional.of(50L), root.wrappers.get(0).value);
    }

    private static void assertMissingPercentRejected(final boolean sdkV2) {
        assertThrows(ParsingException.class, () -> readFormatCache(sdkV2, NumberCacheRoot.class, "numbers", 50L, false));
    }

    private static void assertInheritedFormattedDate(final boolean sdkV2) {
        final InheritedCacheRoot root = readFormatCache(sdkV2, InheritedCacheRoot.class, "formatted", DATE_TOKEN, false);
        assertEquals(FORMATTED_DATE, root.formatted.get(0).value);
    }

    private static void assertInheritedUnformattedDate(final boolean sdkV2) {
        final InheritedCacheRoot root = readFormatCache(sdkV2, InheritedCacheRoot.class, "unformatted", DATE_TOKEN, false);
        assertEquals(new Date(DATE_TOKEN), root.unformatted.get(0).value);
    }

    private static <T> T readFormatCache(final boolean sdkV2, final Class<T> target, final String property, final Object value,
            final boolean nativeContainers) {
        final Map<String, Object> leaf = Map.of("value", value);
        if (sdkV2) {
            final var item = nativeContainers ? Map.of(property,
                    software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder()
                            .l(software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder()
                                    .m(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(leaf))
                                    .build())
                            .build())
                    : com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(Map.of(property, List.of(leaf)));
            return com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(item, target);
        }

        final var item = nativeContainers ? Map.of(property, new AttributeValue().withL(new AttributeValue().withM(DynamoDBExecutor.toItem(leaf))))
                : DynamoDBExecutor.toItem(Map.of(property, List.of(leaf)));
        return DynamoDBExecutor.toEntity(item, target);
    }

    private static Map<String, Object> contextLeafMap(final boolean databaseMapping) {
        final String date = databaseMapping ? "2026-12-31" : "31/12/2026";
        final String readOnly = "from-database";
        return Map.of("date", date, "readOnly", readOnly, "child", Map.of("date", date, "readOnly", readOnly), "path.value", readOnly);
    }

    private static void assertContextLeaf(final ContextLeaf leaf, final boolean databaseMapping) {
        final String expected = databaseMapping ? "from-database" : "default";
        assertEquals(LocalDate.of(2026, 12, 31), leaf.getDate());
        assertEquals(LocalDate.of(2026, 12, 31), leaf.getChild().getDate());
        assertEquals(expected, leaf.getReadOnly());
        assertEquals(expected, leaf.getChild().getReadOnly());
        assertEquals(expected, leaf.getPath().getValue());
    }

    private static void assertExactNumbers(final ExactNumbers actual) {
        final BigDecimal first = new BigDecimal("9007199254740993.01");
        final DecimalLeaf expected = new DecimalLeaf(first, Optional.of(first));
        assertEquals(expected, actual.single());
        assertEquals(List.of(expected), actual.children());
        assertEquals(List.of(first), actual.numbers());
        assertEquals(Optional.of(first), actual.wrapped().value());
        assertEquals(Map.of(Optional.of(first), "first", Optional.of(new BigDecimal("9007199254740993.02")), "second"), actual.keys());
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

    private static FractionNumbers writtenFractionBean() {
        final FractionNumbers numbers = new FractionNumbers();
        numbers.setId("1");
        numbers.setNumber(Fraction.of(3, 4));
        numbers.setObject(Fraction.of(1, 2));
        numbers.setFraction(Fraction.of(-5, 6));
        numbers.setOptionalNumber(Optional.of(Fraction.of(2, 3)));
        return numbers;
    }

    private static void assertFractionReadBack(final FractionNumbers read, final String sdk) {
        assertAll(sdk, () -> assertSame(Fraction.class, read.getNumber().getClass()), () -> assertEquals(Fraction.of(3, 4), read.getNumber()),
                () -> assertEquals("1/2", read.getObject()), () -> assertEquals(Fraction.of(-5, 6), read.getFraction()),
                () -> assertEquals(Optional.of(Fraction.of(2, 3)), read.getOptionalNumber()));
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

    public record DecimalLeaf(Number scalar, Optional<Number> wrapped) {
    }

    public record Ratios(List<Number> measurements, Map<String, Number> lookup, DecimalLeaf child) {
    }

    public record Scores(Set<Number> scores, Map<Number, String> labels) {
    }

    public record Statistics(List<Number> values, Optional<Number> average, DecimalLeaf details) {
    }

    public record NativeStatistics(DecimalLeaf child, List<DecimalLeaf> children, List<Optional<Number>> readings, Map<String, Optional<Number>> indexed) {
    }

    public record NativeKeys(Map<Optional<Number>, byte[]> bytes, Map<Optional<Number>, ByteBuffer> buffers, NativeIndex child) {
    }

    public record NativeIndex(SequencedMap<Optional<Number>, Optional<Number>> entries) {
    }

    public record FloatingPoint(Double single, List<Double> values) {
    }

    public static class FormattedNumbers {
        @JsonXmlField(numberFormat = "#,##0.####################")
        public Number direct;
        @JsonXmlField(numberFormat = "#,##0.####################")
        public Optional<Number> wrapped;
    }

    public record Prices(FormattedNumbers amounts) {
    }

    public record Keyed(Map<Long, String> ids, Map<Number, String> amounts, Map<Optional<Number>, String> wrapped) {
    }

    public record ExactNumbers(DecimalLeaf single, List<DecimalLeaf> children, List<Number> numbers, Map<Optional<Number>, String> keys,
            Holder<Optional<Number>> wrapped) {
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

    public static class ContextHolder {
        private ContextLeaf direct;
        private ContextLeaf[] array;
        private List<ContextLeaf> list;
        private List<ContextLeaf[]> arrays;

        public ContextLeaf getDirect() {
            return direct;
        }

        public void setDirect(final ContextLeaf value) {
            direct = value;
        }

        public ContextLeaf[] getArray() {
            return array;
        }

        public void setArray(final ContextLeaf[] value) {
            array = value;
        }

        public List<ContextLeaf> getList() {
            return list;
        }

        public void setList(final List<ContextLeaf> value) {
            list = value;
        }

        public List<ContextLeaf[]> getArrays() {
            return arrays;
        }

        public void setArrays(final List<ContextLeaf[]> value) {
            arrays = value;
        }
    }

    public static class ContextLeaf {
        @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY)
        private String readOnly = "default";
        @JsonXmlField(dateFormat = "dd/MM/uuuu")
        private LocalDate date;
        private ContextLeaf child;
        private PathLeaf path = new PathLeaf();

        public String getReadOnly() {
            return readOnly;
        }

        public void setReadOnly(final String value) {
            readOnly = value;
        }

        public LocalDate getDate() {
            return date;
        }

        public void setDate(final LocalDate value) {
            date = value;
        }

        public ContextLeaf getChild() {
            return child;
        }

        public void setChild(final ContextLeaf value) {
            child = value;
        }

        public PathLeaf getPath() {
            return path;
        }

        public void setPath(final PathLeaf value) {
            path = value;
        }
    }

    public static class PathLeaf {
        private String value = "default";

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    public static class FractionNumbers {
        private String id;
        private Number number;
        private Object object;
        private Fraction fraction;
        private Optional<Number> optionalNumber;
        private List<Number> numbers;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Number getNumber() {
            return number;
        }

        public void setNumber(final Number number) {
            this.number = number;
        }

        public Object getObject() {
            return object;
        }

        public void setObject(final Object object) {
            this.object = object;
        }

        public Fraction getFraction() {
            return fraction;
        }

        public void setFraction(final Fraction fraction) {
            this.fraction = fraction;
        }

        public Optional<Number> getOptionalNumber() {
            return optionalNumber;
        }

        public void setOptionalNumber(final Optional<Number> optionalNumber) {
            this.optionalNumber = optionalNumber;
        }

        public List<Number> getNumbers() {
            return numbers;
        }

        public void setNumbers(final List<Number> numbers) {
            this.numbers = numbers;
        }
    }

    public static class FractionOuter {
        private FractionNumbers direct;
        private List<FractionNumbers> list;

        public FractionNumbers getDirect() {
            return direct;
        }

        public void setDirect(final FractionNumbers direct) {
            this.direct = direct;
        }

        public List<FractionNumbers> getList() {
            return list;
        }

        public void setList(final List<FractionNumbers> list) {
            this.list = list;
        }
    }

    public static class MixedBindings {
        public MixedBox<Date> date;
        public MixedBox<Number> number;
        public MixedBox<Optional<Long>> wrapper;
        public MixedBox<String> text;
    }

    @JsonXmlConfig(dateFormat = "yyyyMMdd", timeZone = "UTC", numberFormat = "0%")
    public static class MixedBox<T> {
        public T value;

        @JsonXmlField(numberFormat = "#,##0.00")
        public Optional<Long> formatted;
    }

    public static class DateCacheRoot {
        public List<DateBox<Date>> dates;
        public List<DateBox<Optional<Long>>> wrappers;
    }

    @JsonXmlConfig(dateFormat = "yyyyMMdd", timeZone = "UTC")
    public static class DateBox<T> {
        public T value;
        @JsonXmlField(numberFormat = "#,##0.00")
        public Optional<Long> formatted;
    }

    public static class NumberCacheRoot {
        public List<NumberBox<Double>> numbers;
        public List<NumberBox<Optional<Long>>> wrappers;
    }

    @JsonXmlConfig(numberFormat = "0%")
    public static class NumberBox<T> {
        public T value;
        @JsonXmlField(numberFormat = "#,##0.00")
        public Optional<Long> formatted;
    }

    public static class InheritedCacheRoot {
        public List<FormattedDateBox> formatted;
        public List<UnformattedDateBox> unformatted;
    }

    public static class BaseDateBox {
        public Date value;
        @JsonXmlField(numberFormat = "#,##0.00")
        public Optional<Long> formatted;
    }

    @JsonXmlConfig(dateFormat = "yyyyMMdd", timeZone = "UTC")
    public static class FormattedDateBox extends BaseDateBox {
    }

    public static class UnformattedDateBox extends BaseDateBox {
    }
}
