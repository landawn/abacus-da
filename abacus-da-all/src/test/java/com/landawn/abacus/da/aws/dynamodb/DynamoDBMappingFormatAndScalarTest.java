/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.landawn.abacus.annotation.JsonXmlConfig;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBase.MappingContext;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.util.Fn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Nullable;

/**
 * SDK v1 scalar target and formatted numeric wrapper tests: boolean conversion rules across contexts,
 * field/class number formats, date-format precedence (including Jackson and Fastjson annotations),
 * and recursive generic JSON format resolution.
 */
public class DynamoDBMappingFormatAndScalarTest {

    private static final String FORMATTED_NUMBER = "1,234.50";

    // ---- Boolean targets across item, direct bean, JSON, and single-value contexts ----

    @ParameterizedTest
    @CsvSource(delimiter = '|', ignoreLeadingAndTrailingWhitespace = false, value = { "1|true", "y|true", "Y|true", "true|true", "TRUE|true", "tRuE|true",
            " Y|true", " true |true", "0|false", "-1|false", "n|false", "N|false", "false|false", "FALSE|false", " n |false" })
    void acceptedBooleanTextConvertsInEveryContext(final String text, final boolean expected) {
        assertReadsEverywhereAs(s(text), expected);
        assertReadsEverywhereAs(n(text), expected);
        final Flags json = json("{\"boxed\":\"" + text + "\",\"primitive\":\"" + text + "\"}");
        assertAll(() -> assertEquals(expected, json.getBoxed()), () -> assertEquals(expected, json.isPrimitive()));
    }

    @Test
    void boolAttributeMapsDirectly() {
        assertReadsEverywhereAs(new AttributeValue().withBOOL(true), true);
        assertReadsEverywhereAs(new AttributeValue().withBOOL(false), false);
    }

    @ParameterizedTest
    @ValueSource(strings = { "yes", "T", "2", "1.0", "01", "abc" })
    void unacceptedBooleanTextIsRejectedInEveryContext(final String text) {
        assertRejectedEverywhere(s(text));
        assertRejectedEverywhere(n(text));
        assertThrows(IllegalArgumentException.class, () -> json("{\"boxed\":\"" + text + "\"}"));
        assertThrows(IllegalArgumentException.class, () -> json("{\"primitive\":\"" + text + "\"}"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "  " })
    void blankBooleanTextFollowsItemAndJsonContextRules(final String text) {
        final Flags item = DynamoDBExecutor.toEntity(Map.of("boxed", s(text), "primitive", s(text)), Flags.class);
        final Flags nested = DynamoDBExecutor.toEntity(Map.of("nested", m(s(text), s(text))), BooleanRoot.class).getNested();
        final Flags element = DynamoDBExecutor.toEntity(Map.of("list", l(m(s(text), s(text)))), BooleanRoot.class).getList().get(0);
        final Flags json = json("{\"boxed\":\"" + text + "\",\"primitive\":\"" + text + "\"}");

        assertAll(() -> assertEquals(Boolean.FALSE, item.getBoxed()), () -> assertFalse(item.isPrimitive()),
                () -> assertEquals(Boolean.FALSE, nested.getBoxed()), () -> assertFalse(nested.isPrimitive()),
                () -> assertEquals(Boolean.FALSE, DynamoDBExecutor.toValue(s(text), Boolean.class)),
                () -> assertEquals(Boolean.FALSE, DynamoDBExecutor.toValue(s(text), boolean.class)),
                () -> assertEquals(List.of(Boolean.FALSE), DynamoDBExecutor.toList(List.of(Map.of("flag", s(text))), Boolean.class)),
                () -> assertEquals(List.of(Boolean.FALSE), DynamoDBExecutor.toList(List.of(Map.of("flag", s(text))), boolean.class)),
                () -> assertNull(element.getBoxed()), () -> assertFalse(element.isPrimitive()), () -> assertNull(json.getBoxed()),
                () -> assertFalse(json.isPrimitive()));
    }

    @Test
    void nullBooleanAttributeIsNullForBoxedAndFalseForPrimitive() {
        final AttributeValue nul = new AttributeValue().withNULL(true);
        final Flags item = DynamoDBExecutor.toEntity(Map.of("boxed", nul, "primitive", nul), Flags.class);
        final BooleanRoot root = DynamoDBExecutor
                .toEntity(Map.of("nested", m(nul, nul), "list", l(m(nul, nul)), "json", s("{\"boxed\":null,\"primitive\":null}")), BooleanRoot.class);

        assertAll(() -> assertNull(item.getBoxed()), () -> assertFalse(item.isPrimitive()), () -> assertNull(root.getNested().getBoxed()),
                () -> assertFalse(root.getNested().isPrimitive()), () -> assertNull(root.getList().get(0).getBoxed()),
                () -> assertFalse(root.getList().get(0).isPrimitive()), () -> assertNull(root.getJson().getBoxed()),
                () -> assertFalse(root.getJson().isPrimitive()), () -> assertNull(DynamoDBExecutor.toValue(nul, Boolean.class)),
                () -> assertEquals(Boolean.FALSE, DynamoDBExecutor.toValue(nul, boolean.class)),
                () -> assertEquals(Collections.singletonList(null), DynamoDBExecutor.toList(List.of(Map.of("flag", nul)), Boolean.class)),
                () -> assertEquals(List.of(Boolean.FALSE), DynamoDBExecutor.toList(List.of(Map.of("flag", nul)), boolean.class)));
    }

    @Test
    void jsonAndNativeNumberTokensFollowStrictIntegerBooleanRule() {
        assertAll(() -> assertEquals(Boolean.TRUE, json("{\"boxed\":1,\"primitive\":1}").getBoxed()),
                () -> assertTrue(json("{\"boxed\":1,\"primitive\":1}").isPrimitive()), () -> assertEquals(Boolean.FALSE, json("{\"boxed\":0}").getBoxed()),
                () -> assertEquals(Boolean.FALSE, json("{\"boxed\":-1}").getBoxed()), () -> assertFalse(json("{\"primitive\":-1}").isPrimitive()),
                () -> assertThrows(IllegalArgumentException.class, () -> json("{\"boxed\":1.0}")),
                () -> assertThrows(IllegalArgumentException.class, () -> json("{\"primitive\":1.0}")),
                () -> assertThrows(IllegalArgumentException.class, () -> json("{\"boxed\":2}")),
                () -> assertThrows(IllegalArgumentException.class, () -> json("{\"boxed\":10000000000}")),
                () -> assertEquals(Boolean.TRUE, mappedBean(Map.of("boxed", 1, "primitive", 1)).getBoxed()),
                () -> assertTrue(mappedBean(Map.of("boxed", 1, "primitive", 1)).isPrimitive()),
                () -> assertEquals(Boolean.FALSE, mappedBean(Map.of("boxed", 0)).getBoxed()),
                () -> assertEquals(Boolean.FALSE, mappedBean(Map.of("boxed", -1)).getBoxed()),
                () -> assertFalse(mappedBean(Map.of("primitive", -1)).isPrimitive()),
                () -> assertEquals(Boolean.TRUE, mappedBean(Map.of("boxed", (short) 1)).getBoxed()),
                () -> assertEquals(Boolean.TRUE, mappedBean(Map.of("boxed", (byte) 1)).getBoxed()),
                () -> assertEquals(Boolean.FALSE, mappedBean(Map.of("boxed", (short) -1)).getBoxed()),
                () -> assertThrows(IllegalArgumentException.class, () -> mappedBean(Map.of("boxed", 2))),
                () -> assertThrows(IllegalArgumentException.class, () -> mappedBean(Map.of("primitive", 2))),
                () -> assertThrows(IllegalArgumentException.class, () -> mappedBean(Map.of("boxed", 1L))),
                () -> assertThrows(IllegalArgumentException.class, () -> mappedBean(Map.of("boxed", 1.0d))),
                () -> assertThrows(IllegalArgumentException.class, () -> mappedBean(Map.of("boxed", 1.0f))),
                () -> assertThrows(IllegalArgumentException.class, () -> mappedBean(Map.of("boxed", BigDecimal.ONE))));
    }

    // ---- Formatted numeric wrappers ----

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void fieldFormattedNumericWrappersUseNumericElementConversion(final boolean jsonBacked) {
        final Map<String, Object> values = Map.of("directLong", FORMATTED_NUMBER, "optionalLong", FORMATTED_NUMBER, "abacusLong", FORMATTED_NUMBER,
                "nullableLong", FORMATTED_NUMBER, "heldLong", FORMATTED_NUMBER, "number", FORMATTED_NUMBER, "nestedNumber", FORMATTED_NUMBER);

        final NestedRoot root = DynamoDBExecutor.toEntity(Map.of("fieldLeaves", nestedLeaf(values, jsonBacked)), NestedRoot.class);
        final FieldFormattedLeaf leaf = root.getFieldLeaves().get(0);

        assertEquals(1234L, leaf.getDirectLong());
        assertEquals(Optional.of(1234L), leaf.getOptionalLong());
        assertEquals(1234L, leaf.getAbacusLong().get());
        assertEquals(1234L, leaf.getNullableLong().get());
        assertEquals(1234L, leaf.getHeldLong().value());
        assertEquals(Optional.of(1234.5d), leaf.getNumber());
        assertEquals(Optional.of(1234.5d), leaf.getNestedNumber().value());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void classAndExplicitFieldFormatsApplyToTheirDeclaredTargets(final boolean jsonBacked) {
        final Map<String, Object> values = Map.of("directNumber", FORMATTED_NUMBER, "optionalNumber", FORMATTED_NUMBER, "heldLong", FORMATTED_NUMBER);

        final NestedRoot root = DynamoDBExecutor.toEntity(Map.of("classLeaves", nestedLeaf(values, jsonBacked)), NestedRoot.class);
        final ClassFormattedLeaf leaf = root.getClassLeaves().get(0);

        assertEquals(1234.5d, leaf.getDirectNumber());
        assertEquals(Optional.of(1234.5d), leaf.getOptionalNumber());
        assertEquals(1234L, leaf.getHeldLong().value());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void formattedIntegralWrappersRetainPrecisionBeyondDoubleAndRejectTrailingContent(final boolean jsonBacked) {
        final String exactNumber = "9,007,199,254,740,993.00";
        final long expected = 9007199254740993L;
        final Map<String, Object> values = Map.of("directLong", exactNumber, "optionalLong", exactNumber, "abacusLong", exactNumber, "nullableLong",
                exactNumber, "heldLong", exactNumber);

        final NestedRoot root = DynamoDBExecutor.toEntity(Map.of("fieldLeaves", nestedLeaf(values, jsonBacked)), NestedRoot.class);
        final FieldFormattedLeaf leaf = root.getFieldLeaves().get(0);

        assertEquals(expected, leaf.getDirectLong());
        assertEquals(Optional.of(expected), leaf.getOptionalLong());
        assertEquals(expected, leaf.getAbacusLong().get());
        assertEquals(expected, leaf.getNullableLong().get());
        assertEquals(expected, leaf.getHeldLong().value());

        assertThrows(ParsingException.class, () -> DynamoDBExecutor
                .toEntity(Map.of("fieldLeaves", nestedLeaf(Map.of("optionalLong", FORMATTED_NUMBER + " trailing"), jsonBacked)), NestedRoot.class));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void explicitWrapperFormatsSupportAllNumericTypesExactValuesAndNegativeZero(final boolean jsonBacked) {
        final ClassFormattedLeaf leaf = classFormattedLeaf(Map.of("integer", "2,147,483,647.99", "shortNumber", "32,767.99", "byteNumber", "-128.99",
                "floatNumber", FORMATTED_NUMBER, "doubleNumber", FORMATTED_NUMBER, "bigDecimal", "12,345,678,901,234,567,890.123456789", "bigInteger",
                "12,345,678,901,234,567,890.99", "currency", "USD 1234.50"), jsonBacked);

        assertEquals(Optional.of(Integer.MAX_VALUE), leaf.getInteger());
        assertEquals(Optional.of(Short.MAX_VALUE), leaf.getShortNumber());
        assertEquals(Optional.of(Byte.MIN_VALUE), leaf.getByteNumber());
        assertEquals(Optional.of(1234.5f), leaf.getFloatNumber());
        assertEquals(Optional.of(1234.5d), leaf.getDoubleNumber());
        assertEquals(Optional.of(new BigDecimal("12345678901234567890.123456789")), leaf.getBigDecimal());
        assertEquals(Optional.of(new BigInteger("12345678901234567890")), leaf.getBigInteger());
        assertEquals(Optional.of(new BigDecimal("1234.50")), leaf.getCurrency());

        final Map<String, Object> exactValues = Map.of("bigDecimal", "9,007,199,254,740,993.01", "bigInteger", "12,345,678,901,234,567,890.00", "floatNumber",
                "-0.00", "doubleNumber", "-0.00", "optionalNumber", "-0.00");
        for (int i = 0; i < 2; i++) {
            final ClassFormattedLeaf exact = classFormattedLeaf(exactValues, jsonBacked);
            assertEquals(Optional.of(new BigDecimal("9007199254740993.01")), exact.getBigDecimal());
            assertEquals(Optional.of(new BigInteger("12345678901234567890")), exact.getBigInteger());
            assertEquals(Optional.of(-0.0f), exact.getFloatNumber());
            assertEquals(Optional.of(-0.0d), exact.getDoubleNumber());
            assertEquals(Optional.of(-0.0d), exact.getOptionalNumber());
        }
    }

    @Test
    void formattedNumberParsingIsIsolatedAcrossThreads() throws Exception {
        final CountDownLatch start = new CountDownLatch(1);
        final List<Future<?>> futures = new ArrayList<>();

        try (ExecutorService executor = Executors.newFixedThreadPool(4)) {
            for (int i = 0; i < 4; i++) {
                final Map<String, Object> values = Map.of("bigDecimal", "9,007,199,254,740,993.0" + i, "doubleNumber", "1,00" + i + ".50");
                final BigDecimal expectedDecimal = new BigDecimal("9007199254740993.0" + i);
                final double expectedDouble = 1000.5d + i;
                futures.add(executor.submit(() -> {
                    assertTrue(start.await(5, TimeUnit.SECONDS), "Mapping workers did not start");

                    for (int j = 0; j < 100; j++) {
                        final ClassFormattedLeaf leaf = classFormattedLeaf(values, (j & 1) == 0);
                        assertEquals(Optional.of(expectedDecimal), leaf.getBigDecimal());
                        assertEquals(Optional.of(expectedDouble), leaf.getDoubleNumber());
                    }

                    return null;
                }));
            }

            start.countDown();

            for (final Future<?> future : futures) {
                future.get(20, TimeUnit.SECONDS);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void classNumberFormatLeavesWrappersConsistentWithJsonRoundTrips(final boolean numbersAsText) {
        final ClassFormatDefaultsLeaf original = new ClassFormatDefaultsLeaf();
        original.directLong = 1234L;
        original.optionalLong = Optional.of(1234L);
        original.optionalNumber = Optional.of(1234);
        original.abacusLong = com.landawn.abacus.util.u.Optional.of(1234L);
        original.nullableLong = Nullable.of(1234L);
        original.nestedNumber = Holder.of(Optional.of(1234));
        original.emptyFormat = Optional.of(1234L);
        original.blankFormat = Optional.of(1234L);
        final NestedRoot originalRoot = new NestedRoot();
        originalRoot.setDefaultLeaves(List.of(original));

        final ClassFormatDefaultsLeaf jsonLeaf = DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(originalRoot), NestedRoot.class).getDefaultLeaves().get(0);
        final Object number = numbersAsText ? "1234" : 1234L;
        final Map<String, Object> values = Map.of("directLong", "USD 1234.00", "optionalLong", number, "optionalNumber", number, "abacusLong", number,
                "nullableLong", number, "nestedNumber", number, "emptyFormat", number, "blankFormat", number);
        final ClassFormatDefaultsLeaf nativeLeaf = DynamoDBExecutor.toEntity(Map.of("defaultLeaves", nestedLeaf(values)), NestedRoot.class)
                .getDefaultLeaves()
                .get(0);

        for (final ClassFormatDefaultsLeaf leaf : List.of(jsonLeaf, nativeLeaf)) {
            assertEquals(1234L, leaf.directLong);
            assertEquals(Optional.of(1234L), leaf.optionalLong);
            assertEquals(1234L, leaf.optionalNumber.orElseThrow().longValue());
            assertEquals(1234L, leaf.abacusLong.get());
            assertEquals(1234L, leaf.nullableLong.get());
            assertEquals(1234L, leaf.nestedNumber.value().orElseThrow().longValue());
            assertEquals(Optional.of(1234L), leaf.emptyFormat);
            assertEquals(Optional.of(1234L), leaf.blankFormat);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void wrapperFormatsTrimPatternWhitespaceAndPreserveQuotedSpaces(final boolean jsonBacked) {
        final Map<String, Object> values = Map.of("directLong", FORMATTED_NUMBER, "optionalLong", FORMATTED_NUMBER, "nestedDecimal", "9,007,199,254,740,993.01",
                "doubleValue", "-0.00", "currency", "USD 1234.50", "spacedValue", " 12.50 ");
        final PaddedFormatLeaf leaf = DynamoDBExecutor.toEntity(Map.of("paddedLeaves", nestedLeaf(values, jsonBacked)), NestedRoot.class)
                .getPaddedLeaves()
                .get(0);

        assertEquals(1234L, leaf.directLong);
        assertEquals(Optional.of(1234L), leaf.optionalLong);
        assertEquals(Optional.of(new BigDecimal("9007199254740993.01")), leaf.nestedDecimal.value());
        assertEquals(Optional.of(-0.0d), leaf.doubleValue);
        assertEquals(Optional.of(new BigDecimal("1234.50")), leaf.currency);
        assertEquals(Optional.of(new BigDecimal("12.50")), leaf.spacedValue);
    }

    @ParameterizedTest
    @ValueSource(strings = { "currency", "spacedValue" })
    void trimmingPatternsDoesNotRemoveRequiredQuotedAffixes(final String property) {
        final String value = property.equals("currency") ? "USD1234.50" : "12.50";
        assertThrows(ParsingException.class, () -> DynamoDBExecutor.toEntity(Map.of("paddedLeaves", nestedLeaf(Map.of(property, value))), NestedRoot.class));
    }

    // ---- Date-format precedence over number formats ----

    @ParameterizedTest
    @ValueSource(strings = { "optionalLong", "optionalNumber", "abacusLong", "nullableLong", "heldLong", "nestedNumber", "paddedDate", "dateOnly" })
    void dateFormatsTakePrecedenceOverNumberFormatsInNativeAndJsonContainers(final String property) {
        for (final String value : List.of(FORMATTED_NUMBER, "not a number")) {
            final Map<String, Object> values = Map.of(property, value);
            final UnsupportedOperationException jsonFailure = assertThrows(UnsupportedOperationException.class,
                    () -> DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(Map.of("leaves", List.of(values))), FormatPrecedenceRoot.class));
            final UnsupportedOperationException nativeFailure = assertThrows(UnsupportedOperationException.class,
                    () -> DynamoDBExecutor.toEntity(Map.of("leaves", nestedLeaf(values)), FormatPrecedenceRoot.class));

            assertTrue(jsonFailure.getMessage().contains("date format") && jsonFailure.getMessage().contains("." + property), jsonFailure.getMessage());
            assertEquals(jsonFailure.getMessage(), nativeFailure.getMessage());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void blankAndControlDateOverridesStillAllowNumericWrapperFormats(final boolean jsonBacked) {
        final Map<String, Object> values = Map.of("blankDate", FORMATTED_NUMBER, "blankJacksonDate", FORMATTED_NUMBER, "blankDateOverridesJackson",
                FORMATTED_NUMBER, "controlJacksonDate", FORMATTED_NUMBER, "controlDateOverridesJackson", FORMATTED_NUMBER);
        final FormatPrecedenceLeaf leaf = DynamoDBExecutor.toEntity(Map.of("leaves", nestedLeaf(values, jsonBacked)), FormatPrecedenceRoot.class).leaves.get(0);

        assertEquals(Optional.of(1234L), leaf.blankDate);
        assertEquals(Optional.of(1234L), leaf.blankJacksonDate);
        assertEquals(Optional.of(1234L), leaf.blankDateOverridesJackson);
        assertEquals(Optional.of(1234L), leaf.controlJacksonDate);
        assertEquals(Optional.of(1234L), leaf.controlDateOverridesJackson);
    }

    @ParameterizedTest
    @ValueSource(strings = { "jacksonLong", "jacksonNested", "jacksonNumber", "jacksonDateOnly", "unicodeJacksonDate", "unicodeFieldDate", "fastjsonLong",
            "fastjsonNested", "fastjsonOverridesJackson", "emptyFastjsonFallsThrough", "unicodeFastjsonDate", "fieldDateOverridesFastjson" })
    void jacksonAndFastjsonDateFormatsRetainAnnotationPrecedence(final String property) {
        final List<String> inputs = property.startsWith("unicode") ? List.of(FORMATTED_NUMBER) : List.of(FORMATTED_NUMBER, "not a number");
        for (final String value : inputs) {
            final UnsupportedOperationException expected = assertThrows(UnsupportedOperationException.class,
                    () -> ParserUtil.getBeanInfo(FormatPrecedenceLeaf.class).getPropInfo(property).readPropValue(value));

            for (final boolean jsonBacked : List.of(false, true)) {
                final UnsupportedOperationException actual = assertThrows(UnsupportedOperationException.class,
                        () -> DynamoDBExecutor.toEntity(Map.of("leaves", nestedLeaf(Map.of(property, value), jsonBacked)), FormatPrecedenceRoot.class));
                assertEquals(expected.getMessage(), actual.getMessage());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "blankFastjsonDate", "controlFastjsonDate", "blankFieldOverridesFastjson", "controlFieldOverridesFastjson", "emptyFastjsonDate" })
    void fastjsonEmptyAndTrimEmptyDatePatternsAllowWrapperNumberFormats(final String property) {
        for (final boolean jsonBacked : List.of(false, true)) {
            final FormatPrecedenceRoot root = DynamoDBExecutor.toEntity(Map.of("leaves", nestedLeaf(Map.of(property, FORMATTED_NUMBER), jsonBacked)),
                    FormatPrecedenceRoot.class);
            assertEquals(Optional.of(1234L), ParserUtil.getBeanInfo(FormatPrecedenceLeaf.class).getPropValue(root.leaves.get(0), property));
        }
    }

    // ---- Recursive generic and mixed JSON formatted beans ----

    @Test
    void jsonContainersMixedTokensAliasesAndGenericCyclesRetainFormattedReads() {
        final Map<String, Object> leaf = Map.of("optionalLong", FORMATTED_NUMBER, "nestedDecimal", "9,007,199,254,740,993.01");
        final JsonContainerRoot containerRoot = DynamoDBExecutor.toEntity(
                DynamoDBExecutor.toItem(Map.of("byName", Map.of("first", leaf), "array", List.of(leaf), "optional", leaf, "nested", leaf, "children",
                        List.of(Map.of("child", leaf, "array", List.of(leaf))), "generic", List.of(Map.of("value", FORMATTED_NUMBER)))),
                JsonContainerRoot.class);

        for (final PaddedFormatLeaf result : List.of(containerRoot.byName.get("first"), containerRoot.array[0], containerRoot.optional.orElseThrow(),
                containerRoot.nested.value().orElseThrow(), containerRoot.children.get(0).child, containerRoot.children.get(0).array[0])) {
            assertEquals(Optional.of(1234L), result.optionalLong);
            assertEquals(Optional.of(new BigDecimal("9007199254740993.01")), result.nestedDecimal.value());
        }
        assertEquals(Optional.of(1234L), containerRoot.generic.get(0).value);

        final String mixedJson = "[{\"amount\":\"1,234.50\",\"decimal\":9007199254740993.0100,\"optionalDecimal\":9007199254740993.0100,"
                + "\"date\":1,\"character\":65,\"negativeZero\":-0.0,\"formattedInteger\":1234.5,\"raw\":{\"n\":9007199254740993.0100},"
                + "\"alias\":\"1,234.50\",\"readOnly\":\"overwrite\",\"ignored.child\":1}]";
        final JsonMixedLeaf mixedLeaf = DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(Map.of("leaves", mixedJson)), JsonMixedRoot.class).leaves.get(0);
        assertEquals(Optional.of(1234L), mixedLeaf.amount);
        assertEquals(new BigDecimal("9007199254740993.0100"), mixedLeaf.decimal);
        assertEquals(Optional.of(new BigDecimal("9007199254740993.0100")), mixedLeaf.optionalDecimal);
        assertEquals(new java.util.Date(1), mixedLeaf.date);
        assertEquals('A', mixedLeaf.character);
        assertEquals(-0.0d, mixedLeaf.negativeZero);
        assertEquals(1234, mixedLeaf.formattedInteger);
        assertEquals(Optional.of(1234L), mixedLeaf.renamed);
        assertEquals("default", mixedLeaf.readOnly);
        assertTrue(mixedLeaf.raw.contains("9007199254740993.0100"), mixedLeaf.raw);

        final JsonRecursiveRoot recRoot = DynamoDBExecutor.toEntity(
                DynamoDBExecutor.toItem(Map.of("leaves", "[{\"amount\":null,\"held\":null,\"child\":{\"amount\":\"1,234.50\"}}]")), JsonRecursiveRoot.class);
        final JsonRecursiveLeaf recLeaf = recRoot.leaves.get(0);
        assertEquals(Optional.empty(), recLeaf.amount);
        assertEquals(N.fromJson("{\"amount\":null,\"held\":null}", JsonRecursiveLeaf.class).held, recLeaf.held);
        assertEquals(Optional.of(1234L), recLeaf.child.amount);

        for (final String badJson : List.of("[{\"amount\":\"1,234.50 trailing\"}]", "[{\"amount\":true}]", "[{\"amount\":\"1,234.50\"} trailing]")) {
            assertThrows(ParsingException.class, () -> DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(Map.of("leaves", badJson)), JsonMixedRoot.class),
                    badJson);
        }

        final JsonMixedLeaf aliasOrder = DynamoDBExecutor.toEntity(
                DynamoDBExecutor.toItem(Map.of("leaves", "[{\"canonical\":\"1,234.50\",\"alias\":\"2,345.50\",\"canonical\":\"3,456.50\"}]")),
                JsonMixedRoot.class).leaves.get(0);
        assertEquals(Optional.of(3456L), aliasOrder.renamed);

        final JsonGenericCycleRoot cycleRoot = DynamoDBExecutor.toEntity(
                DynamoDBExecutor.toItem(Map.of("leaves", "[{\"value\":\"1,234.50\",\"child\":{\"value\":\"2,345.50\"}}]")), JsonGenericCycleRoot.class);
        assertEquals(1234L, cycleRoot.leaves.get(0).value);
        assertEquals(Optional.of(2345L), cycleRoot.leaves.get(0).child.value);

        assertEquals(Optional.of(1234L),
                DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(Map.of("leaves", "[{\"amount\":1234.5}]")), JsonMixedRoot.class).leaves.get(0).amount);
        assertThrows(UnsupportedOperationException.class,
                () -> DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(Map.of("leaves", List.of(Map.of("leaf", "{\"optionalLong\":\"1,234.50\"}")))),
                        JsonContainerFormatRoot.class));

        final String growing = "[{\"value\":9007199254740993.0100,\"child\":{\"value\":[9007199254740993.0100],"
                + "\"child\":{\"value\":[[9007199254740993.0100]]}}}]";
        final JsonUnformattedCycleRoot unformatted = DynamoDBExecutor.toEntity(
                DynamoDBExecutor.toItem(Map.of("growing", growing, "stable", "[{\"value\":7,\"child\":{\"value\":8}}]")), JsonUnformattedCycleRoot.class);
        final BigDecimal exact = new BigDecimal("9007199254740993.0100");
        assertEquals(exact, unformatted.growing.get(0).value);
        assertEquals(List.of(exact), unformatted.growing.get(0).child.value);
        assertEquals(List.of(List.of(exact)), unformatted.growing.get(0).child.child.value);
        assertEquals(7L, unformatted.stable.get(0).value);
        assertEquals(8L, unformatted.stable.get(0).child.value);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void recursiveGenericCyclesFollowShiftingRotatingAndReachableFormats(final boolean jsonBacked) {
        final Map<String, Object> shifting = Map.of("child",
                Map.of("child", Map.of("amount", "9,007,199,254,740,993.50", "child", Map.of("child", Map.of("amount", "2,345.50")))));
        final JsonShiftingCycleRoot shiftingRoot = DynamoDBExecutor.toEntity(Map.of("leaves", recursiveLeaves(shifting, jsonBacked)),
                JsonShiftingCycleRoot.class);
        assertEquals(Optional.of(9007199254740993L), shiftingRoot.leaves.get(0).child.child.amount);
        assertEquals(Optional.of(Optional.of(2345L)), shiftingRoot.leaves.get(0).child.child.child.child.amount);

        final Map<String, Object> rotating = Map.of("child", Map.of("child", Map.of("child", Map.of("amount", FORMATTED_NUMBER))));
        final JsonRotatingCycleRoot rotatingRoot = DynamoDBExecutor.toEntity(Map.of("leaves", recursiveLeaves(rotating, jsonBacked)),
                JsonRotatingCycleRoot.class);
        assertEquals(Optional.of(1234L), rotatingRoot.leaves.get(0).child.child.child.amount);

        final Map<String, Object> argRotated = Map.of("child", Map.of("child", Map.of("value", Map.of("amount", FORMATTED_NUMBER))));
        final Map<String, Object> introduced = Map.of("child", Map.of("value", Map.of("amount", FORMATTED_NUMBER)));
        final JsonArgumentCycleRoot argRoot = DynamoDBExecutor.toEntity(
                Map.of("rotated", recursiveLeaves(argRotated, jsonBacked), "introduced", recursiveLeaves(introduced, jsonBacked)), JsonArgumentCycleRoot.class);
        assertEquals(Optional.of(1234L), argRoot.rotated.get(0).child.child.value.amount);
        assertEquals(Optional.of(1234L), argRoot.introduced.get(0).child.value.amount);
    }

    // ---- Helpers & fixtures ----

    private static void assertReadsEverywhereAs(final AttributeValue value, final boolean expected) {
        final Flags item = DynamoDBExecutor.toEntity(Map.of("boxed", value, "primitive", value), Flags.class);
        final BooleanRoot root = DynamoDBExecutor.toEntity(Map.of("nested", m(value, value), "list", l(m(value, value))), BooleanRoot.class);
        final Flags nested = root.getNested();
        final Flags element = root.getList().get(0);
        final List<Map<String, AttributeValue>> rows = List.of(Map.of("flag", value));

        assertAll(() -> assertEquals(expected, item.getBoxed()), () -> assertEquals(expected, item.isPrimitive()),
                () -> assertEquals(expected, nested.getBoxed()), () -> assertEquals(expected, nested.isPrimitive()),
                () -> assertEquals(expected, element.getBoxed()), () -> assertEquals(expected, element.isPrimitive()),
                () -> assertEquals(expected, DynamoDBExecutor.toValue(value, Boolean.class)),
                () -> assertEquals(expected, DynamoDBExecutor.toValue(value, boolean.class)),
                () -> assertEquals(List.of(expected), DynamoDBExecutor.toList(rows, Boolean.class)),
                () -> assertEquals(List.of(expected), DynamoDBExecutor.toList(rows, boolean.class)));
    }

    private static void assertRejectedEverywhere(final AttributeValue value) {
        final List<Map<String, AttributeValue>> rows = List.of(Map.of("flag", value));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("boxed", value), Flags.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("primitive", value), Flags.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("nested", m(value, value)), BooleanRoot.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("list", l(m(value, value))), BooleanRoot.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toValue(value, Boolean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toValue(value, boolean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(rows, Boolean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(rows, boolean.class)));
    }

    private static Flags json(final String jsonText) {
        return DynamoDBExecutor.toEntity(Map.of("json", s(jsonText)), BooleanRoot.class).getJson();
    }

    private static Flags mappedBean(final Map<String, Object> values) {
        return DynamoDBExecutorBase.toEntity(values, N.typeOf(Flags.class), Fn.identity(), MappingContext.MAPPED_BEAN);
    }

    private static AttributeValue s(final String text) {
        return new AttributeValue().withS(text);
    }

    private static AttributeValue n(final String text) {
        return new AttributeValue().withN(text);
    }

    private static AttributeValue m(final AttributeValue boxed, final AttributeValue primitive) {
        return new AttributeValue().withM(Map.of("boxed", boxed, "primitive", primitive));
    }

    private static AttributeValue l(final AttributeValue... elements) {
        return new AttributeValue().withL(elements);
    }

    private static AttributeValue recursiveLeaves(final Map<String, Object> node, final boolean jsonBacked) {
        return jsonBacked ? nestedLeaf(node, true) : new AttributeValue().withL(nativeRecursiveNode(node));
    }

    @SuppressWarnings("unchecked")
    private static AttributeValue nativeRecursiveNode(final Map<String, Object> node) {
        final Map<String, AttributeValue> attributes = new LinkedHashMap<>();
        node.forEach((name, value) -> attributes.put(name,
                value instanceof Map ? nativeRecursiveNode((Map<String, Object>) value) : DynamoDBExecutor.toItem(Map.of(name, value)).get(name)));
        return new AttributeValue().withM(attributes);
    }

    private static ClassFormattedLeaf classFormattedLeaf(final Map<String, Object> values, final boolean jsonBacked) {
        return DynamoDBExecutor.toEntity(Map.of("classLeaves", nestedLeaf(values, jsonBacked)), NestedRoot.class).getClassLeaves().get(0);
    }

    private static AttributeValue nestedLeaf(final Map<String, Object> values, final boolean jsonBacked) {
        return jsonBacked ? DynamoDBExecutor.toItem(Map.of("leaves", List.of(values))).get("leaves") : nestedLeaf(values);
    }

    private static AttributeValue nestedLeaf(final Map<String, Object> values) {
        return new AttributeValue().withL(new AttributeValue().withM(DynamoDBExecutor.toItem(values)));
    }

    public static class Flags {
        private Boolean boxed;
        private boolean primitive;

        public Boolean getBoxed() {
            return boxed;
        }

        public void setBoxed(final Boolean boxed) {
            this.boxed = boxed;
        }

        public boolean isPrimitive() {
            return primitive;
        }

        public void setPrimitive(final boolean primitive) {
            this.primitive = primitive;
        }
    }

    public static class BooleanRoot {
        private Flags nested;
        private List<Flags> list;
        private Flags json;

        public Flags getNested() {
            return nested;
        }

        public void setNested(final Flags nested) {
            this.nested = nested;
        }

        public List<Flags> getList() {
            return list;
        }

        public void setList(final List<Flags> list) {
            this.list = list;
        }

        public Flags getJson() {
            return json;
        }

        public void setJson(final Flags json) {
            this.json = json;
        }
    }

    public static class JsonArgumentCycleRoot {
        public List<JsonArgumentCycle<String, Long, JsonRecursiveLeaf>> rotated;
        public List<JsonIntroducedCycle<String>> introduced;
    }

    public static class JsonArgumentCycle<A, B, C> {
        public A value;
        public JsonArgumentCycle<B, C, List<A>> child;
    }

    public static class JsonIntroducedCycle<T> {
        public T value;
        public JsonIntroducedCycle<JsonRecursiveLeaf> child;
    }

    public static class JsonShiftingCycleRoot {
        public List<JsonShiftingCycle<Long, String>> leaves;
    }

    public static class JsonShiftingCycle<A, B> {
        @JsonXmlField(numberFormat = "#,##0.00")
        public A amount;
        public JsonShiftingCycle<B, Optional<A>> child;
    }

    public static class JsonRotatingCycleRoot {
        public List<JsonRotatingCycle<Long, String, BigDecimal>> leaves;
    }

    public static class JsonRotatingCycle<A, B, C> {
        @JsonXmlField(numberFormat = "#,##0.00")
        public A amount;
        public JsonRotatingCycle<B, C, Optional<A>> child;
    }

    public static class JsonUnformattedCycleRoot {
        public List<JsonGrowingCycle<BigDecimal>> growing;
        public List<JsonStableCycle<Long>> stable;
    }

    public static class JsonGrowingCycle<T> {
        public T value;
        public JsonGrowingCycle<List<T>> child;
    }

    public static class JsonStableCycle<T> {
        public T value;
        public JsonStableCycle<T> child;
    }

    public static class JsonGenericCycleRoot {
        public List<JsonGenericCycle<Long>> leaves;
    }

    public static class JsonGenericCycle<T> {
        @JsonXmlField(numberFormat = "#,##0.00")
        public T value;
        public JsonGenericCycle<Optional<T>> child;
    }

    public static class JsonContainerFormatRoot {
        public List<JsonContainerFormatLeaf> leaves;
    }

    public static class JsonContainerFormatLeaf {
        @JsonXmlField(dateFormat = "long")
        public PaddedFormatLeaf leaf;
    }

    public static class JsonContainerRoot {
        public Map<String, PaddedFormatLeaf> byName;
        public PaddedFormatLeaf[] array;
        public Optional<PaddedFormatLeaf> optional;
        public Holder<Optional<PaddedFormatLeaf>> nested;
        public List<JsonContainerChild> children;
        public List<JsonGenericLeaf<Long>> generic;
    }

    public static class JsonContainerChild {
        public PaddedFormatLeaf child;
        public PaddedFormatLeaf[] array;
    }

    public static class JsonGenericLeaf<T extends Number> {
        @JsonXmlField(numberFormat = "#,##0.00")
        public Optional<T> value;
    }

    public static class JsonMixedRoot {
        public List<JsonMixedLeaf> leaves;
    }

    public static class JsonMixedLeaf {
        @JsonXmlField(numberFormat = "#,##0.00")
        public Optional<Long> amount;
        public BigDecimal decimal;
        public Optional<BigDecimal> optionalDecimal;
        public java.util.Date date;
        public char character;
        public double negativeZero;
        @JsonXmlField(numberFormat = "#,##0.00")
        public int formattedInteger;
        @JsonXmlField(isJsonRawValue = true)
        public String raw;
        @JsonXmlField(name = "canonical", aliases = { "alias" }, numberFormat = "#,##0.00")
        public Optional<Long> renamed;
        @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY)
        public String readOnly = "default";
    }

    public static class JsonRecursiveRoot {
        public List<JsonRecursiveLeaf> leaves;
    }

    public static class JsonRecursiveLeaf {
        @JsonXmlField(numberFormat = "#,##0.00")
        public Optional<Long> amount;
        @JsonXmlField(numberFormat = "#,##0.00")
        public Holder<Optional<BigDecimal>> held;
        public JsonRecursiveLeaf child;
    }

    public static class FormatPrecedenceRoot {
        public List<FormatPrecedenceLeaf> leaves;
    }

    public static class FormatPrecedenceLeaf {
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.alibaba.fastjson2.annotation.JSONField(format = "long")
        public Optional<Long> fastjsonLong;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.alibaba.fastjson2.annotation.JSONField(format = " \tlong\n ")
        public Holder<Optional<Number>> fastjsonNested;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.alibaba.fastjson2.annotation.JSONField(format = "long")
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = " \t\n ")
        public Optional<Long> fastjsonOverridesJackson;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.alibaba.fastjson2.annotation.JSONField(format = "")
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = "long")
        public Optional<Long> emptyFastjsonFallsThrough;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.alibaba.fastjson2.annotation.JSONField(format = "\u2000")
        public Optional<Long> unicodeFastjsonDate;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = "long")
        @com.alibaba.fastjson2.annotation.JSONField(format = " \t\n ")
        public Optional<Long> fieldDateOverridesFastjson;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.alibaba.fastjson2.annotation.JSONField(format = " \t\n ")
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = "long")
        public Optional<Long> blankFastjsonDate;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.alibaba.fastjson2.annotation.JSONField(format = "\u0001")
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = "long")
        public Optional<Long> controlFastjsonDate;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = " \t\n ")
        @com.alibaba.fastjson2.annotation.JSONField(format = "long")
        public Optional<Long> blankFieldOverridesFastjson;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = "\u0001")
        @com.alibaba.fastjson2.annotation.JSONField(format = "long")
        public Optional<Long> controlFieldOverridesFastjson;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.alibaba.fastjson2.annotation.JSONField(format = "")
        public Optional<Long> emptyFastjsonDate;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = "long")
        public Optional<Long> jacksonLong;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = " \tlong\n ")
        public Holder<Optional<Number>> jacksonNested;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = "long")
        public Optional<Number> jacksonNumber;
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = "long")
        public Optional<Number> jacksonDateOnly;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = " \t\n ")
        public Optional<Long> blankJacksonDate;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = " \t\n ")
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = "long")
        public Optional<Long> blankDateOverridesJackson;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = "\u0001")
        public Optional<Long> controlJacksonDate;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = "\u0001")
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = "long")
        public Optional<Long> controlDateOverridesJackson;
        @JsonXmlField(numberFormat = "#,##0.00")
        @com.fasterxml.jackson.annotation.JsonFormat(pattern = "\u2000")
        public Optional<Long> unicodeJacksonDate;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = "\u2000")
        public Optional<Long> unicodeFieldDate;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = "long")
        public Optional<Long> optionalLong;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = "long")
        public Optional<Number> optionalNumber;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = "long")
        public com.landawn.abacus.util.u.Optional<Long> abacusLong;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = "long")
        public Nullable<Long> nullableLong;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = "long")
        public Holder<Long> heldLong;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = "long")
        public Holder<Optional<Number>> nestedNumber;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = " \tlong\n ")
        public Optional<Long> paddedDate;
        @JsonXmlField(dateFormat = "long")
        public Optional<Long> dateOnly;
        @JsonXmlField(numberFormat = "#,##0.00", dateFormat = " \t\n ")
        public Optional<Long> blankDate;
    }

    public static class NestedRoot {
        private List<FieldFormattedLeaf> fieldLeaves;
        private List<ClassFormattedLeaf> classLeaves;
        private List<ClassFormatDefaultsLeaf> defaultLeaves;
        private List<PaddedFormatLeaf> paddedLeaves;

        public List<FieldFormattedLeaf> getFieldLeaves() {
            return fieldLeaves;
        }

        public void setFieldLeaves(final List<FieldFormattedLeaf> value) {
            fieldLeaves = value;
        }

        public List<ClassFormattedLeaf> getClassLeaves() {
            return classLeaves;
        }

        public void setClassLeaves(final List<ClassFormattedLeaf> value) {
            classLeaves = value;
        }

        public List<ClassFormatDefaultsLeaf> getDefaultLeaves() {
            return defaultLeaves;
        }

        public void setDefaultLeaves(final List<ClassFormatDefaultsLeaf> value) {
            defaultLeaves = value;
        }

        public List<PaddedFormatLeaf> getPaddedLeaves() {
            return paddedLeaves;
        }

        public void setPaddedLeaves(final List<PaddedFormatLeaf> value) {
            paddedLeaves = value;
        }
    }

    public static class FieldFormattedLeaf {
        @JsonXmlField(numberFormat = "#,##0.00")
        private Long directLong;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Optional<Long> optionalLong;
        @JsonXmlField(numberFormat = "#,##0.00")
        private com.landawn.abacus.util.u.Optional<Long> abacusLong;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Nullable<Long> nullableLong;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Holder<Long> heldLong;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Optional<Number> number;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Holder<Optional<Number>> nestedNumber;

        public Long getDirectLong() {
            return directLong;
        }

        public void setDirectLong(final Long value) {
            directLong = value;
        }

        public Optional<Long> getOptionalLong() {
            return optionalLong;
        }

        public void setOptionalLong(final Optional<Long> value) {
            optionalLong = value;
        }

        public com.landawn.abacus.util.u.Optional<Long> getAbacusLong() {
            return abacusLong;
        }

        public void setAbacusLong(final com.landawn.abacus.util.u.Optional<Long> value) {
            abacusLong = value;
        }

        public Nullable<Long> getNullableLong() {
            return nullableLong;
        }

        public void setNullableLong(final Nullable<Long> value) {
            nullableLong = value;
        }

        public Holder<Long> getHeldLong() {
            return heldLong;
        }

        public void setHeldLong(final Holder<Long> value) {
            heldLong = value;
        }

        public Optional<Number> getNumber() {
            return number;
        }

        public void setNumber(final Optional<Number> value) {
            number = value;
        }

        public Holder<Optional<Number>> getNestedNumber() {
            return nestedNumber;
        }

        public void setNestedNumber(final Holder<Optional<Number>> value) {
            nestedNumber = value;
        }
    }

    @JsonXmlConfig(numberFormat = "'USD '0.00")
    public static class ClassFormatDefaultsLeaf {
        public Long directLong;
        public Optional<Long> optionalLong;
        public Optional<Number> optionalNumber;
        public com.landawn.abacus.util.u.Optional<Long> abacusLong;
        public Nullable<Long> nullableLong;
        public Holder<Optional<Number>> nestedNumber;
        @JsonXmlField(numberFormat = "")
        public Optional<Long> emptyFormat;
        @JsonXmlField(numberFormat = " \t ")
        public Optional<Long> blankFormat;
    }

    public static class PaddedFormatLeaf {
        @JsonXmlField(numberFormat = " \t#,##0.00 \n")
        public Long directLong;
        @JsonXmlField(numberFormat = " \t#,##0.00 \n")
        public Optional<Long> optionalLong;
        @JsonXmlField(numberFormat = " #,##0.00 ")
        public Holder<Optional<BigDecimal>> nestedDecimal;
        @JsonXmlField(numberFormat = " #,##0.00 ")
        public Optional<Double> doubleValue;
        @JsonXmlField(numberFormat = " 'USD '0.00 ")
        public Optional<BigDecimal> currency;
        @JsonXmlField(numberFormat = " ' '0.00' ' ")
        public Optional<BigDecimal> spacedValue;
    }

    @JsonXmlConfig(numberFormat = "#,##0.00")
    public static class ClassFormattedLeaf {
        private Number directNumber;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Optional<Number> optionalNumber;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Holder<Long> heldLong;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Optional<Integer> integer;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Optional<Short> shortNumber;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Optional<Byte> byteNumber;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Optional<Float> floatNumber;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Optional<Double> doubleNumber;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Optional<BigDecimal> bigDecimal;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Optional<BigInteger> bigInteger;
        @JsonXmlField(numberFormat = "'USD '0.00")
        private Optional<BigDecimal> currency;

        public Number getDirectNumber() {
            return directNumber;
        }

        public void setDirectNumber(final Number value) {
            directNumber = value;
        }

        public Optional<Number> getOptionalNumber() {
            return optionalNumber;
        }

        public void setOptionalNumber(final Optional<Number> value) {
            optionalNumber = value;
        }

        public Holder<Long> getHeldLong() {
            return heldLong;
        }

        public void setHeldLong(final Holder<Long> value) {
            heldLong = value;
        }

        public Optional<Integer> getInteger() {
            return integer;
        }

        public void setInteger(final Optional<Integer> value) {
            integer = value;
        }

        public Optional<Short> getShortNumber() {
            return shortNumber;
        }

        public void setShortNumber(final Optional<Short> value) {
            shortNumber = value;
        }

        public Optional<Byte> getByteNumber() {
            return byteNumber;
        }

        public void setByteNumber(final Optional<Byte> value) {
            byteNumber = value;
        }

        public Optional<Float> getFloatNumber() {
            return floatNumber;
        }

        public void setFloatNumber(final Optional<Float> value) {
            floatNumber = value;
        }

        public Optional<Double> getDoubleNumber() {
            return doubleNumber;
        }

        public void setDoubleNumber(final Optional<Double> value) {
            doubleNumber = value;
        }

        public Optional<BigDecimal> getBigDecimal() {
            return bigDecimal;
        }

        public void setBigDecimal(final Optional<BigDecimal> value) {
            bigDecimal = value;
        }

        public Optional<BigInteger> getBigInteger() {
            return bigInteger;
        }

        public void setBigInteger(final Optional<BigInteger> value) {
            bigInteger = value;
        }

        public Optional<BigDecimal> getCurrency() {
            return currency;
        }

        public void setCurrency(final Optional<BigDecimal> value) {
            currency = value;
        }
    }
}
