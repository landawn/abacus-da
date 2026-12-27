/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.forEachSdk;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.nullableMap;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Amounts;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Labels;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.RawEnumMapBean;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Sdk;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.EnumType;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.Pair;
import com.landawn.abacus.util.Suppliers;
import com.landawn.abacus.util.u.Nullable;

import example.dynamodb.ContainerFactoryFixtures.FactoryList;
import example.dynamodb.ContainerFactoryFixtures.FactoryMap;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

/**
 * Shared cross-SDK (v1 and v2) contracts for typed wrappers, container compatibility,
 * registered container factories, EnumMap metadata, inherited generic containers, and row containers.
 */
public class DynamoDBSharedContainerContractTest {

    private static final String DATE_TEXT = "2026-10-14T12:34:56.123Z";
    private static final BigDecimal AMOUNT = new BigDecimal("9007199254740993.12345678901234567890");
    private static final List<String> ENUM_MAP_CONTEXTS = List.of("list", "map", "optional", "abacusOptional", "nullable", "held");

    // Registrations are permanent and these fixture classes belong only to this test. Register once per class
    // initialization, so running the test again in the same JVM does not see the second registration's false result.
    private static final boolean MAP_FACTORY_REGISTERED = Suppliers.registerForMap(FactoryMap.class, () -> new FactoryMap<>(String.CASE_INSENSITIVE_ORDER));
    private static final boolean LIST_FACTORY_REGISTERED = Suppliers.registerForCollection(FactoryList.class, () -> new FactoryList<>(true));

    // ---- Typed wrappers, pairs, enum codes, and top-level wrappers ----

    @Test
    void nativeBeansAndArraysPreserveScalarWrapperTypeArguments() {
        forEachSdk(sdk -> forEachContext(context -> assertScalarWrappers(readLeaf(sdk, context,
                Map.of("optionalLong", 12, "optionalDate", DATE_TEXT, "optionalEnum", "SECOND", "abacusLong", 12, "nullableLong", 12, "heldLong", 12)))));
    }

    @Test
    void nativeAndSerializedPairsAndEntriesPreserveBothTypeArguments() {
        forEachSdk(sdk -> forEachContext(
                context -> assertAll(() -> assertPairs(readLeaf(sdk, context, Map.of("pair", List.of(11, 12), "entry", Map.of("11", 12)))),
                        () -> assertPairs(readLeaf(sdk, context, Map.of("pair", "[11,12]", "entry", "{\"11\":12}"))))));
    }

    @Test
    void enumCodesDoNotFallBackToOrdinalsInNativeBeansOrArrays() {
        forEachSdk(sdk -> forEachContext(context -> assertAll(() -> assertSame(Status.SECOND, readLeaf(sdk, context, Map.of("coded", 20)).getCoded()),
                () -> assertThrows(IllegalArgumentException.class, () -> readLeaf(sdk, context, Map.of("coded", 1))))));
    }

    @Test
    void resolvedGenericNumberPropertiesUseNumericInference() {
        forEachSdk(sdk -> forEachContext(context -> assertAll(
                () -> assertEquals(12, assertInstanceOf(Integer.class, readNumber(sdk, context, Map.of("value", 12)).getValue())),
                () -> assertEquals(1.25d, assertInstanceOf(Double.class, readNumber(sdk, context, Map.of("value", 1.25d)).getValue())),
                () -> assertNull(readNumber(sdk, context, nullableMap("value")).getValue()), () -> assertNull(readNumber(sdk, context, Map.of()).getValue()))));
    }

    @Test
    void wrapperPropertiesDistinguishExplicitNullFromAbsentValues() {
        forEachSdk(sdk -> forEachContext(context -> {
            final TypedLeaf nil = readLeaf(sdk, context, nullableMap("optionalLong", "optionalDate", "optionalEnum", "abacusLong", "nullableLong", "heldLong"));
            assertAll(() -> assertEquals(Optional.empty(), nil.getOptionalLong()), () -> assertEquals(Optional.empty(), nil.getOptionalDate()),
                    () -> assertEquals(Optional.empty(), nil.getOptionalEnum()),
                    () -> assertEquals(com.landawn.abacus.util.u.Optional.empty(), nil.getAbacusLong()),
                    () -> assertEquals(Nullable.empty(), nil.getNullableLong()), () -> assertNull(nil.getHeldLong().value()));

            final TypedLeaf absent = readLeaf(sdk, context, Map.of());
            assertAll(() -> assertNull(absent.getOptionalLong()), () -> assertNull(absent.getOptionalDate()), () -> assertNull(absent.getOptionalEnum()),
                    () -> assertNull(absent.getAbacusLong()), () -> assertNull(absent.getNullableLong()), () -> assertNull(absent.getHeldLong()));
        }));
    }

    @Test
    void nestedNativeCollectionsRetainDatabaseAndJsonExposureRules() {
        forEachSdk(sdk -> forEachContext(context -> {
            final TypedLeaf leaf = readLeaf(sdk, context, Map.of("children", List.of(Map.of("readOnly", "from-database"))));
            assertEquals(context == Context.LIST ? "default" : "from-database", leaf.getChildren().get(0).getReadOnly());
        }));
    }

    @Test
    void topLevelWrapperRoundTripsAndSerializedBeansRetainTheirDeclaredTypes() {
        forEachSdk(sdk -> {
            final SimpleBean bean = new SimpleBean();
            bean.setName("alpha");
            final WrapperRoot original = new WrapperRoot();
            original.setNumber(Optional.of(123L));
            original.setBean(Optional.of(bean));

            assertAll(() -> assertTopLevelWrappers(sdk.roundTrip(original, WrapperRoot.class)),
                    () -> assertTopLevelWrappers(sdk.read(Map.of("number", "123", "bean", "{\"name\":\"alpha\"}"), WrapperRoot.class)),
                    () -> assertTopLevelWrappers(sdk.read(Map.of("number", 123, "bean", Map.of("name", "alpha")), WrapperRoot.class)));
        });
    }

    @Test
    void topLevelWrapperNullEmptyAndAbsentValuesKeepTheirDefaults() {
        forEachSdk(sdk -> {
            for (final Map<String, Object> item : List.of(nullableMap("number", "bean"), Map.<String, Object> of("number", "", "bean", ""))) {
                final WrapperRoot empty = sdk.read(item, WrapperRoot.class);
                assertEquals(Optional.empty(), empty.getNumber());
                assertEquals(Optional.empty(), empty.getBean());
            }
            final WrapperRoot absent = sdk.read(Map.of(), WrapperRoot.class);
            assertNull(absent.getNumber());
            assertNull(absent.getBean());
        });
    }

    @Test
    void wrappedBeansRetainJsonMetadataForNativeTextAndRoundTripValues() {
        forEachSdk(sdk -> {
            final SimpleBean bean = new SimpleBean();
            bean.setDate(LocalDate.of(2026, 12, 31));
            bean.setCoded(Status.SECOND);
            bean.setReadOnly("stored");
            final WrapperRoot original = new WrapperRoot();
            original.setBean(Optional.of(bean));

            final Map<String, Object> nativeBean = Map.of("date", "31/12/2026", "coded", 20, "readOnly", "stored");
            final String serializedBean = "{\"date\":\"31/12/2026\",\"coded\":20,\"readOnly\":\"stored\"}";
            assertAll(() -> assertWrappedMetadata(sdk.read(Map.of("bean", nativeBean), WrapperRoot.class)),
                    () -> assertWrappedMetadata(sdk.read(Map.of("bean", serializedBean), WrapperRoot.class)),
                    () -> assertWrappedMetadata(sdk.roundTrip(original, WrapperRoot.class)));
        });
    }

    // ---- Container compatibility: immutable, concurrent, queues, collisions, CopyOnWrite ----

    @Test
    void immutableCollectionAndBiMapSupportPopulatedEmptyBinaryNullAndAbsentValues() {
        forEachSdk(sdk -> {
            assertAll(() -> assertImmutableValues(sdk, false), () -> assertImmutableValues(sdk, true));

            for (final boolean emptyBinary : new boolean[] { false, true }) {
                final ByteBuffer source = sourceBuffer(emptyBinary);
                final Map<String, Object> bean = Map.of("name", "alpha", "buffer", source, "bytes", source);
                final ContainerRoot result = sdk.read(Map.of("values", List.of(bean), "index", Map.of("a", bean)), ContainerRoot.class);
                final byte[] expected = emptyBinary ? new byte[0] : new byte[] { 1, 2, -3 };

                assertBinaryBean(result.getValues().iterator().next(), expected);
                assertBinaryBean(result.getIndex().get("a"), expected);
                assertSourceUnchanged(source, emptyBinary);
            }

            for (final Map<String, Object> item : List.of(nullableMap("values", "index"), Map.<String, Object> of())) {
                final ContainerRoot result = sdk.read(item, ContainerRoot.class);
                assertNull(result.getValues());
                assertNull(result.getIndex());
            }
        });
    }

    @Test
    void emptyBooleanMapKeysRemainDistinctFromFalseInJsonContexts() {
        forEachSdk(sdk -> {
            final ByteBuffer source = sourceBuffer(false);
            final Map<String, Object> values = new LinkedHashMap<>();
            values.put("", Map.of("name", "empty", "buffer", source));
            values.put("false", Map.of("name", "false", "buffer", source));
            assertAll(() -> assertBooleanKeys(sdk.read(Map.of("booleanKeys", values), ContainerRoot.class).getBooleanKeys()), () -> assertBooleanKeys(
                    sdk.read(Map.of("list", List.of(Map.of("booleanKeys", values))), ContainerRoot.class).getList().get(0).getBooleanKeys()));
            assertSourceUnchanged(source, false);
        });
    }

    @Test
    void directJsonAndItemMapsRejectConvertedKeyCollisions() {
        forEachSdk(sdk -> {
            final Map<String, Object> keys = collidingLongKeys();
            assertAll(() -> assertCollision(() -> sdk.read(Map.of("direct", Map.of("longKeys", keys)), ContainerRoot.class)),
                    () -> assertCollision(() -> sdk.read(Map.of("array", List.of(Map.of("longKeys", keys))), ContainerRoot.class)),
                    () -> assertCollision(() -> sdk.read(Map.of("longKeys", keys), ContainerRoot.class)),
                    () -> assertCollision(() -> sdk.read(Map.of("list", List.of(Map.of("longKeys", keys))), ContainerRoot.class)));
        });
    }

    @Test
    void directNativeConcurrentMapsReportRejectedEntries() {
        forEachSdk(sdk -> {
            final Map<String, Object> leaf = Map.of("concurrent", nullableMap("nil"));
            assertAll(() -> assertRejectedEntry(() -> sdk.read(Map.of("direct", leaf), ContainerRoot.class)),
                    () -> assertRejectedEntry(() -> sdk.read(Map.of("array", List.of(leaf)), ContainerRoot.class)));
        });
    }

    @Test
    void directNativeBlockingQueuesRetainTypedElementsEmptyBinaryAndDefaults() {
        forEachSdk(sdk -> {
            for (final List<Map<String, Object>> values : List.of(List.of(Map.<String, Object> of("name", "first"), Map.<String, Object> of("name", "second")),
                    List.<Map<String, Object>> of())) {
                final ContainerRoot result = sdk.read(Map.of("direct", Map.of("queue", values), "array", List.of(Map.of("queue", values))),
                        ContainerRoot.class);
                for (final NativeLeaf leaf : List.of(result.getDirect(), result.getArray()[0])) {
                    assertInstanceOf(ArrayBlockingQueue.class, leaf.getQueue());
                    assertEquals(values.isEmpty() ? List.of() : List.of("first", "second"), leaf.getQueue().stream().map(Bean::getName).toList());
                }
            }

            final ByteBuffer source = sourceBuffer(false);
            final Map<String, Object> bean = Map.of("buffer", source, "bytes", source);
            final ContainerRoot result = sdk.read(Map.of("direct", Map.of("queue", List.of(bean))), ContainerRoot.class);
            assertBinaryBean(result.getDirect().getQueue().element(), new byte[] { 1, 2, -3 });
            assertSourceUnchanged(source, false);

            assertNull(sdk.read(Map.of("direct", nullableMap("queue")), ContainerRoot.class).getDirect().getQueue());
            assertNull(sdk.read(Map.of("direct", Map.of()), ContainerRoot.class).getDirect().getQueue());
        });
    }

    @Test
    void scalarAndNativeStringCollectionsPreserveContextsAndDefaults() {
        forEachSdk(sdk -> {
            for (final String text : List.of("plain", "[\"a\",\"b\"]", "null", "", "\"quoted\"")) {
                final Map<String, Object> leaf = Map.of("strings", text);
                final ContainerRoot result = sdk.read(Map.of("direct", leaf, "array", List.of(leaf), "list", List.of(leaf)), ContainerRoot.class);
                assertEquals(List.of(text), result.getDirect().getStrings());
                assertEquals(List.of(text), result.getArray()[0].getStrings());
                final List<String> expectedJson = switch (text) {
                    case "[\"a\",\"b\"]" -> List.of("a", "b");
                    case "null" -> Arrays.asList((String) null);
                    case "" -> null;
                    case "\"quoted\"" -> List.of("quoted");
                    default -> List.of(text);
                };
                assertEquals(expectedJson, result.getList().get(0).getStrings());
            }

            for (final Map<String, Object> leaf : List.of(Map.<String, Object> of("strings", List.of("a", "b")), Map.<String, Object> of("strings", List.of()),
                    nullableMap("strings"), Map.<String, Object> of())) {
                final ContainerRoot result = sdk.read(Map.of("direct", leaf, "array", List.of(leaf), "list", List.of(leaf)), ContainerRoot.class);
                for (final NativeLeaf value : List.of(result.getDirect(), result.getArray()[0], result.getList().get(0))) {
                    assertEquals(leaf.get("strings"), value.getStrings());
                }
            }
        });
    }

    @Test
    void abstractNumberInferenceDoesNotIgnoreInvalidDateFormats() {
        forEachSdk(sdk -> {
            for (final Object value : List.of(20, "20")) {
                final UnsupportedOperationException failure = assertThrows(UnsupportedOperationException.class,
                        () -> sdk.read(Map.of("formatted", List.of(Map.of("value", value))), ContainerRoot.class));
                assertTrue(failure.getMessage().contains("date format") && failure.getMessage().contains(".value"), failure.getMessage());
            }
        });
    }

    @Test
    void topLevelCopyOnWriteListsPreserveTypeOrderDuplicatesAndNulls() {
        forEachSdk(sdk -> {
            for (final List<Object> expected : List.of(Arrays.<Object> asList("a", null, "a", "b"), List.<Object> of())) {
                final CopyOnWriteArrayList<Object> actual = sdk.read(Map.of("copies", expected), ContainerRoot.class).getCopies();
                assertEquals(CopyOnWriteArrayList.class, actual.getClass());
                assertEquals(expected, actual);
            }
            assertNull(sdk.read(nullableMap("copies"), ContainerRoot.class).getCopies());
            assertNull(sdk.read(Map.of(), ContainerRoot.class).getCopies());
        });
    }

    // ---- Container factories, array components, and EnumMap metadata ----

    @Test
    void arrayComponentsDecodeNativeListElementsAndPreserveSequencedOrderAndDefaults() {
        final ByteBuffer source = ByteBuffer.wrap(new byte[] { 9, 1, 2, 8 }).asReadOnlyBuffer().position(1).limit(3);
        final AttributeValue missing = new AttributeValue().withNULL(true);
        final QueryResult binary = new QueryResult()
                .withItems(List.of(Map.of("data", new AttributeValue().withL(new AttributeValue().withB(source), missing))));
        final QueryResult text = new QueryResult().withItems(List.of(Map.of("data", new AttributeValue().withL(new AttributeValue().withS("AQI="), missing))));

        assertArrayEquals(new byte[][] { { 1, 2 }, null }, DynamoDBExecutor.toList(binary, byte[][][].class).getFirst()[0]);
        assertArrayEquals(new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 1, 2 }), null }, DynamoDBExecutor.toList(text, ByteBuffer[][].class).getFirst()[0]);
        assertEquals(1, source.position());
        assertEquals(3, source.limit());

        final var v2Binary = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] { 1, 2 }));
        final var v2Text = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("AwQ=");
        final var v2Missing = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNul(true);
        final var v2List = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(v2Binary, v2Text, v2Missing));
        final QueryResponse page = QueryResponse.builder().items(List.of(Map.of("data", v2List))).build();
        final ByteBuffer[] expected = { ByteBuffer.wrap(new byte[] { 1, 2 }), ByteBuffer.wrap(new byte[] { 3, 4 }), null };
        assertArrayEquals(expected, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(page, ByteBuffer[][].class).getFirst()[0]);

        final QueryResult legacySeq = new QueryResult().withItems(List.of(Map.of("tags", new AttributeValue().withSS("b", "a"))));
        final QueryResponse modernSeq = QueryResponse.builder()
                .items(List.of(Map.of("tags", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromSs(List.of("b", "a")))))
                .build();
        assertEquals(List.of("b", "a"), List.copyOf(DynamoDBExecutor.toList(legacySeq, SequencedSet[].class).getFirst()[0]));
        assertEquals(List.of("b", "a"),
                List.copyOf(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(modernSeq, SequencedSet[].class).getFirst()[0]));

        final QueryResult numbers = new QueryResult()
                .withItems(List.of(Map.of("n", new AttributeValue().withN("7")), Map.of("n", new AttributeValue().withNULL(true))));
        assertEquals(List.of(7L, 0L), DynamoDBExecutor.toList(numbers, long.class));
        assertEquals("7", DynamoDBExecutor.toValue(new AttributeValue().withN("7"), null));
        assertEquals(Optional.empty(), DynamoDBExecutor.toList(numbers, Optional.class).getLast());

        final QueryResponse v2Numbers = QueryResponse.builder()
                .items(List.of(Map.of("n", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("7")),
                        Map.of("n", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNul(true))))
                .build();
        assertEquals(List.of(7L, 0L), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(v2Numbers, long.class));
        assertEquals(Optional.empty(), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(v2Numbers, Optional.class).getLast());

        final var legacyNullKey = new AttributeValue().withM(java.util.Collections.singletonMap(null, new AttributeValue().withN("1")));
        final var modernNullKey = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(java.util.Collections.singletonMap(null, software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("1")));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("item", legacyNullKey), NestedValue.class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("item", modernNullKey), NestedValue.class));
    }

    @Test
    void nativeBinaryAndJsonContainersRetainTheirDifferentFactoryPolicies() {
        assertTrue(MAP_FACTORY_REGISTERED, "The dedicated map fixture must accept its factory before conversion");
        assertTrue(LIST_FACTORY_REGISTERED, "The dedicated collection fixture must accept its factory before conversion");
        final AttributeValue binary = new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1 }));
        final AttributeValue bean = new AttributeValue().withM(Map.of("name", new AttributeValue().withS("value")));
        final FactoryHolder legacy = DynamoDBExecutor.toEntity(
                Map.of("beanMap", new AttributeValue().withM(Map.of("A", bean, "a", bean)), "binaryMap", new AttributeValue().withM(Map.of("A", binary)),
                        "beanList", new AttributeValue().withL(bean), "binaryList", new AttributeValue().withL(binary)),
                FactoryHolder.class);
        assertFactoryPolicies(legacy);

        final var v2Binary = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] { 1 }));
        final var v2Bean = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(Map.of("name", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("value")));
        final FactoryHolder v2 = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                .toEntity(Map.of("beanMap", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(Map.of("A", v2Bean, "a", v2Bean)), "binaryMap",
                        software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromM(Map.of("A", v2Binary)), "beanList",
                        software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(v2Bean)), "binaryList",
                        software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromL(List.of(v2Binary))), FactoryHolder.class);
        assertFactoryPolicies(v2);
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void aRegisteredComparatorCannotDiscardAnInputKeyEvenWhenTheBinaryValuesAgree(final boolean equalValues) {
        final byte[] first = { 1 };
        final byte[] second = equalValues ? first : new byte[] { 2 };
        final AttributeValue legacy = new AttributeValue()
                .withM(Map.of("A", new AttributeValue().withB(ByteBuffer.wrap(first)), "a", new AttributeValue().withB(ByteBuffer.wrap(second))));
        final IllegalArgumentException legacyError = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(Map.of("binaryMap", legacy), FactoryHolder.class));
        assertTrue(legacyError.getMessage().contains("keys collide"), legacyError.getMessage());

        final var modern = software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(Map.of("A", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteArray(first)), "a",
                        software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteArray(second))));
        final IllegalArgumentException modernError = assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(Map.of("binaryMap", modern), FactoryHolder.class));
        assertTrue(modernError.getMessage().contains("keys collide"), modernError.getMessage());
    }

    @ParameterizedTest
    @EnumSource(Sdk.class)
    void nestedImmutableAndEnumContainersKeepDeclaredTypesAndBinaryValues(final Sdk sdk) {
        final Map<String, Object> bean = Map.of("name", "value");
        final Map<String, Object> map = Map.of("MONDAY", bean);
        assertNestedContainers(sdk.read(Map.of("maps", List.of(map), "lists", List.of(List.of(bean)), "enums", List.of(map, Map.of())), ContainerHolder.class));

        final ByteBuffer source = sourceBuffer(false);
        final Map<String, Object> binaryBean = Map.of("buffer", source);
        final Map<String, Object> binaryMap = Map.of("MONDAY", binaryBean);
        final List<Object> binaryList = Arrays.asList(binaryBean, null, binaryBean);
        final ContainerHolder result = sdk.read(Map.of("maps", List.of(binaryMap), "lists", List.of(binaryList), "copies", binaryList), ContainerHolder.class);
        assertBinaryContainers(result);
        if (sdk == Sdk.V1) {
            assertSame(source, result.getMaps().get(0).get("MONDAY").getBuffer());
        }
        assertSourceUnchanged(source, false);
    }

    @ParameterizedTest
    @EnumSource(Sdk.class)
    void rawEnumMapPropertiesRejectMissingEnumKeyMetadataAndKeepNullOrAbsent(final Sdk sdk) {
        final List<Executable> checks = new ArrayList<>();
        for (final boolean empty : new boolean[] { true, false }) {
            final Map<String, Object> entries = empty ? Map.of() : Map.of("MONDAY", "value");
            final Map<String, Object> leaf = Map.of("values", entries);
            for (final String context : ENUM_MAP_CONTEXTS) {
                checks.add(() -> assertMissingEnumKey(() -> sdk.read(Map.of(context, enumMapContainer(context, leaf)), EnumMapContainerBean.class),
                        sdk + ":" + context + ", empty=" + empty));
            }
        }
        assertAll(checks);

        for (final boolean explicitNull : new boolean[] { true, false }) {
            final Map<String, Object> leaf = explicitNull ? nullableMap("values") : Map.of();
            final Map<String, Object> item = new HashMap<>();
            for (final String context : ENUM_MAP_CONTEXTS) {
                item.put(context, enumMapContainer(context, leaf));
            }
            assertNullEnumMapProperties(sdk.read(item, EnumMapContainerBean.class));
        }
    }

    // ---- Inherited generic containers ----

    @Test
    void nativeAndSerializedAttributesRetainInheritedBoundsAndIterableDepth() {
        final Map<String, Object> values = Map.of("amounts", List.of(AMOUNT), "labels", Map.of("7", "first"), "totals", Map.of("3", AMOUNT));
        final List<Number> numberValues = List.of(AMOUNT, 4);
        final Batches batches = new Batches();
        batches.add(numberValues);
        final Totals expectedTotals = new Totals(numberValues, List.of(numberValues), Map.of("a", numberValues), Optional.of(numberValues), batches);
        final Map<String, Object> totalsFields = Map.of("all", numberValues, "groups", List.of(numberValues), "indexed", Map.of("a", numberValues), "wrapped",
                numberValues, "batches", List.of(numberValues));

        forEachSdk(sdk -> {
            final InheritedValues direct = sdk.read(values, InheritedValues.class);
            assertInheritedValues(direct);
            final Envelope nested = sdk.read(Map.of("child", values, "children", List.of(values)), Envelope.class);
            assertInheritedValues(nested.child());
            assertInheritedValues(nested.children().getFirst());
            assertInheritedValues(sdk.roundTrip(direct, InheritedValues.class));
            assertInheritedValues(sdk.roundTrip(nested, Envelope.class).child());

            assertEquals(expectedTotals, sdk.read(totalsFields, Totals.class));
            final TotalsEnvelope envelope = sdk.read(Map.of("child", totalsFields, "children", List.of(totalsFields)), TotalsEnvelope.class);
            assertEquals(expectedTotals, envelope.child());
            assertEquals(List.of(expectedTotals), envelope.children());
            assertEquals(expectedTotals, sdk.roundTrip(expectedTotals, Totals.class));
        });
    }

    @Test
    void dottedAttributesPopulateInheritedSequencedAndImmutableCollectionsAndReindexSets() {
        final Map<String, Object> dirFields = Map.of("all.name", "East", "all.id", 41, "unique.name", "West", "unique.id", 42, "snapshot.name", "South",
                "snapshot.id", 43);
        forEachSdk(sdk -> {
            final Group group = sdk.read(Map.of("branches.name", "East", "branches.id", 41, "members.name", "West"), Group.class);
            assertMember(group.branches, "East", 41L);
            assertMember(group.members, "West", 7L);
            assertTrue(group.members.contains(group.members.getFirst()), "the renamed member must still be reachable by its new hash");

            final Directory directory = sdk.read(dirFields, Directory.class);
            assertMember(directory.all(), "East", 41L);
            assertMember(directory.unique(), "West", 42L);
            assertMember(directory.snapshot(), "South", 43L);

            final Group replaced = sdk.read(Map.of("snapshot.name", "South", "snapshot.id", 43), Group.class);
            assertMember(replaced.snapshot, "South", 43L);
        });
    }

    @Test
    void inheritedBinaryContainersCollisionsRecursiveListsAndRepeatedMapsBehaveAsDocumented() {
        final ByteBuffer source = ByteBuffer.wrap(new byte[] { 0, 11, 22, 0 }, 1, 2).asReadOnlyBuffer();
        final Map<String, Object> binaryValues = Map.of("chunks", List.of(source), "buffers", Map.of("1", source));
        final Map<String, Object> collidingMap = Map.of("labels", Map.of("01", "first", "1", "second"));

        forEachSdk(sdk -> {
            assertBinary(sdk.read(binaryValues, Binary.class));
            assertBinary(sdk.read(Map.of("child", binaryValues), BinaryEnvelope.class).child());
            assertBinary(sdk.read(Map.of("chunks", source, "buffers", Map.of("1", source)), Binary.class));
            assertEquals(1, source.position());

            assertThrows(IllegalArgumentException.class, () -> sdk.read(collidingMap, InheritedValues.class));
            assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("child", collidingMap), Envelope.class));
            assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("labels", "{\"01\":\"first\",\"1\":\"second\"}"), InheritedValues.class));

            final Recursive nativeValues = sdk.read(Map.of("values", List.of(List.of())), Recursive.class);
            assertInstanceOf(Nodes.class, nativeValues.values().getFirst());
            assertInstanceOf(Nodes.class, sdk.read(Map.of("values", "[[]]"), Recursive.class).values().getFirst());
            assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("values", Map.of("unexpected", "shape")), Recursive.class));

            final Repeated repeated = sdk.read(Map.of("values", Map.of("id", 42, "name", "East")), Repeated.class);
            final Wrapped<Member> first = repeated.values().getFirst().orElseThrow();
            assertEquals(1, repeated.values().size());
            assertMember(List.of(first.getFirst().orElseThrow()), "East", 42L);
        });

        final LegacyValues legacy = new LegacyValues(new Reversed<>());
        final AttributeValue binary = new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1, 2 }));
        legacy.attributes().computeIfAbsent("group", key -> new Reversed<>()).put("reading", binary);
        assertEquals(legacy, DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(legacy), LegacyValues.class));

        final SdkValues sdkValues = new SdkValues(new Reversed<>(), new Reversed<>());
        final var number = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("1.00");
        sdkValues.attributes().computeIfAbsent("group", key -> new Reversed<>()).put("reading", number);
        sdkValues.binaries().computeIfAbsent("group", key -> new Reversed<>()).put("reading", SdkBytes.fromByteArray(new byte[] { 1, 2 }));
        final var v2Item = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(sdkValues);
        assertEquals(sdkValues, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Item, SdkValues.class));

        final LegacyGroups legacyGroups = new LegacyGroups(new Reversed<>());
        final Reversed<AttributeValue, String> reading = new Reversed<>();
        reading.put("reading", new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1, 2 })));
        legacyGroups.values().computeIfAbsent("group", key -> new LegacyReadings()).add(reading);
        assertEquals(legacyGroups, DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(legacyGroups), LegacyGroups.class));

        final SdkGroups sdkGroups = new SdkGroups(grouped(number), grouped(SdkBytes.fromByteArray(new byte[] { 1, 2 })));
        final var groupsItem = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(sdkGroups);
        final var groupsResult = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(groupsItem, SdkGroups.class);
        assertEquals("1.00", groupsResult.values().get("group").getFirst().get("reading").n());
        assertEquals(sdkGroups, groupsResult);

        assertEquals(Object.class, DynamoDBExecutorBase.storedElementClass(Type.of(Nodes.class)));
        assertEquals(Object.class, DynamoDBExecutorBase.storedElementClass(Type.of(Expanding.class)));
    }

    @Test
    void typedArrayRowsDecodeWholeBinaryAndFixedContainerComponents() {
        final byte[] bytes = { 0, 11, 22, 0 };
        final ByteBuffer source = ByteBuffer.wrap(bytes, 1, 2).asReadOnlyBuffer();
        final QueryResult query = new QueryResult().withItems(List.of(Map.of("data", new AttributeValue().withB(source))));
        final var blob = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteBuffer(source));
        final QueryResponse response = QueryResponse.builder().items(List.of(Map.of("data", blob))).build();
        for (final Chunks actual : List.of(DynamoDBExecutor.toList(query, Chunks[].class).getFirst()[0],
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(response, Chunks[].class).getFirst()[0])) {
            assertEquals(1, actual.size());
            assertArrayEquals(new byte[] { 11, 22 }, actual.getFirst());
        }
        assertEquals(1, source.position());
        assertEquals(3, source.limit());

        final AttributeValue value = new AttributeValue().withNS(AMOUNT.toString());
        final var v2 = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNs(List.of(AMOUNT.toString()));
        final QueryResult amountsQuery = new QueryResult().withItems(List.of(Map.of("amounts", value)));
        final QueryResponse amountsResponse = QueryResponse.builder().items(List.of(Map.of("amounts", v2))).build();
        assertEquals(List.of(AMOUNT), DynamoDBExecutor.toList(amountsQuery, Amounts[].class).getFirst()[0]);
        assertEquals(List.of(AMOUNT), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(amountsResponse, Amounts[].class).getFirst()[0]);
    }

    // ---- Row containers (sequenced, immutable, comparator collisions) ----

    @ParameterizedTest
    @EnumSource(Sdk.class)
    void rawCollectionComponentsKeepWholeStringAttributeAndSequencedRowsKeepOrder(final Sdk sdk) {
        for (final String text : List.of("[1,2]", "{\"a\":1}", "a,b")) {
            for (final Class<? extends Object[]> target : List.of(Set[].class, TreeSet[].class, List[].class)) {
                final Object[] row;
                if (sdk == Sdk.V1) {
                    final QueryResult page = new QueryResult().withItems(List.of(Map.of("x", new AttributeValue().withS(text))));
                    row = DynamoDBExecutor.toList(page, target).getFirst();
                } else {
                    final var value = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS(text);
                    final var page = QueryResponse.builder().items(List.of(Map.of("x", value))).build();
                    row = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(page, target).getFirst();
                }
                assertEquals(target == List[].class ? List.of(text) : Set.of(text), row[0]);
            }
        }

        final List<String> values = Arrays.asList("third", "first", "third", null);
        final List<String> unique = Arrays.asList("third", "first", null);

        final SequencedMap<?, ?> map = readRow(sdk, SequencedMap.class);
        assertEquals(List.of("z", "a", "b", "empty"), List.copyOf(map.sequencedKeySet()));
        assertEquals(values, new ArrayList<>(map.sequencedValues()));

        final SequencedCollection<?> collection = readRow(sdk, SequencedCollection.class);
        final SequencedSet<?> set = readRow(sdk, SequencedSet.class);
        final ImmutableCollection<?> immutable = readRow(sdk, ImmutableCollection.class);
        final CopyOnWriteArraySet<?> copyOnWrite = readRow(sdk, CopyOnWriteArraySet.class);
        assertEquals(values, new ArrayList<>(collection));
        assertEquals(values, new ArrayList<>(immutable));
        assertEquals(unique, new ArrayList<>(set));
        assertEquals(unique, new ArrayList<>(copyOnWrite));
        assertThrows(UnsupportedOperationException.class, immutable::clear);

        final IllegalArgumentException biMapError = assertThrows(IllegalArgumentException.class, () -> readRow(sdk, ImmutableBiMap.class));
        assertTrue(biMapError.getMessage().contains("Attribute (b, third)"), biMapError.getMessage());
        assertInstanceOf(IllegalArgumentException.class, biMapError.getCause());

        final Map<String, Object> columns = new LinkedHashMap<>();
        columns.put("z", 3);
        columns.put("a", 1);
        final Map<String, Object> propValues = Map.of("columns", columns, "ordered", List.of(3, 1, 3), "unique", List.of(3, 1, 3), "rows", List.of(columns));
        final RowPayload mapped = sdk.read(Map.of("child", propValues), RowPayload.class);
        assertEquals(List.of("z", "a"), List.copyOf(mapped.child().columns().sequencedKeySet()));
        assertEquals(List.of(3L, 1L), List.copyOf(mapped.child().columns().sequencedValues()));
        assertEquals(List.of(3L, 1L, 3L), List.copyOf(mapped.child().ordered()));
        assertEquals(List.of(3L, 1L), List.copyOf(mapped.child().unique()));
        assertEquals(List.of(3L, 1L), List.copyOf(mapped.child().rows().getFirst().sequencedValues()));
    }

    @Test
    void existingMapEntriesAndCaseInsensitiveRowComparatorsRejectCollisions() {
        for (final Map<String, String> item : List.of(Map.of("x", "first", "X", "last"), Map.of("SEED", "new"), Map.of("seed", "new"))) {
            final var legacy = DynamoDBExecutor.toItem(item);
            final var modern = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(item);
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(legacy, DynamoDBSharedContainerContractTest::seededRow));
            assertThrows(IllegalArgumentException.class,
                    () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toMap(modern, DynamoDBSharedContainerContractTest::seededRow));
        }

        final var input = Map.of("another", "new");
        final Map<String, String> expected = Map.of("seed", "original", "another", "new");
        assertEquals(expected, DynamoDBExecutor.toMap(DynamoDBExecutor.toItem(input), DynamoDBSharedContainerContractTest::seededRow));
        assertEquals(expected, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                .toMap(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(input), DynamoDBSharedContainerContractTest::seededRow));

        final Map<String, Object> columns = new LinkedHashMap<>();
        columns.put("UPC", null);
        columns.put("upc", "second");
        final var legacy = DynamoDBExecutor.toItem(columns);
        final var modern = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(columns);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(new QueryResult().withItems(List.of(legacy)), FoldedRow.class));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(legacy, size -> new FoldedRow()));
        final QueryResponse response = QueryResponse.builder().items(List.of(modern)).build();
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(response, FoldedRow.class));
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toMap(modern, size -> new FoldedRow()));
        assertEquals(columns, DynamoDBExecutor.toMap(legacy));
        assertEquals(columns, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toMap(modern));
    }

    // ---- Helpers & fixtures ----

    private static void forEachContext(final Consumer<Context> action) {
        assertAll("native bean, native array, and JSON collection contexts",
                Arrays.stream(Context.values()).map(context -> () -> assertAll(context.name(), () -> action.accept(context))));
    }

    private static TypedLeaf readLeaf(final Sdk sdk, final Context context, final Map<String, Object> leaf) {
        final TypedRoot result = sdk.read(Map.of(context.property, context == Context.DIRECT ? leaf : List.of(leaf)), TypedRoot.class);
        return switch (context) {
            case DIRECT -> result.getDirect();
            case ARRAY -> result.getArray()[0];
            case LIST -> result.getList().get(0);
        };
    }

    private static GenericValue<Number> readNumber(final Sdk sdk, final Context context, final Map<String, Object> leaf) {
        final NumberRoot result = sdk.read(Map.of(context.property, context == Context.DIRECT ? leaf : List.of(leaf)), NumberRoot.class);
        return switch (context) {
            case DIRECT -> result.getDirect();
            case ARRAY -> result.getArray()[0];
            case LIST -> result.getList().get(0);
        };
    }

    private static void assertScalarWrappers(final TypedLeaf leaf) {
        assertAll(() -> assertEquals(12L, leaf.getOptionalLong().orElseThrow().longValue()),
                () -> assertEquals(Instant.parse(DATE_TEXT).toEpochMilli(), leaf.getOptionalDate().orElseThrow().getTime()),
                () -> assertSame(Status.SECOND, leaf.getOptionalEnum().orElseThrow()), () -> assertEquals(12L, leaf.getAbacusLong().get().longValue()),
                () -> assertEquals(12L, leaf.getNullableLong().get().longValue()), () -> assertEquals(12L, leaf.getHeldLong().value().longValue()));
    }

    private static void assertPairs(final TypedLeaf leaf) {
        assertAll(() -> assertEquals(11L, leaf.getPair().getKey().longValue()), () -> assertEquals(12L, leaf.getPair().getValue().longValue()),
                () -> assertEquals(11L, leaf.getEntry().getKey().longValue()), () -> assertEquals(12L, leaf.getEntry().getValue().longValue()));
    }

    private static void assertTopLevelWrappers(final WrapperRoot root) {
        assertAll(() -> assertEquals(123L, root.getNumber().orElseThrow().longValue()), () -> assertEquals("alpha", root.getBean().orElseThrow().getName()));
    }

    private static void assertWrappedMetadata(final WrapperRoot root) {
        final SimpleBean bean = root.getBean().orElseThrow();
        assertEquals(LocalDate.of(2026, 12, 31), bean.getDate());
        assertSame(Status.SECOND, bean.getCoded());
        assertEquals("default", bean.getReadOnly());
    }

    private static void assertImmutableValues(final Sdk sdk, final boolean empty) {
        final Map<String, Object> bean = Map.of("name", "alpha");
        final ContainerRoot result = sdk.read(Map.of("values", empty ? List.of() : List.of(bean), "index", empty ? Map.of() : Map.of("a", bean)),
                ContainerRoot.class);
        assertInstanceOf(ImmutableCollection.class, result.getValues());
        assertInstanceOf(ImmutableBiMap.class, result.getIndex());
        assertEquals(empty ? 0 : 1, result.getValues().size());
        assertEquals(empty ? 0 : 1, result.getIndex().size());
        if (!empty) {
            assertEquals("alpha", result.getValues().iterator().next().getName());
            assertEquals("alpha", result.getIndex().get("a").getName());
        }
    }

    private static void assertBooleanKeys(final Map<Boolean, Bean> values) {
        assertEquals(2, values.size());
        assertEquals("empty", values.get(null).getName());
        assertEquals("false", values.get(Boolean.FALSE).getName());
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, -3 }), values.get(null).getBuffer());
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, -3 }), values.get(Boolean.FALSE).getBuffer());
    }

    private static Map<String, Object> collidingLongKeys() {
        final Map<String, Object> result = new LinkedHashMap<>();
        result.put("1", Map.of("name", "one"));
        result.put("01", Map.of("name", "zero-one"));
        return result;
    }

    private static void assertCollision(final Executable action) {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, action);
        assertEquals(IllegalArgumentException.class, failure.getClass(), failure.getMessage());
        assertNull(failure.getCause(), failure.getMessage());
    }

    private static void assertRejectedEntry(final Executable action) {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, action);
        assertEquals(IllegalArgumentException.class, failure.getClass(), failure.getMessage());
        assertInstanceOf(NullPointerException.class, failure.getCause());
    }

    private static ByteBuffer sourceBuffer(final boolean empty) {
        final ByteBuffer result = ByteBuffer.wrap(empty ? new byte[0] : new byte[] { 9, 1, 2, -3, 8 }).asReadOnlyBuffer();
        if (!empty) {
            result.position(1);
            result.limit(4);
        }
        return result;
    }

    private static void assertSourceUnchanged(final ByteBuffer source, final boolean empty) {
        assertEquals(empty ? 0 : 1, source.position());
        assertEquals(empty ? 0 : 4, source.limit());
    }

    private static void assertBinaryBean(final Bean bean, final byte[] expected) {
        assertEquals(ByteBuffer.wrap(expected), bean.getBuffer());
        assertArrayEquals(expected, bean.getBytes());
    }

    private static void assertFactoryPolicies(final FactoryHolder holder) {
        assertEquals(2, holder.getBeanMap().size());
        assertEquals(Set.of("A", "a"), holder.getBeanMap().keySet());
        assertEquals("value", holder.getBeanMap().get("A").getName());
        assertEquals("value", holder.getBeanMap().get("a").getName());
        assertNull(holder.getBeanMap().comparator());
        assertFalse(holder.getBeanList().isFactoryCreated());
        assertEquals(1, holder.getBinaryMap().size());
        assertSame(String.CASE_INSENSITIVE_ORDER, holder.getBinaryMap().comparator());
        assertTrue(holder.getBinaryMap().containsKey("A"));
        assertTrue(holder.getBinaryMap().containsKey("a"));
        assertEquals(ByteBuffer.wrap(new byte[] { 1 }), holder.getBinaryMap().get("A"));
        assertSame(holder.getBinaryMap().get("A"), holder.getBinaryMap().get("a"));
        assertTrue(holder.getBinaryList().isFactoryCreated());
        assertEquals(1, holder.getBeanList().size());
        assertEquals("value", holder.getBeanList().get(0).getName());
        assertEquals(ByteBuffer.wrap(new byte[] { 1 }), holder.getBinaryList().get(0));
    }

    private static void assertNestedContainers(final ContainerHolder holder) {
        assertInstanceOf(ImmutableMap.class, holder.getMaps().get(0));
        assertInstanceOf(ImmutableList.class, holder.getLists().get(0));
        assertEquals("value", holder.getMaps().get(0).get("MONDAY").getName());
        assertEquals("value", holder.getLists().get(0).get(0).getName());
        assertInstanceOf(EnumMap.class, holder.getEnums().get(0));
        assertInstanceOf(EnumMap.class, holder.getEnums().get(1));
        assertEquals("value", holder.getEnums().get(0).get(DayOfWeek.MONDAY).getName());
        assertTrue(holder.getEnums().get(1).isEmpty());
    }

    private static void assertBinaryContainers(final ContainerHolder holder) {
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, -3 }), holder.getMaps().get(0).get("MONDAY").getBuffer());
        assertInstanceOf(CopyOnWriteArrayList.class, holder.getCopies());
        for (final List<Leaf> values : List.of(holder.getLists().get(0), holder.getCopies())) {
            assertEquals(3, values.size());
            assertNull(values.get(1));
            assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, -3 }), values.get(0).getBuffer());
            assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, -3 }), values.get(2).getBuffer());
        }
    }

    private static Object enumMapContainer(final String context, final Map<String, Object> leaf) {
        return switch (context) {
            case "list" -> List.of(leaf);
            case "map" -> Map.of("entry", leaf);
            default -> leaf;
        };
    }

    private static void assertMissingEnumKey(final Executable conversion, final String context) {
        final ParsingException failure = assertThrows(ParsingException.class, conversion, context);
        assertTrue(failure.getMessage().contains("enum key type"), context + ": " + failure.getMessage());
        assertTrue(failure.getMessage().contains("resolved key type: Object"), context + ": " + failure.getMessage());
    }

    private static void assertNullEnumMapProperties(final EnumMapContainerBean result) {
        assertEquals(1, result.getList().size());
        assertEquals(1, result.getMap().size());
        final RawEnumMapBean[] beans = { result.getList().get(0), result.getMap().get("entry"), result.getOptional().get(), result.getAbacusOptional().get(),
                result.getNullable().get(), result.getHeld().value() };
        for (final RawEnumMapBean bean : beans) {
            assertNotNull(bean);
            assertNull(bean.getValues());
        }
    }

    private static void assertInheritedValues(final InheritedValues result) {
        assertEquals(List.of(AMOUNT), result.amounts());
        assertEquals(Map.of(7L, "first"), result.labels());
        assertEquals(Map.of(3L, AMOUNT), result.totals());
    }

    private static void assertMember(final Collection<Member> members, final String name, final long id) {
        assertEquals(1, members.size());
        final Member member = members.iterator().next();
        assertEquals(name, member.name);
        assertEquals(id, member.id);
    }

    private static void assertBinary(final Binary result) {
        assertArrayEquals(new byte[] { 11, 22 }, result.chunks().getFirst());
        assertEquals(ByteBuffer.wrap(new byte[] { 11, 22 }), result.buffers().get(1L));
    }

    private static <T> Reversed<Groups<T>, String> grouped(final T value) {
        final Reversed<Groups<T>, String> result = new Reversed<>();
        final Reversed<T, String> reading = new Reversed<>();
        reading.put("reading", value);
        result.computeIfAbsent("group", key -> new Groups<>()).add(reading);
        return result;
    }

    private static FoldedRow seededRow(final int size) {
        final FoldedRow row = new FoldedRow();
        row.put("seed", "original");
        return row;
    }

    private static <T> T readRow(final Sdk sdk, final Class<T> type) {
        if (sdk == Sdk.V1) {
            final Map<String, AttributeValue> item = new LinkedHashMap<>();
            item.put("z", new AttributeValue().withS("third"));
            item.put("a", new AttributeValue().withS("first"));
            item.put("b", new AttributeValue().withS("third"));
            item.put("empty", new AttributeValue().withNULL(true));
            return DynamoDBExecutor.toList(new QueryResult().withItems(List.of(item)), type).getFirst();
        }

        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> item = new LinkedHashMap<>();
        item.put("z", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("third"));
        item.put("a", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("first"));
        item.put("b", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("third"));
        item.put("empty", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNul(true));
        final QueryResponse response = QueryResponse.builder().items(List.of(item)).build();
        return com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(response, type).getFirst();
    }

    private enum Context {
        DIRECT("direct"), ARRAY("array"), LIST("list");

        private final String property;

        Context(final String property) {
            this.property = property;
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

    public static class TypedRoot {
        private TypedLeaf direct;
        private TypedLeaf[] array;
        private List<TypedLeaf> list;

        public TypedLeaf getDirect() {
            return direct;
        }

        public void setDirect(final TypedLeaf value) {
            direct = value;
        }

        public TypedLeaf[] getArray() {
            return array;
        }

        public void setArray(final TypedLeaf[] value) {
            array = value;
        }

        public List<TypedLeaf> getList() {
            return list;
        }

        public void setList(final List<TypedLeaf> value) {
            list = value;
        }
    }

    public static class TypedLeaf {
        private Optional<Long> optionalLong;
        private Optional<Date> optionalDate;
        private Optional<Status> optionalEnum;
        private com.landawn.abacus.util.u.Optional<Long> abacusLong;
        private Nullable<Long> nullableLong;
        private Holder<Long> heldLong;
        private Pair<Long, Long> pair;
        private Map.Entry<Long, Long> entry;
        @JsonXmlField(enumerated = EnumType.CODE)
        private Status coded;
        private List<ExposureLeaf> children;

        public Optional<Long> getOptionalLong() {
            return optionalLong;
        }

        public void setOptionalLong(final Optional<Long> value) {
            optionalLong = value;
        }

        public Optional<Date> getOptionalDate() {
            return optionalDate;
        }

        public void setOptionalDate(final Optional<Date> value) {
            optionalDate = value;
        }

        public Optional<Status> getOptionalEnum() {
            return optionalEnum;
        }

        public void setOptionalEnum(final Optional<Status> value) {
            optionalEnum = value;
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

        public Pair<Long, Long> getPair() {
            return pair;
        }

        public void setPair(final Pair<Long, Long> value) {
            pair = value;
        }

        public Map.Entry<Long, Long> getEntry() {
            return entry;
        }

        public void setEntry(final Map.Entry<Long, Long> value) {
            entry = value;
        }

        public Status getCoded() {
            return coded;
        }

        public void setCoded(final Status value) {
            coded = value;
        }

        public List<ExposureLeaf> getChildren() {
            return children;
        }

        public void setChildren(final List<ExposureLeaf> value) {
            children = value;
        }
    }

    public static class ExposureLeaf {
        @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY)
        private String readOnly = "default";

        public String getReadOnly() {
            return readOnly;
        }

        public void setReadOnly(final String value) {
            readOnly = value;
        }
    }

    public static class NumberRoot {
        private GenericValue<Number> direct;
        private GenericValue<Number>[] array;
        private List<GenericValue<Number>> list;

        public GenericValue<Number> getDirect() {
            return direct;
        }

        public void setDirect(final GenericValue<Number> value) {
            direct = value;
        }

        public GenericValue<Number>[] getArray() {
            return array;
        }

        public void setArray(final GenericValue<Number>[] value) {
            array = value;
        }

        public List<GenericValue<Number>> getList() {
            return list;
        }

        public void setList(final List<GenericValue<Number>> value) {
            list = value;
        }
    }

    public static class GenericValue<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class WrapperRoot {
        private Optional<Long> number;
        private Optional<SimpleBean> bean;

        public Optional<Long> getNumber() {
            return number;
        }

        public void setNumber(final Optional<Long> value) {
            number = value;
        }

        public Optional<SimpleBean> getBean() {
            return bean;
        }

        public void setBean(final Optional<SimpleBean> value) {
            bean = value;
        }
    }

    public static class SimpleBean {
        private String name;
        @JsonXmlField(dateFormat = "dd/MM/uuuu")
        private LocalDate date;
        @JsonXmlField(enumerated = EnumType.CODE)
        private Status coded;
        @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY)
        private String readOnly = "default";

        public String getName() {
            return name;
        }

        public void setName(final String value) {
            name = value;
        }

        public LocalDate getDate() {
            return date;
        }

        public void setDate(final LocalDate value) {
            date = value;
        }

        public Status getCoded() {
            return coded;
        }

        public void setCoded(final Status value) {
            coded = value;
        }

        public String getReadOnly() {
            return readOnly;
        }

        public void setReadOnly(final String value) {
            readOnly = value;
        }
    }

    public static class ContainerRoot {
        private ImmutableCollection<Bean> values;
        private ImmutableBiMap<String, Bean> index;
        private Map<Boolean, Bean> booleanKeys;
        private TreeMap<Long, Bean> longKeys;
        private NativeLeaf direct;
        private NativeLeaf[] array;
        private List<NativeLeaf> list;
        private List<FormattedNumber> formatted;
        private CopyOnWriteArrayList<Object> copies;

        public ImmutableCollection<Bean> getValues() {
            return values;
        }

        public void setValues(final ImmutableCollection<Bean> value) {
            values = value;
        }

        public ImmutableBiMap<String, Bean> getIndex() {
            return index;
        }

        public void setIndex(final ImmutableBiMap<String, Bean> value) {
            index = value;
        }

        public Map<Boolean, Bean> getBooleanKeys() {
            return booleanKeys;
        }

        public void setBooleanKeys(final Map<Boolean, Bean> value) {
            booleanKeys = value;
        }

        public TreeMap<Long, Bean> getLongKeys() {
            return longKeys;
        }

        public void setLongKeys(final TreeMap<Long, Bean> value) {
            longKeys = value;
        }

        public NativeLeaf getDirect() {
            return direct;
        }

        public void setDirect(final NativeLeaf value) {
            direct = value;
        }

        public NativeLeaf[] getArray() {
            return array;
        }

        public void setArray(final NativeLeaf[] value) {
            array = value;
        }

        public List<NativeLeaf> getList() {
            return list;
        }

        public void setList(final List<NativeLeaf> value) {
            list = value;
        }

        public List<FormattedNumber> getFormatted() {
            return formatted;
        }

        public void setFormatted(final List<FormattedNumber> value) {
            formatted = value;
        }

        public CopyOnWriteArrayList<Object> getCopies() {
            return copies;
        }

        public void setCopies(final CopyOnWriteArrayList<Object> value) {
            copies = value;
        }
    }

    public static class NativeLeaf {
        private Map<Boolean, Bean> booleanKeys;
        private TreeMap<Long, Bean> longKeys;
        private ConcurrentHashMap<String, Bean> concurrent;
        private ArrayBlockingQueue<Bean> queue;
        private List<String> strings;

        public Map<Boolean, Bean> getBooleanKeys() {
            return booleanKeys;
        }

        public void setBooleanKeys(final Map<Boolean, Bean> value) {
            booleanKeys = value;
        }

        public TreeMap<Long, Bean> getLongKeys() {
            return longKeys;
        }

        public void setLongKeys(final TreeMap<Long, Bean> value) {
            longKeys = value;
        }

        public ConcurrentHashMap<String, Bean> getConcurrent() {
            return concurrent;
        }

        public void setConcurrent(final ConcurrentHashMap<String, Bean> value) {
            concurrent = value;
        }

        public ArrayBlockingQueue<Bean> getQueue() {
            return queue;
        }

        public void setQueue(final ArrayBlockingQueue<Bean> value) {
            queue = value;
        }

        public List<String> getStrings() {
            return strings;
        }

        public void setStrings(final List<String> value) {
            strings = value;
        }
    }

    public static class Bean {
        private String name;
        private ByteBuffer buffer;
        private byte[] bytes;

        public String getName() {
            return name;
        }

        public void setName(final String value) {
            name = value;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer value) {
            buffer = value;
        }

        public byte[] getBytes() {
            return bytes;
        }

        public void setBytes(final byte[] value) {
            bytes = value;
        }
    }

    public static class FormattedNumber {
        @JsonXmlField(dateFormat = "yyyy-MM-dd")
        private Number value;

        public Number getValue() {
            return value;
        }

        public void setValue(final Number value) {
            this.value = value;
        }
    }

    public record NestedValue(Value item) {
    }

    public record Value(int id) {
    }

    public static class FactoryHolder {
        private FactoryMap<String, Leaf> beanMap;
        private FactoryMap<String, ByteBuffer> binaryMap;
        private FactoryList<Leaf> beanList;
        private FactoryList<ByteBuffer> binaryList;

        public FactoryMap<String, Leaf> getBeanMap() {
            return beanMap;
        }

        public void setBeanMap(final FactoryMap<String, Leaf> value) {
            beanMap = value;
        }

        public FactoryMap<String, ByteBuffer> getBinaryMap() {
            return binaryMap;
        }

        public void setBinaryMap(final FactoryMap<String, ByteBuffer> value) {
            binaryMap = value;
        }

        public FactoryList<Leaf> getBeanList() {
            return beanList;
        }

        public void setBeanList(final FactoryList<Leaf> value) {
            beanList = value;
        }

        public FactoryList<ByteBuffer> getBinaryList() {
            return binaryList;
        }

        public void setBinaryList(final FactoryList<ByteBuffer> value) {
            binaryList = value;
        }
    }

    public static class ContainerHolder {
        private List<ImmutableMap<String, Leaf>> maps;
        private List<ImmutableList<Leaf>> lists;
        private List<EnumMap<DayOfWeek, Leaf>> enums;
        private CopyOnWriteArrayList<Leaf> copies;

        public List<ImmutableMap<String, Leaf>> getMaps() {
            return maps;
        }

        public void setMaps(final List<ImmutableMap<String, Leaf>> value) {
            maps = value;
        }

        public List<ImmutableList<Leaf>> getLists() {
            return lists;
        }

        public void setLists(final List<ImmutableList<Leaf>> value) {
            lists = value;
        }

        public List<EnumMap<DayOfWeek, Leaf>> getEnums() {
            return enums;
        }

        public void setEnums(final List<EnumMap<DayOfWeek, Leaf>> value) {
            enums = value;
        }

        public CopyOnWriteArrayList<Leaf> getCopies() {
            return copies;
        }

        public void setCopies(final CopyOnWriteArrayList<Leaf> value) {
            copies = value;
        }
    }

    public static class Leaf {
        private String name;
        private ByteBuffer buffer;

        public String getName() {
            return name;
        }

        public void setName(final String value) {
            name = value;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer value) {
            buffer = value;
        }
    }

    public static final class EnumMapContainerBean {
        private List<RawEnumMapBean> list;
        private Map<String, RawEnumMapBean> map;
        private Optional<RawEnumMapBean> optional;
        private com.landawn.abacus.util.u.Optional<RawEnumMapBean> abacusOptional;
        private Nullable<RawEnumMapBean> nullable;
        private Holder<RawEnumMapBean> held;

        public List<RawEnumMapBean> getList() {
            return list;
        }

        public void setList(final List<RawEnumMapBean> value) {
            list = value;
        }

        public Map<String, RawEnumMapBean> getMap() {
            return map;
        }

        public void setMap(final Map<String, RawEnumMapBean> value) {
            map = value;
        }

        public Optional<RawEnumMapBean> getOptional() {
            return optional;
        }

        public void setOptional(final Optional<RawEnumMapBean> value) {
            optional = value;
        }

        public com.landawn.abacus.util.u.Optional<RawEnumMapBean> getAbacusOptional() {
            return abacusOptional;
        }

        public void setAbacusOptional(final com.landawn.abacus.util.u.Optional<RawEnumMapBean> value) {
            abacusOptional = value;
        }

        public Nullable<RawEnumMapBean> getNullable() {
            return nullable;
        }

        public void setNullable(final Nullable<RawEnumMapBean> value) {
            nullable = value;
        }

        public Holder<RawEnumMapBean> getHeld() {
            return held;
        }

        public void setHeld(final Holder<RawEnumMapBean> value) {
            held = value;
        }
    }

    public static final class Batches extends ArrayList<Iterable<Number>> {
        private static final long serialVersionUID = 1L;
    }

    public record Totals(Iterable<Number> all, List<Iterable<Number>> groups, Map<String, Iterable<Number>> indexed, Optional<Iterable<Number>> wrapped,
            Batches batches) {
    }

    public record TotalsEnvelope(Totals child, List<Totals> children) {
    }

    public record InheritedValues(Amounts amounts, Labels labels, Reversed<Number, Long> totals) {
    }

    public record Directory(SequencedCollection<Member> all, SequencedSet<Member> unique, ImmutableCollection<Member> snapshot) {
    }

    @Entity
    public static class Group {
        public Branches branches;
        public Members members = new Members();
        public ImmutableCollection<Member> snapshot = ImmutableCollection.wrap(List.of());

        public Group() {
            final Member original = new Member();
            original.name = "North";
            original.id = 7L;
            members.add(original);
        }
    }

    public static class Branches extends ArrayList<Member> {
        private static final long serialVersionUID = 1L;
    }

    public static class Members extends LinkedHashSet<Member> {
        private static final long serialVersionUID = 1L;
    }

    @Entity
    public static class Member {
        public String name;
        public Long id;

        @Override
        public int hashCode() {
            return Objects.hashCode(name);
        }

        @Override
        public boolean equals(final Object other) {
            return other instanceof Member member && Objects.equals(name, member.name);
        }
    }

    public record Envelope(InheritedValues child, List<InheritedValues> children) {
    }

    public record Binary(Chunks chunks, Reversed<ByteBuffer, Long> buffers) {
    }

    public record BinaryEnvelope(Binary child) {
    }

    public record Recursive(Nodes values) {
    }

    public record Repeated(Wrapped<Wrapped<Member>> values) {
    }

    public record LegacyValues(Reversed<Reversed<AttributeValue, String>, String> attributes) {
    }

    public record SdkValues(Reversed<Reversed<software.amazon.awssdk.services.dynamodb.model.AttributeValue, String>, String> attributes,
            Reversed<Reversed<SdkBytes, String>, String> binaries) {
    }

    public static class Groups<T> extends ArrayList<Reversed<T, String>> {
        private static final long serialVersionUID = 1L;
    }

    public static class LegacyReadings extends ArrayList<Reversed<AttributeValue, String>> {
        private static final long serialVersionUID = 1L;
    }

    public record LegacyGroups(Reversed<LegacyReadings, String> values) {
    }

    public record SdkGroups(Reversed<Groups<software.amazon.awssdk.services.dynamodb.model.AttributeValue>, String> values,
            Reversed<Groups<SdkBytes>, String> bytes) {
    }

    public static class Expanding<T> extends ArrayList<Expanding<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class Wrapped<T> extends ArrayList<Optional<T>> {
        private static final long serialVersionUID = 1L;
    }

    public static class Reversed<V, K> extends LinkedHashMap<K, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class Chunks extends ArrayList<byte[]> {
        private static final long serialVersionUID = 1L;
    }

    public static class Nodes extends ArrayList<Nodes> {
        private static final long serialVersionUID = 1L;
    }

    public static class FoldedRow extends TreeMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public FoldedRow() {
            super(String.CASE_INSENSITIVE_ORDER);
        }
    }

    public record RowPayload(RowContents child) {
    }

    public record RowContents(SequencedMap<String, Long> columns, SequencedCollection<Long> ordered, SequencedSet<Long> unique,
            List<SequencedMap<String, Long>> rows) {
    }
}
