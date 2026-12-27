/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.time.DayOfWeek;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.DeleteItemResult;
import com.amazonaws.services.dynamodbv2.model.GetItemRequest;
import com.amazonaws.services.dynamodbv2.model.GetItemResult;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.da.StoredJson;
import com.landawn.abacus.da.TypedJson;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Amounts;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Labels;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Fn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.TypeReference;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.stream.Stream;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

/**
 * Direct unit tests for {@link DynamoDBExecutorBase} utilities, decoders, row containers, pagination,
 * column extraction, attribute naming, and entity key/item mapping, ordered to mirror production source order.
 */
class DynamoDBExecutorBaseTest extends MockitoTestBase {

    // ---- readNestedPropValue & reachable format detection ----

    @Test
    void nestedBeanTextUsesTheFormattedJsonReader() {
        final BeanInfo beanInfo = ParserUtil.getBeanInfo(AmountEnvelope.class);
        final PropInfo body = beanInfo.getPropInfo("body");

        final FormattedAmount amount = (FormattedAmount) DynamoDBExecutorBase.readNestedPropValue(beanInfo, body, "{\"amount\":\"7\"}");

        assertEquals(Optional.of(7L), amount.amount);
    }

    @Test
    void numericWrapperDateFormatIsReadByTheProperty() {
        final BeanInfo beanInfo = ParserUtil.getBeanInfo(DatedOptional.class);
        final PropInfo when = beanInfo.getPropInfo("when");

        final UnsupportedOperationException ex = assertThrows(UnsupportedOperationException.class,
                () -> DynamoDBExecutorBase.readNestedPropValue(beanInfo, when, "1"));

        assertTrue(ex.getMessage().contains("date format") && ex.getMessage().contains(".when"), ex.getMessage());
    }

    @Test
    void reachableNumberFormatsIncludeArraysOwnersAndSerializableProperties() throws Exception {
        assertTrue(TypedJson.hasReachableJsonNumberFormat(N.typeOf(ReachableFormatBean[].class), new HashSet<>()));

        final Type<?> formattedOwner = Type.of(FormatCarrier.class.getDeclaredField("nested").getGenericType());
        final java.lang.reflect.ParameterizedType formattedReflect = (java.lang.reflect.ParameterizedType) formattedOwner.reflectType();
        assertTrue(formattedReflect.getOwnerType() instanceof java.lang.reflect.ParameterizedType);
        assertTrue(TypedJson.hasReachableJsonNumberFormat(formattedOwner, new HashSet<>()));

        final Type<?> plainOwner = Type.of(PlainCarrier.class.getDeclaredField("nested").getGenericType());
        final java.lang.reflect.ParameterizedType plainReflect = (java.lang.reflect.ParameterizedType) plainOwner.reflectType();
        assertTrue(plainReflect.getOwnerType() instanceof java.lang.reflect.ParameterizedType);
        assertFalse(TypedJson.hasReachableJsonNumberFormat(plainOwner, new HashSet<>()));

        assertTrue(TypedJson.hasReachableJsonNumberFormat(N.typeOf(SerializeThenFormat.class), new HashSet<>()));
    }

    @Test
    void readNestedPropValueReturnsNullForNullText() {
        final BeanInfo beanInfo = ParserUtil.getBeanInfo(AmountEnvelope.class);
        final PropInfo body = beanInfo.getPropInfo("body");

        assertNull(DynamoDBExecutorBase.readNestedPropValue(beanInfo, body, null));
    }

    // ---- asProps ----

    @Test
    void asPropsConvertsKeyValuePairsAndPreservesInsertionOrder() {
        final Map<String, Object> props = DynamoDBExecutorBase.asProps(new Object[] { "name", "John", "age", 30 });
        assertEquals(2, props.size());
        assertEquals("John", props.get("name"));
        assertEquals(30, props.get("age"));

        final Map<String, Object> ordered = DynamoDBExecutorBase.asProps(new Object[] { "z", 1, "a", 2, "m", 3 });
        assertInstanceOf(LinkedHashMap.class, ordered);
        assertEquals(List.of("z", "a", "m"), new ArrayList<>(ordered.keySet()));

        final Map<String, Object> single = DynamoDBExecutorBase.asProps(new Object[] { "only", "value" });
        assertEquals(Map.of("only", "value"), single);

        final Map<String, Object> mixed = DynamoDBExecutorBase.asProps(new Object[] { "str", "abc", "int", 42, "bool", true, "dbl", 3.14 });
        assertEquals(4, mixed.size());
        assertEquals("abc", mixed.get("str"));
        assertEquals(42, mixed.get("int"));
        assertEquals(true, mixed.get("bool"));
        assertEquals(3.14, mixed.get("dbl"));
    }

    @Test
    void asPropsHandlesNullEmptyAndNullValuesAndRejectsInvalidInputs() {
        final Map<String, Object> empty = DynamoDBExecutorBase.asProps(new Object[0]);
        assertNotNull(empty);
        assertTrue(empty.isEmpty());

        final Map<String, Object> fromNull = DynamoDBExecutorBase.asProps(null);
        assertInstanceOf(LinkedHashMap.class, fromNull);
        assertTrue(fromNull.isEmpty());

        final Map<String, Object> withNullValue = DynamoDBExecutorBase.asProps(new Object[] { "key", null });
        assertEquals(1, withNullValue.size());
        assertTrue(withNullValue.containsKey("key"));
        assertNull(withNullValue.get("key"));

        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutorBase.asProps(new Object[] { "name", "John", "age" }));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutorBase.asProps(new Object[] { 100, "hundred", true, "yes" }));
        final IllegalArgumentException nullKeyEx = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.asProps(new Object[] { null, "value" }));
        assertTrue(nullKeyEx.getMessage().contains("null"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutorBase.asProps(new Object[] { "a", 1, "", 2 }));
    }

    // ---- convertValue, toNumber, isJsonArrayText, isDecimalNumberText ----

    @Test
    void convertValueSupportsMapFactoriesMismatchedCollectionFactoriesAndKeepsByteArrayForObject() {
        final Map<String, Object> ordered = new LinkedHashMap<>();
        ordered.put("z", "1");
        ordered.put("a", "2");

        final Object biMap = DynamoDBExecutorBase.convertValue(ordered, ImmutableBiMap.class);
        assertInstanceOf(ImmutableBiMap.class, biMap);
        assertEquals(ordered, biMap);

        final Object sequencedMap = DynamoDBExecutorBase.convertValue(ordered, SequencedMap.class);
        assertInstanceOf(SequencedMap.class, sequencedMap);
        assertEquals(List.of("z", "a"), List.copyOf(((SequencedMap<?, ?>) sequencedMap).sequencedKeySet()));

        final Object sequencedSet = DynamoDBExecutorBase.convertValue(Boolean.TRUE, SequencedSet.class);
        assertInstanceOf(SequencedSet.class, sequencedSet);
        assertEquals(List.of(Boolean.TRUE), List.copyOf((SequencedSet<?>) sequencedSet));

        final byte[] raw = new byte[] { 1, 2, 3 };
        assertSame(raw, DynamoDBExecutorBase.convertValue(raw, Object.class));
    }

    @Test
    void convertValueHandlesNullEmptyBase64AlreadyNumberAndBoundContainers() {
        assertNull(DynamoDBExecutorBase.convertValue(null, String.class));
        assertEquals(List.of(1L, 2L), DynamoDBExecutorBase.convertValue("[1, 2]", Longs.class));
        assertEquals(Set.of("1"), DynamoDBExecutorBase.convertValue(List.of("1"), HashSet.class));
        assertEquals(Map.of("a", "1"), DynamoDBExecutorBase.convertValue(Map.of("a", "1"), HashMap.class));
        assertEquals(List.of("a"), DynamoDBExecutorBase.convertValue(List.of("a"), RawObjects.class));
        assertEquals(Map.of("a", "1"), DynamoDBExecutorBase.convertValue(Map.of("a", "1"), ObjectKeyMap.class));
        assertEquals(Map.of(1L, "one"), DynamoDBExecutorBase.convertValue(Map.of("1", "one"), LongKeyObjectMap.class));

        assertEquals(List.of(1L, 2L), DynamoDBExecutorBase.convertValue(List.of("1", "2"), Longs.class));
        assertEquals(Map.of("a", 1L), DynamoDBExecutorBase.convertValue(Map.of("a", "1"), Metrics.class));
        assertEquals(List.of(7L), DynamoDBExecutorBase.convertValue(7, Longs.class));
        assertThrows(RuntimeException.class, () -> DynamoDBExecutorBase.convertValue(List.of("1"), Metrics.class));
        assertThrows(RuntimeException.class, () -> DynamoDBExecutorBase.convertValue(Map.of("a", "1"), Longs.class));

        final ByteBuffer emptyBuf = assertInstanceOf(ByteBuffer.class, DynamoDBExecutorBase.convertValue("", ByteBuffer.class));
        assertEquals(0, emptyBuf.remaining());
        assertEquals(42, DynamoDBExecutorBase.convertValue(42, Number.class));
    }

    @Test
    void readableBytesOfBufferAndNativeNumberHandleEdgeInputs() {
        final ByteBuffer buf = ByteBuffer.wrap(new byte[] { 1, 2, 3 });
        assertSame("text", DynamoDBExecutorBase.readableBytesOfBuffer("text", String.class));
        assertSame(buf, DynamoDBExecutorBase.readableBytesOfBuffer(buf, ByteBuffer.class));
        assertSame(buf, DynamoDBExecutorBase.readableBytesOfBuffer(buf, List.class));
        assertSame(buf, DynamoDBExecutorBase.readableBytesOfBuffer(buf, ByteBuffer[].class));
        assertSame(buf, DynamoDBExecutorBase.readableBytesOfBuffer(buf, Object[].class));
        assertArrayEquals(new byte[] { 1, 2, 3 }, (byte[]) DynamoDBExecutorBase.readableBytesOfBuffer(buf, String[].class));
        assertArrayEquals(new byte[] { 1, 2, 3 }, (byte[]) DynamoDBExecutorBase.readableBytesOfBuffer(buf, String.class));

        assertNull(DynamoDBExecutorBase.nativeNumber(null));
    }

    @Test
    void toNumberRoundTripsANumberAndKeepsASuffixedDouble() {
        final Number whole = DynamoDBExecutorBase.toNumber(42);
        final Number suffixed = DynamoDBExecutorBase.toNumber("1.0d");

        assertEquals(Integer.class, whole.getClass());
        assertEquals(42, whole.intValue());
        assertEquals(Double.class, suffixed.getClass());
        assertEquals(1.0d, suffixed.doubleValue());
    }

    @Test
    void numericAndArrayTextRequireCompleteTokens() {
        assertFalse(DynamoDBExecutorBase.isDecimalNumberText(null));
        assertTrue(DynamoDBExecutorBase.isDecimalNumberText("-.5e-2"));
        assertFalse(DynamoDBExecutorBase.isDecimalNumberText("1E2x"));
        assertFalse(DynamoDBExecutorBase.isJsonArrayText("["));
        assertFalse(DynamoDBExecutorBase.isJsonArrayText("[1}"));
        assertFalse(DynamoDBExecutorBase.isJsonArrayText("1]"));
        assertTrue(DynamoDBExecutorBase.isJsonArrayText(" [1] "));
    }

    @Test
    void decimalLiteralCheckRejectsABareDotAndAnEmptyExponent() {
        assertFalse(DynamoDBExecutorBase.isDecimalNumberText("."));
        assertFalse(DynamoDBExecutorBase.isDecimalNumberText("+"));
        assertFalse(DynamoDBExecutorBase.isDecimalNumberText("1e"));
        assertFalse(DynamoDBExecutorBase.isDecimalNumberText("1E+"));

        final AttributeValue dot = DynamoDBExecutor.toAttributeValue(new TextNumber("."));
        final AttributeValue exponent = DynamoDBExecutor.toAttributeValue(new TextNumber("1e"));

        assertEquals(".", dot.getS());
        assertNull(dot.getN());
        assertEquals("1e", exponent.getS());
        assertNull(exponent.getN());
    }

    // ---- attributeTarget, readItem, rowMapper, native AttributeValue decoding ----

    @Test
    void classBasedDecoderUsesObjectForPropertiesAndTheRequestedTypeForScalars() {
        final BiFunction<String, Class<?>, Object> decoder = (value, target) -> {
            assertSame(Object.class, target);
            return value.substring(1);
        };
        final var item = Map.of("total", "#23");
        assertEquals(new Count(23), DynamoDBExecutorBase.readItem(item, Count.class, value -> value, decoder));
        final var mapper = DynamoDBExecutorBase.rowMapper(Count.class, value -> value, decoder);
        assertEquals(new Count(17), mapper.apply(Map.of("total", "#17")));
        assertEquals(23, DynamoDBExecutorBase.readItem(item, int.class, value -> value, (value, target) -> {
            assertSame(int.class, target);
            return Integer.valueOf(value.substring(1));
        }));
        assertNull(DynamoDBExecutorBase.attributeTarget(null));
    }

    @Test
    void boundRowMappersDistinguishMissingItemsFromEmptyItems() {
        final var amounts = DynamoDBExecutorBase.rowMapper(Amounts.class, (String value) -> value, (value, type) -> value);
        final var labels = DynamoDBExecutorBase.rowMapper(Labels.class, (String value) -> value, (value, type) -> value);
        assertNull(amounts.apply(null));
        assertNull(labels.apply(null));
        assertEquals(List.of(), amounts.apply(Map.of()));
        assertEquals(Map.of(), labels.apply(Map.of()));
    }

    @Test
    void aSingleMapAttributeCanPopulateAnEntireScalarBean() {
        final var value = new AttributeValue().withM(Map.of("total", new AttributeValue().withN("23")));
        assertEquals(new Count(23), DynamoDBExecutor.toValue(value, Count.class));
    }

    @Test
    void sdkAttributesRetainTheirKindInEntitiesAndScalarRows() {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        final DynamoDBExecutor executor = new DynamoDBExecutor(client);
        final GetItemRequest request = new GetItemRequest().withTableName("Items");
        for (final AttributeValue value : List.of(new AttributeValue("10"), new AttributeValue().withN("10"), new AttributeValue().withNULL(true),
                new AttributeValue().withM(Map.of("inner", new AttributeValue("v"))))) {
            final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(new NativeItem(value));
            final QueryResult page = new QueryResult().withItems(List.of(item));
            when(client.getItem(request)).thenReturn(new GetItemResult().withItem(item));

            assertSame(value, DynamoDBExecutor.toEntity(item, NativeItem.class).payload());
            assertSame(value, executor.getItem(request, AttributeValue.class));
            assertSame(value, DynamoDBExecutor.toList(page, AttributeValue.class).getFirst());
            assertSame(value, DynamoDBExecutor.toList(page, NativeItem.class).getFirst().payload());
            assertSame(value, DynamoDBExecutor.toList(page, Attributes.class).getFirst().get("payload"));
        }

        final QueryResult multiple = new QueryResult().withItems(List.of(Map.of("a", new AttributeValue("x"), "b", new AttributeValue("y"))));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(multiple, AttributeValue.class));
    }

    @Test
    void boundRowMapsRejectDuplicateNamesBeforeConversionEvenForNullValues() {
        final Map<String, AttributeValue> row = new IdentityHashMap<>();
        row.put(new String("n"), new AttributeValue().withNULL(true));
        row.put(new String("n"), new AttributeValue().withN("2"));
        final QueryResult page = new QueryResult().withItems(List.of(row));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(page, Map.class));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(page, Metrics.class));
    }

    @Test
    void rowMapperConvertsBoundCollectionAndMapSubclassesWithoutHeapPollution() {
        final Map<String, AttributeValue> v1Row = new LinkedHashMap<>();
        v1Row.put("a", new AttributeValue().withN("10"));
        v1Row.put("b", new AttributeValue().withN("20"));
        final Longs v1Longs = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(v1Row)), Longs.class).getFirst();
        assertEquals(List.of(10L, 20L), v1Longs);
        assertInstanceOf(Long.class, v1Longs.getFirst());

        final Metrics v1Metrics = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(v1Row)), Metrics.class).getFirst();
        assertEquals(Map.of("a", 10L, "b", 20L), v1Metrics);
        assertInstanceOf(Long.class, v1Metrics.get("a"));

        final var v2Row = new LinkedHashMap<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue>();
        v2Row.put("a", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("10"));
        v2Row.put("b", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("20"));
        final QueryResponse v2Page = QueryResponse.builder().items(List.of(v2Row)).build();
        final Longs v2Longs = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(v2Page, Longs.class).getFirst();
        assertEquals(List.of(10L, 20L), v2Longs);
        assertInstanceOf(Long.class, v2Longs.getFirst());

        final Metrics v2Metrics = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(v2Page, Metrics.class).getFirst();
        assertEquals(Map.of("a", 10L, "b", 20L), v2Metrics);
        assertInstanceOf(Long.class, v2Metrics.get("b"));

        // Non-finite N is rejected by the typed decoder on bound subclasses.
        assertThrows(NumberFormatException.class,
                () -> DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("a", new AttributeValue().withN("NaN")))), Longs.class));
        assertThrows(NumberFormatException.class,
                () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(
                        QueryResponse.builder().items(List.of(Map.of("a", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("NaN")))).build(),
                        Metrics.class));
    }

    @Test
    void attributeSequencesRoundTripThroughItemText() {
        final AttributeValue number = new AttributeValue().withN("42");
        final AttributeValue text = new AttributeValue("42");
        for (final List<AttributeValue> values : List.of(List.<AttributeValue> of(), List.of(number),
                List.of(number, text, new AttributeValue().withNULL(true), new AttributeValue().withBOOL(false)))) {
            final NativeSlots source = new NativeSlots(Optional.empty(), values, null, null);
            final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(source);
            assertTrue(item.get("sequence").getS().startsWith("["));
            assertEquals(values, DynamoDBExecutor.toEntity(item, NativeSlots.class).sequence());
        }

        final AttributeValue legacy = new AttributeValue(" [ { \"n\" : \"42\" }, { \"s\" : \"42\" } ] ");
        assertEquals(List.of(number, text), DynamoDBExecutor.toEntity(Map.of("sequence", legacy), NativeSlots.class).sequence());
        for (final String scalar : List.of("42", "[1,2]", "[draft]", "unstructured")) {
            final AttributeValue attribute = new AttributeValue(scalar);
            assertSame(attribute, DynamoDBExecutor.toEntity(Map.of("sequence", attribute), NativeSlots.class).sequence().getFirst());
        }
    }

    @Test
    void attributeSequencesPreserveNestedKindsAndReadableBuffers() {
        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 0, 1, 2, 3 }).position(1).limit(3);
        final List<AttributeValue> values = List.of(new AttributeValue().withB(bytes), new AttributeValue().withBS(bytes),
                new AttributeValue().withSS("a", "b"), new AttributeValue().withNS("1", "2"),
                new AttributeValue().withL(new AttributeValue().withM(Map.of("x", new AttributeValue().withB(bytes)))));
        final NativeSlots source = new NativeSlots(Optional.empty(), values, null, null);
        assertEquals(values, DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(source), NativeSlots.class).sequence());
        assertEquals(1, bytes.position());
        assertEquals(3, bytes.limit());
    }

    @Test
    void attributeSequenceWriterRejectsCyclesDuplicateNamesAndAmbiguousKinds() {
        final AttributeValue cycle = new AttributeValue();
        cycle.setL(List.of(cycle));
        final Map<String, AttributeValue> duplicates = new IdentityHashMap<>();
        duplicates.put(new String("x"), new AttributeValue("a"));
        duplicates.put(new String("x"), new AttributeValue("b"));
        for (final AttributeValue invalid : List.of(cycle, new AttributeValue().withM(duplicates), new AttributeValue(), new AttributeValue("a").withN("42"))) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(List.of(invalid)));
        }
        final AttributeValue shared = new AttributeValue().withL(new AttributeValue("ok"));
        final AttributeValue sequence = DynamoDBExecutor.toAttributeValue(new AttributeValue[] { shared, shared });
        assertEquals(List.of(shared, shared), DynamoDBExecutor.toEntity(Map.of("sequence", sequence), NativeSlots.class).sequence());
    }

    @Test
    void singleMapPreservesAttributeValuesInCollectionElements() {
        final AttributeValue number = new AttributeValue().withN("42");
        final AttributeValue map = new AttributeValue().withM(Map.of("payload", number));
        for (final AttributeValue value : List.of(map, new AttributeValue().withL(map))) {
            final AttributeRows result = DynamoDBExecutor.toEntity(Map.of("rows", value, "children", value), AttributeRows.class);
            assertSame(number, result.rows().getFirst().get("payload"));
            assertSame(number, result.children().getFirst().payload());
        }
    }

    @Test
    void nativeAttributesSurviveWrappedAndNestedReads() {
        final AttributeValue number = new AttributeValue().withN("42");
        final AttributeValue nil = new AttributeValue().withNULL(true);
        final AttributeValue nested = new AttributeValue().withM(Map.of("payload", nil));
        final NativeSlots slots = DynamoDBExecutor.toEntity(
                Map.of("wrapped", number, "sequence", new AttributeValue().withL(number, nil, nested), "entries", nested, "nested", nested), NativeSlots.class);
        assertSame(number, slots.wrapped().orElseThrow());
        assertSame(number, DynamoDBExecutor.toAttributeValue(slots.wrapped()));
        assertSame(nil, DynamoDBExecutor.toAttributeValue(Nullable.of(Holder.of(nil))));
        assertSame(number, slots.sequence().getFirst());
        assertSame(nil, slots.sequence().get(1));
        assertSame(nested, slots.sequence().getLast());
        assertSame(nil, slots.entries().get("payload"));
        assertSame(nil, slots.nested().payload());
        final QueryResult page = new QueryResult().withItems(List.of(Map.of("n", number)));
        assertSame(number, DynamoDBExecutor.toList(page, WrappedAttributes.class).getFirst().get("n").orElseThrow());
    }

    @Test
    void typedAttributeSequencesKeepScalarAndSetKindsAndArrayRowComponents() {
        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 1 });
        final AttributeValue number = new AttributeValue().withN("42");
        final AttributeValue text = new AttributeValue("42");
        final AttributeValue binary = new AttributeValue().withB(bytes);
        for (final AttributeValue value : List.of(number, new AttributeValue().withSS("42"), new AttributeValue().withNS("42"),
                new AttributeValue().withBS(bytes))) {
            final NativeSlots slots = DynamoDBExecutor.toEntity(Map.of("sequence", value), NativeSlots.class);
            assertEquals(List.of(value.getSS() != null ? text : value.getBS() != null ? binary : number), slots.sequence());
        }
        final QueryResult page = new QueryResult().withItems(List.of(Map.of("data", new AttributeValue().withL(number, text))));
        final AttributeValue[][] result = DynamoDBExecutor.toList(page, AttributeValue[][].class).getFirst();
        assertSame(number, result[0][0]);
        assertSame(text, result[0][1]);
    }

    @Test
    void malformedArrayTextStaysASingleAttributeButMalformedTaggedValuesAreRejected() {
        final var text = new AttributeValue("[not an array]");
        assertSame(text, DynamoDBExecutor.toEntity(Map.of("values", text), AttributeHolder.class).values().getFirst());
        final var unknown = new AttributeValue("[{\"BAD\":\"text\"}]");
        final var badTag = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("values", unknown), AttributeHolder.class));
        assertTrue(badTag.getMessage().contains("Unknown DynamoDB attribute kind"));
        final var wrongShape = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(Map.of("named", new AttributeValue("[]")), AttributeHolder.class));
        assertTrue(wrongShape.getMessage().contains("Expected a JSON object"));
    }

    @Test
    void deferredBeanPropertiesKeepAncestorCycleChecks() {
        final AttributeValue root = new AttributeValue();
        root.setM(Map.of("child", root));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("child", root), RecursiveBean.class));
    }

    @Test
    void prebuiltKeysRequireOneScalarMember() {
        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 1 });
        for (final AttributeValue key : List.of(new AttributeValue("a"), new AttributeValue().withN("123"), new AttributeValue().withB(bytes))) {
            assertSame(key, DynamoDBExecutor.asKey("id", key).get("id"));
            assertSame(key, DynamoDBExecutor.asKey("id", Optional.of(Holder.of(key))).get("id"));
        }
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Optional.of(new AttributeValue().withBOOL(true))));
        for (final AttributeValue key : List.of(new AttributeValue("a").withN("NaN"), new AttributeValue("a").withB(bytes),
                new AttributeValue().withN("1").withBOOL(false), new AttributeValue().withB(bytes).withNULL(false), new AttributeValue("a").withM(Map.of()),
                new AttributeValue("a").withL(List.of()), new AttributeValue("a").withSS("x"), new AttributeValue("a").withNS("1"),
                new AttributeValue("a").withBS(bytes))) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", key));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asKey("id", Nullable.of(key)));
        }
    }

    @Test
    void storedElementClassStoredBooleanDecodeSetMembersAndObjectBoundRowMapper() {
        assertEquals(AttributeValue.class, DynamoDBExecutorBase.storedElementClass(createType(new TypeReference<NestedList<NestedList<AttributeValue>>>() {
        })));

        assertTrue(DynamoDBExecutorBase.storedBoolean(StoredJson.parse("true")));
        assertFalse(DynamoDBExecutorBase.storedBoolean(StoredJson.parse("false")));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutorBase.storedBoolean(StoredJson.parse("{}")));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutorBase.storedBoolean(StoredJson.parse("[]")));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutorBase.storedBoolean(StoredJson.parse("\"true\"")));

        assertEquals(Arrays.asList("A", null, "B"), DynamoDBExecutorBase.decodeSetMembers(Arrays.asList("a", null, "b"), String::toUpperCase));

        final var rawMapper = DynamoDBExecutorBase.rowMapper(RawObjects.class, Fn.<String> identity(), (v, c) -> v);
        assertEquals(List.of("x"), rawMapper.apply(Map.of("a", "x")));
    }

    // ---- storedContainerText ----

    @Test
    void nestedMapSnapshotRetainsDistinctIdentityKeysAndItsSize() {
        final var fields = new IdentityHashMap<String, Integer>();
        fields.put(new String("field"), 1);
        fields.put(new String("field"), 2);
        final var attribute = new AttributeValue("marker");
        final String json = DynamoDBExecutorBase.storedContainerText(List.of(attribute), AttributeValue.class::isInstance, (value, encode) -> {
            assertSame(attribute, value);
            final Map<?, ?> snapshot = assertInstanceOf(Map.class, encode.apply(fields));
            assertEquals(2, snapshot.size());
            assertEquals(List.of(1, 2), snapshot.values().stream().map(Integer.class::cast).sorted().toList());
            return snapshot.size();
        });
        assertEquals("[2]", json);
    }

    @Test
    void storedContainerTextEncodesMapKeysAcrossScalarAndCustomKeyTypes() {
        final Map<Object, AttributeValue> map = new LinkedHashMap<>();
        map.put("s", new AttributeValue("v1"));
        map.put(1, new AttributeValue("v2"));
        map.put(2L, new AttributeValue("v3"));
        map.put(Boolean.TRUE, new AttributeValue("v4"));
        map.put(DayOfWeek.MONDAY, new AttributeValue("v5"));

        final String json = DynamoDBExecutorBase.storedContainerText(map, AttributeValue.class::isInstance,
                (value, encode) -> Map.of("s", ((AttributeValue) value).getS()));

        assertNotNull(json);
        assertTrue(json.contains("\"s\""));
        assertTrue(json.contains("\"1\""));
        assertTrue(json.contains("\"2\""));
        assertTrue(json.contains("\"true\""));
        assertTrue(json.contains("\"MONDAY\""));
    }

    // ---- PageIterator & ItemColumns ----

    @Test
    void pageIteratorRowsOnCloseReleasesStateAndStopsFetching() {
        final AtomicInteger fetches = new AtomicInteger();
        final DynamoDBExecutorBase.PageIterator<List<Map<String, String>>, String> pages = new DynamoDBExecutorBase.PageIterator<>(page -> Map.of("k", "next"),
                page -> page) {
            @Override
            protected List<Map<String, String>> fetchPage(final Map<String, String> continuation) {
                fetches.incrementAndGet();
                return List.of(Map.of("id", "1"), Map.of("id", "2"));
            }
        };

        try (Stream<Map<String, String>> stream = pages.rows(row -> row)) {
            assertEquals(List.of(Map.of("id", "1")), stream.limit(1).toList());
        }

        assertEquals(1, fetches.get());
        assertFalse(pages.hasNext());
        assertEquals(1, fetches.get());
    }

    @Test
    void itemColumnsAddRowsHandlesDuplicateEqualKeysInIdentityHashMap() {
        final IdentityHashMap<String, String> duplicateKeyRow = new IdentityHashMap<>();
        duplicateKeyRow.put("id", "1");
        duplicateKeyRow.put(new String("name"), "first");
        duplicateKeyRow.put(new String("name"), "second");

        final Map<String, String> secondRow = new LinkedHashMap<>();
        secondRow.put("id", "2");
        secondRow.put("name", "third");

        final DynamoDBExecutorBase.ItemColumns<String> columns = new DynamoDBExecutorBase.ItemColumns<>(v -> v);
        columns.addPage(List.of(duplicateKeyRow, secondRow));
        final Dataset dataset = columns.finish();

        assertEquals(2, dataset.size());
        final int idCol = dataset.getColumnIndex("id");
        final int nameCol = dataset.getColumnIndex("name");
        assertEquals("1", dataset.get(0, idCol));
        assertTrue(Set.of("first", "second").contains(dataset.get(0, nameCol)));
        assertEquals("2", dataset.get(1, idCol));
        assertEquals("third", dataset.get(1, nameCol));
    }

    @Test
    void emptyItemsInTheRequestedSliceDoNotInferColumnsFromOtherRows() {
        final Map<String, AttributeValue> other = Map.of("id", new AttributeValue("outside"));
        final var dataset = DynamoDBExecutor.extractData(List.of(other, Map.of(), Map.of(), other), 1, 2);
        assertEquals(0, dataset.size());
        assertEquals(0, dataset.columnCount());
    }

    @Test
    void mapRowsAndItemColumnsHandleSequentialOffsetOverflowAndNegativeBounds() {
        final List<String> sequential = new LinkedList<>(List.of("a"));
        assertEquals(List.of(), DynamoDBExecutorBase.mapRows(sequential, 3, 2, Fn.identity()));

        final DynamoDBExecutorBase.ItemColumns<String> columns = new DynamoDBExecutorBase.ItemColumns<>(Fn.identity());
        assertThrows(IllegalArgumentException.class, () -> columns.addRows(List.of(), -1, 1));
        assertThrows(IllegalArgumentException.class, () -> columns.addRows(List.of(), 0, -1));
    }

    // ---- readCollectionRow & fillMapRow ----

    @Test
    @SuppressWarnings("rawtypes")
    void readCollectionRowRejectsNullInQueuesAndKeepsNullInLists() {
        final Map<String, Object> item = new LinkedHashMap<>();
        item.put("id", "1");
        item.put("missing", null);

        for (final Class<? extends java.util.Collection> rowClass : List.of(ArrayBlockingQueue.class, ArrayDeque.class, ConcurrentLinkedQueue.class)) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> DynamoDBExecutorBase.readCollectionRow(item, rowClass, Fn.identity()));

            assertEquals("Attribute (missing, null) is not accepted by the row collection " + rowClass.getName(), e.getMessage());
            assertInstanceOf(NullPointerException.class, e.getCause());
        }

        assertEquals(Arrays.asList("1", null), DynamoDBExecutorBase.readCollectionRow(item, ArrayList.class, Fn.identity()));
        final Map<String, Object> twoValues = new LinkedHashMap<>();
        twoValues.put("a", "1");
        twoValues.put("b", "2");
        assertEquals(List.of("1", "2"), new ArrayList<>(DynamoDBExecutorBase.readCollectionRow(twoValues, ArrayBlockingQueue.class, Fn.identity())));
    }

    @Test
    void rowContainersNameRejectedAttributesAcrossBothSdks() {
        final Map<String, AttributeValue> v1Null = new LinkedHashMap<>();
        v1Null.put("id", new AttributeValue("1"));
        v1Null.put("gone", new AttributeValue().withNULL(true));
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Null = new LinkedHashMap<>();
        v2Null.put("id", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("1"));
        v2Null.put("gone", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNul(true));

        final Map<String, AttributeValue> v1Mixed = new LinkedHashMap<>();
        v1Mixed.put("id", new AttributeValue("1"));
        v1Mixed.put("flag", new AttributeValue().withBOOL(true));
        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Mixed = new LinkedHashMap<>();
        v2Mixed.put("id", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("1"));
        v2Mixed.put("flag", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromBool(true));

        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> rowClass : List.of(ConcurrentHashMap.class, Hashtable.class, ConcurrentSkipListMap.class)) {
            final String message = "Attribute (gone, null) is not accepted by the row map " + rowClass.getName();
            checks.add(rejected(() -> DynamoDBExecutor.toList(new QueryResult().withItems(List.of(v1Null)), rowClass), message, NullPointerException.class));
            checks.add(rejected(
                    () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(v2Null)).build(), rowClass),
                    message, NullPointerException.class));
        }

        for (final Class<?> rowClass : List.of(ArrayBlockingQueue.class, ArrayDeque.class, ConcurrentLinkedQueue.class, TreeSet.class)) {
            final String message = "Attribute (gone, null) is not accepted by the row collection " + rowClass.getName();
            checks.add(rejected(() -> DynamoDBExecutor.toList(new QueryResult().withItems(List.of(v1Null)), rowClass), message, NullPointerException.class));
            checks.add(rejected(
                    () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(v2Null)).build(), rowClass),
                    message, NullPointerException.class));
        }

        final String sortedMessage = "Attribute (flag, true) is not accepted by the row collection " + TreeSet.class.getName();
        checks.add(
                rejected(() -> DynamoDBExecutor.toList(new QueryResult().withItems(List.of(v1Mixed)), TreeSet.class), sortedMessage, ClassCastException.class));
        checks.add(rejected(
                () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(v2Mixed)).build(), TreeSet.class),
                sortedMessage, ClassCastException.class));

        final Map<String, Object> expectedMap = new TreeMap<>();
        expectedMap.put("gone", null);
        expectedMap.put("id", "1");
        checks.add(() -> assertEquals(List.of(expectedMap, expectedMap), readBoth(v1Null, v2Null, TreeMap.class)));
        checks.add(() -> assertEquals(List.of(Arrays.asList("1", null), Arrays.asList("1", null)), readBoth(v1Null, v2Null, ArrayList.class)));

        assertAll(checks);
    }

    @Test
    void fillMapRowKeepsOrderNullValuesAndPropagatesDecoderFailures() {
        final Map<String, Object> item = new LinkedHashMap<>();
        item.put("b", "2");
        item.put("a", null);
        item.put("c", 3);
        final Map<String, Object> row = new LinkedHashMap<>();

        final Map<String, Object> result = DynamoDBExecutorBase.fillMapRow(item, row, v -> v instanceof String ? "s:" + v : v);

        assertSame(row, result);
        assertEquals(Arrays.asList("b", "a", "c"), new ArrayList<>(result.keySet()));
        assertEquals(Arrays.asList("s:2", null, 3), new ArrayList<>(result.values()));

        final Map<String, Object> empty = new HashMap<>();
        assertNull(DynamoDBExecutorBase.fillMapRow(empty, null, Fn.identity()));
        empty.put("id", "1");
        assertThrows(NullPointerException.class, () -> DynamoDBExecutorBase.fillMapRow(empty, null, Fn.identity()));

        final List<String> decoded = new ArrayList<>();
        final IllegalStateException failure = new IllegalStateException("bad attribute");
        final IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> DynamoDBExecutorBase.fillMapRow(Map.of("id", "1"), new ConcurrentHashMap<>(), v -> {
                    decoded.add(v);
                    throw failure;
                }));
        assertSame(failure, thrown);
        assertEquals(List.of("1"), decoded);
    }

    @Test
    void fillMapRowReportsNullRejectionBiMapDuplicatesAndUnsafeToString() {
        final Map<String, Object> withNull = new LinkedHashMap<>();
        withNull.put("id", "1");
        withNull.put("missing", null);
        final IllegalArgumentException nullEx = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.fillMapRow(withNull, new ConcurrentHashMap<>(), Fn.identity()));
        assertTrue(nullEx.getMessage().contains("missing"), nullEx.getMessage());
        assertTrue(nullEx.getMessage().contains(ConcurrentHashMap.class.getName()), nullEx.getMessage());
        assertInstanceOf(NullPointerException.class, nullEx.getCause());

        final BiMap<String, Object> seededBiMap = new BiMap<>();
        seededBiMap.put("id", "existing");
        final IllegalArgumentException existingEx = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.fillMapRow(Map.of("id", "new"), seededBiMap, v -> v));
        assertEquals("Row map already contains attribute 'id'", existingEx.getMessage());
        assertNull(existingEx.getCause());

        final Map<String, Object> dupBiMapItem = new LinkedHashMap<>();
        dupBiMapItem.put("first", "dup");
        dupBiMapItem.put("second", "dup");
        final IllegalArgumentException biMapRejected = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.fillMapRow(dupBiMapItem, new BiMap<>(), v -> v));
        assertTrue(biMapRejected.getMessage().contains("second"), biMapRejected.getMessage());

        final Object badValue = new ThrowingToString();
        final Map<String, Object> rejectingMap = new LinkedHashMap<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Object put(final String key, final Object value) {
                if (value instanceof ThrowingToString) {
                    throw new ClassCastException("rejected");
                }
                return super.put(key, value);
            }
        };
        final IllegalArgumentException mapRejected = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.fillMapRow(Map.of("bad", badValue), rejectingMap, v -> v));
        assertTrue(mapRejected.getMessage().contains(ThrowingToString.class.getName()), mapRejected.getMessage());

        final Map<String, Object> uncomparableItem = new LinkedHashMap<>();
        uncomparableItem.put("first", "ok");
        uncomparableItem.put("second", badValue);
        final IllegalArgumentException collRejected = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.readCollectionRow(uncomparableItem, TreeSet.class, v -> v));
        assertTrue(collRejected.getMessage().contains(ThrowingToString.class.getName()), collRejected.getMessage());
    }

    @Test
    void rejectedLookupInPopulatedRowReportsAttributeAndPreservesExistingValues() {
        final Map<String, Object> row = new TreeMap<>();
        row.put("original", 42);
        final Map<String, AttributeValue> invalid = java.util.Collections.singletonMap(null, new AttributeValue("bad"));
        final var error = assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(invalid, size -> row));
        assertInstanceOf(NullPointerException.class, error.getCause());
        assertTrue(error.getMessage().contains("Attribute (null"));
        assertEquals(Map.of("original", 42), row);
    }

    @Test
    void fillMapRowRethrowsIllegalArgumentExceptionFromNonBiMap() {
        final IllegalArgumentException custom = new IllegalArgumentException("custom map rejection");
        final Map<String, Object> rejectingMap = new LinkedHashMap<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Object put(final String key, final Object value) {
                throw custom;
            }
        };

        final IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.fillMapRow(Map.of("k", "v"), rejectingMap, Fn.identity()));
        assertSame(custom, thrown);
    }

    // ---- convertContainerElement, convertMismatchedValue, acceptsWholeBinary ----

    @Test
    void itemContextCodeEnumListAndBinaryValueMapsUseCodeRepresentation() {
        final Map<String, AttributeValue> v1Item = new LinkedHashMap<>();
        v1Item.put("statuses", new AttributeValue().withL(new AttributeValue().withN("20"), new AttributeValue().withS("FIRST")));
        v1Item.put("bytesMap", new AttributeValue().withM(Map.of("20", new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1, 2 })))));
        v1Item.put("bufferMap", new AttributeValue().withM(Map.of("10", new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 3, 4 })))));
        assertCodeEnumBeanDecoded(DynamoDBExecutor.toEntity(v1Item, CodeEnumBean.class));

        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Item = new LinkedHashMap<>();
        v2Item.put("statuses",
                software.amazon.awssdk.services.dynamodb.model.AttributeValue
                        .fromL(List.of(software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("20"),
                                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("FIRST"))));
        v2Item.put("bytesMap", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(Map.of("20", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] { 1, 2 })))));
        v2Item.put("bufferMap", software.amazon.awssdk.services.dynamodb.model.AttributeValue
                .fromM(Map.of("10", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] { 3, 4 })))));
        assertCodeEnumBeanDecoded(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(v2Item, CodeEnumBean.class));

        final Type<?> codeType = Type.of("com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBaseTest$CodeStatus(CODE)");
        assertEquals(CodeStatus.SECOND, DynamoDBExecutorBase.convertContainerElement("20", codeType, DynamoDBExecutorBase.MappingContext.ITEM));
        assertEquals(CodeStatus.FIRST, DynamoDBExecutorBase.convertContainerElement("FIRST", codeType, DynamoDBExecutorBase.MappingContext.ITEM));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.convertContainerElement("1", codeType, DynamoDBExecutorBase.MappingContext.ITEM));

        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(Map.of("statuses", new AttributeValue().withL(new AttributeValue().withN("1"))), CodeEnumBean.class));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(
                        Map.of("bytesMap", new AttributeValue().withM(Map.of("1", new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1 }))))),
                        CodeEnumBean.class));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(
                        Map.of("bufferMap", new AttributeValue().withM(Map.of("1", new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1 }))))),
                        CodeEnumBean.class));
    }

    @Test
    void mismatchedNumberAndWrappedBinaryUseTheirDeclaredSlots() {
        final Object number = DynamoDBExecutorBase.convertMismatchedValue(7, N.typeOf(Number.class), DynamoDBExecutorBase.MappingContext.ITEM);

        assertEquals(Integer.class, number.getClass());
        assertEquals(7, ((Number) number).intValue());
        assertTrue(DynamoDBExecutorBase.acceptsWholeBinary(createType(new TypeReference<Optional<byte[]>>() {
        })));
        assertFalse(DynamoDBExecutorBase.acceptsWholeBinary(createType(new TypeReference<Optional<String>>() {
        })));
    }

    @Test
    void convertContainerElementHandlesNonFiniteWrappersEnumMapNumberKeysAndBinaryTargets() {
        assertEquals(Double.NaN, DynamoDBExecutorBase.convertContainerElement("NaN", N.typeOf(Double.class), DynamoDBExecutorBase.MappingContext.ITEM));
        assertEquals(Optional.of(Double.NaN), DynamoDBExecutorBase.convertContainerElement("NaN", createType(new TypeReference<Optional<Double>>() {
        }), DynamoDBExecutorBase.MappingContext.ITEM));
        assertEquals(Optional.of(Double.NaN), DynamoDBExecutorBase.convertContainerElement("NaN", createType(new TypeReference<Optional<Number>>() {
        }), DynamoDBExecutorBase.MappingContext.ITEM));

        final Object enumMap = DynamoDBExecutorBase.convertContainerElement(Map.of("MONDAY", "a"), createType(new TypeReference<EnumMap<DayOfWeek, String>>() {
        }), DynamoDBExecutorBase.MappingContext.MAPPED_BEAN);
        assertInstanceOf(EnumMap.class, enumMap);
        assertEquals("a", ((EnumMap<?, ?>) enumMap).get(DayOfWeek.MONDAY));

        final Object numberKeyMap = DynamoDBExecutorBase.convertContainerElement(Map.of(1, "one"), createType(new TypeReference<Map<Number, String>>() {
        }), DynamoDBExecutorBase.MappingContext.MAPPED_BEAN);
        assertEquals(Map.of(1, "one"), numberKeyMap);

        final byte[] bytes = new byte[] { 1, 2 };
        assertArrayEquals(bytes,
                (byte[]) DynamoDBExecutorBase.convertContainerElement(bytes, N.typeOf(Serializable.class), DynamoDBExecutorBase.MappingContext.MAPPED_BEAN));
        assertNotNull(DynamoDBExecutorBase.convertContainerElement(bytes, N.typeOf(String.class), DynamoDBExecutorBase.MappingContext.MAPPED_BEAN));
        final Object buf = DynamoDBExecutorBase.convertContainerElement(bytes, N.typeOf(ByteBuffer.class), DynamoDBExecutorBase.MappingContext.MAPPED_BEAN);
        assertInstanceOf(ByteBuffer.class, buf);
        assertEquals(2, ((ByteBuffer) buf).remaining());
    }

    @Test
    void convertMismatchedValueRejectsBinaryForContainerBeanAndArrayLeaves() {
        final ByteBuffer bin = ByteBuffer.wrap(new byte[] { 1, 2 });
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutorBase.convertMismatchedValue(bin, createType(new TypeReference<List<List<Byte>>>() {
        }), DynamoDBExecutorBase.MappingContext.ITEM));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.convertMismatchedValue(bin, createType(new TypeReference<List<Map<String, Object>>>() {
                }), DynamoDBExecutorBase.MappingContext.ITEM));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutorBase.convertMismatchedValue(bin, createType(new TypeReference<List<Count>>() {
        }), DynamoDBExecutorBase.MappingContext.ITEM));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutorBase.convertMismatchedValue(bin, createType(new TypeReference<List<int[]>>() {
        }), DynamoDBExecutorBase.MappingContext.ITEM));
        assertEquals(List.of((byte) 1, (byte) 2), DynamoDBExecutorBase.convertMismatchedValue(bin, createType(new TypeReference<List<Byte>>() {
        }), DynamoDBExecutorBase.MappingContext.ITEM));
    }

    // ---- getAttrName ----

    @Test
    void getAttrNameCachesNamingPolicyConversionPerPolicy() {
        final BeanInfo beanInfo = ParserUtil.getBeanInfo(NamedBean.class);
        final PropInfo name = beanInfo.getPropInfo("customerFirstName");
        final PropInfo other = beanInfo.getPropInfo("other");

        assertAll(() -> {
            for (final NamingPolicy policy : NamingPolicy.values()) {
                final String expected = policy == NamingPolicy.CAMEL_CASE ? "customerFirstName" : policy.convert("customerFirstName");
                assertEquals(expected, DynamoDBExecutorBase.getAttrName(name, policy), policy.name());
                assertEquals(expected, DynamoDBExecutorBase.getAttrName(name, policy), policy.name() + " (cached)");
                assertEquals("explicit_col", DynamoDBExecutorBase.getAttrName(other, policy), policy.name());
            }
        }, () -> assertSame(DynamoDBExecutorBase.getAttrName(name, NamingPolicy.SNAKE_CASE), DynamoDBExecutorBase.getAttrName(name, NamingPolicy.SNAKE_CASE)),
                () -> assertEquals(Map.of("customer_first_name", new AttributeValue("a"), "explicit_col", new AttributeValue("b")),
                        DynamoDBExecutor.toItem(namedBean("a"), NamingPolicy.SNAKE_CASE)),
                () -> assertEquals(
                        Map.of("CUSTOMER_FIRST_NAME", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("a"), "explicit_col",
                                software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("b")),
                        com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(namedBean("a"), NamingPolicy.SCREAMING_SNAKE_CASE)));
    }

    // ---- EntityMapping ----

    @Test
    void entityMappingKeyKeepsDeclarationOrderAcrossNamingPoliciesAndMatchesItemOrder() {
        final DynamoDBExecutorBase.EntityMapping<Event> camel = new DynamoDBExecutorBase.EntityMapping<>(Event.class, NamingPolicy.CAMEL_CASE,
                ConcurrentHashMap.newKeySet());
        final Map<String, Object> key = camel.key(event(), (name, value) -> value);
        assertEquals(List.of("pk", "sk"), new ArrayList<>(key.keySet()));
        assertEquals(List.of("z1", "2026-12-16"), new ArrayList<>(key.values()));

        final Map<String, Object> item = camel.item(event(), (name, value) -> value, value -> value);
        assertEquals(new ArrayList<>(item.keySet()).subList(0, 2), new ArrayList<>(key.keySet()));

        final DynamoDBExecutorBase.EntityMapping<Event> screaming = new DynamoDBExecutorBase.EntityMapping<>(Event.class, NamingPolicy.SCREAMING_SNAKE_CASE,
                ConcurrentHashMap.newKeySet());
        final Map<String, Object> screamingKey = screaming.key(event(), (name, value) -> value);
        assertEquals(List.of("PK", "SK"), new ArrayList<>(screamingKey.keySet()));
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    void v1MapperRequestKeyKeepsDeclarationOrder() {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        when(client.getItem(any(String.class), any(Map.class))).thenReturn(new GetItemResult());
        when(client.deleteItem(any(String.class), any(Map.class))).thenReturn(new DeleteItemResult());
        final DynamoDBExecutor.Mapper<Event> mapper = new DynamoDBExecutor(client).mapper(Event.class);

        mapper.getItem(event());
        mapper.deleteItem(event());

        final ArgumentCaptor<Map> get = ArgumentCaptor.forClass(Map.class);
        verify(client).getItem(eq("Events"), get.capture());
        assertEquals(List.of("pk", "sk"), new ArrayList<>(get.getValue().keySet()));

        final ArgumentCaptor<Map> delete = ArgumentCaptor.forClass(Map.class);
        verify(client).deleteItem(eq("Events"), delete.capture());
        assertEquals(List.of("pk", "sk"), new ArrayList<>(delete.getValue().keySet()));
    }

    @Test
    void entityMappingRejectsNonBeanNonMapSubclassAndTableRowsHandlesNullResponse() {
        final DynamoDBExecutorBase.EntityMapping<Event> mapping = new DynamoDBExecutorBase.EntityMapping<>(Event.class, NamingPolicy.CAMEL_CASE,
                ConcurrentHashMap.newKeySet());
        final CharSeqEvent nonBeanSubclass = new CharSeqEvent();
        nonBeanSubclass.setPk("p1");
        nonBeanSubclass.setSk("s1");

        assertThrows(IllegalArgumentException.class, () -> mapping.item(nonBeanSubclass, (name, value) -> value, Fn.identity()));
        assertEquals(List.of(), DynamoDBExecutorBase.tableRows(null, "Events"));
    }

    @Test
    void checkReadableEntityClassAcceptsMutableAbstractAndBuilderImmutableClassesAndRejectsUnreadable() {
        DynamoDBExecutorBase.checkReadableEntityClass(ParserUtil.getBeanInfo(Event.class));
        DynamoDBExecutorBase.checkReadableEntityClass(ParserUtil.getBeanInfo(AbstractImmutableEntity.class));
        DynamoDBExecutorBase.checkReadableEntityClass(ParserUtil.getBeanInfo(BuilderImmutableEntity.class));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutorBase.checkReadableEntityClass(ParserUtil.getBeanInfo(UnreadableImmutableEntity.class)));
    }

    // ---- Helpers & fixtures ----

    private static List<Object> readBoth(final Map<String, AttributeValue> v1Item,
            final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> v2Item, final Class<?> rowClass) {
        return List.of(DynamoDBExecutor.toList(new QueryResult().withItems(List.of(v1Item)), rowClass).get(0),
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(v2Item)).build(), rowClass).get(0));
    }

    private static Executable rejected(final Runnable read, final String expectedMessage, final Class<? extends Throwable> expectedCause) {
        return () -> {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, read::run);
            assertEquals(expectedMessage, e.getMessage());
            assertInstanceOf(expectedCause, e.getCause());
        };
    }

    private static void assertCodeEnumBeanDecoded(final CodeEnumBean bean) {
        assertEquals(List.of(CodeStatus.SECOND, CodeStatus.FIRST), bean.getStatuses());
        assertArrayEquals(new byte[] { 1, 2 }, bean.getBytesMap().get(CodeStatus.SECOND));
        final ByteBuffer buf = bean.getBufferMap().get(CodeStatus.FIRST);
        final byte[] remaining = new byte[buf.remaining()];
        buf.duplicate().get(remaining);
        assertArrayEquals(new byte[] { 3, 4 }, remaining);
    }

    private static NamedBean namedBean(final String firstName) {
        final NamedBean bean = new NamedBean();
        bean.setCustomerFirstName(firstName);
        bean.setOther("b");
        return bean;
    }

    private static Event event() {
        final Event e = new Event();
        e.setPk("z1");
        e.setSk("2026-12-16");
        e.setBody("b");
        return e;
    }

    public record Count(int total) {
    }

    public record NativeItem(AttributeValue payload) {
    }

    public static class Attributes extends LinkedHashMap<String, AttributeValue> {
        private static final long serialVersionUID = 1L;
    }

    public record NativeSlots(Optional<AttributeValue> wrapped, List<AttributeValue> sequence, Map<String, AttributeValue> entries, NativeItem nested) {
    }

    public record AttributeRows(List<Map<String, AttributeValue>> rows, List<NativeItem> children) {
    }

    public record AttributeHolder(List<AttributeValue> values, Map<String, AttributeValue> named) {
    }

    public static class WrappedAttributes extends LinkedHashMap<String, Optional<AttributeValue>> {
        private static final long serialVersionUID = 1L;
    }

    public record RecursiveBean(RecursiveBean child) {
    }

    public static class Longs extends ArrayList<Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class Metrics extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class FormattedAmount {
        @JsonXmlField(numberFormat = "#")
        public Optional<Long> amount;
    }

    public static class AmountEnvelope {
        public FormattedAmount body;
    }

    public static class DatedOptional {
        @JsonXmlField(dateFormat = "long")
        public Optional<Long> when;
    }

    public static class ReachableFormatBean {
        @JsonXmlField(numberFormat = "#")
        public Long amount;
    }

    public static class FormatOwner<T> {
        public T value;

        public class Inner {
            public String label;
        }
    }

    public static class FormatCarrier {
        public FormatOwner<ReachableFormatBean>.Inner nested;
    }

    public static class PlainCarrier {
        public FormatOwner<String>.Inner nested;
    }

    public static class SerializeThenFormat {
        @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY, numberFormat = "#")
        public Long hidden;

        @JsonXmlField(numberFormat = "#")
        public Long shown;
    }

    public static final class TextNumber extends Number {
        private static final long serialVersionUID = 1L;
        private final String text;

        TextNumber(final String text) {
            this.text = text;
        }

        @Override
        public String toString() {
            return text;
        }

        @Override
        public int intValue() {
            return 0;
        }

        @Override
        public long longValue() {
            return 0L;
        }

        @Override
        public float floatValue() {
            return 0f;
        }

        @Override
        public double doubleValue() {
            return 0d;
        }
    }

    private static final class ThrowingToString {
        @Override
        public String toString() {
            throw new IllegalStateException("toString must not be called");
        }
    }

    public enum CodeStatus {
        FIRST(10), SECOND(20);

        private final int code;

        CodeStatus(final int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }
    }

    public static class CodeEnumBean {
        @JsonXmlField(type = "List<com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBaseTest$CodeStatus(CODE)>")
        private List<CodeStatus> statuses;
        @JsonXmlField(type = "Map<com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBaseTest$CodeStatus(CODE), byte[]>")
        private Map<CodeStatus, byte[]> bytesMap;
        @JsonXmlField(type = "Map<com.landawn.abacus.da.aws.dynamodb.DynamoDBExecutorBaseTest$CodeStatus(CODE), ByteBuffer>")
        private Map<CodeStatus, ByteBuffer> bufferMap;

        public List<CodeStatus> getStatuses() {
            return statuses;
        }

        public void setStatuses(final List<CodeStatus> statuses) {
            this.statuses = statuses;
        }

        public Map<CodeStatus, byte[]> getBytesMap() {
            return bytesMap;
        }

        public void setBytesMap(final Map<CodeStatus, byte[]> bytesMap) {
            this.bytesMap = bytesMap;
        }

        public Map<CodeStatus, ByteBuffer> getBufferMap() {
            return bufferMap;
        }

        public void setBufferMap(final Map<CodeStatus, ByteBuffer> bufferMap) {
            this.bufferMap = bufferMap;
        }
    }

    public static class NamedBean {
        private String customerFirstName;
        @Column("explicit_col")
        private String other;

        public String getCustomerFirstName() {
            return customerFirstName;
        }

        public void setCustomerFirstName(final String customerFirstName) {
            this.customerFirstName = customerFirstName;
        }

        public String getOther() {
            return other;
        }

        public void setOther(final String other) {
            this.other = other;
        }
    }

    @Table("Events")
    public static class Event {
        @Id
        private String pk;
        @Id
        private String sk;
        private String body;

        public String getPk() {
            return pk;
        }

        public void setPk(final String pk) {
            this.pk = pk;
        }

        public String getSk() {
            return sk;
        }

        public void setSk(final String sk) {
            this.sk = sk;
        }

        public String getBody() {
            return body;
        }

        public void setBody(final String body) {
            this.body = body;
        }
    }

    public static class RawObjects extends ArrayList<Object> {
        private static final long serialVersionUID = 1L;
    }

    public static class ObjectKeyMap extends LinkedHashMap<Object, Object> {
        private static final long serialVersionUID = 1L;
    }

    public static class LongKeyObjectMap extends LinkedHashMap<Long, Object> {
        private static final long serialVersionUID = 1L;
    }

    public static class NestedList<T> extends ArrayList<List<T>> {
        private static final long serialVersionUID = 1L;
    }

    public static class CharSeqEvent extends Event implements CharSequence {
        @Override
        public int length() {
            return 0;
        }

        @Override
        public char charAt(final int index) {
            throw new IndexOutOfBoundsException(index);
        }

        @Override
        public CharSequence subSequence(final int start, final int end) {
            return "";
        }
    }

    @Entity
    public abstract static class AbstractImmutableEntity {
        private final String id;

        protected AbstractImmutableEntity(final String id) {
            this.id = id;
        }

        public String getId() {
            return id;
        }
    }

    public static final class BuilderImmutableEntity {
        private final String id;

        private BuilderImmutableEntity(final String id) {
            this.id = id;
        }

        public String getId() {
            return id;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String id;

            public Builder id(final String id) {
                this.id = id;
                return this;
            }

            public BuilderImmutableEntity build() {
                return new BuilderImmutableEntity(id);
            }
        }
    }

    @Entity
    public static final class UnreadableImmutableEntity {
        private final String id;
        private final String name;

        public UnreadableImmutableEntity() {
            this.id = "1";
            this.name = "n";
        }

        public String getId() {
            return id;
        }

        public String getName() {
            return name;
        }
    }
}
