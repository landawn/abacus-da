/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.AbstractCollection;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.Multiset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Pair;
import com.landawn.abacus.util.u.Nullable;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

/**
 * Verifies SDK v2 native {@link AttributeValue} and {@link SdkBytes} conversion across wrappers, containers, dotted paths,
 * and JSON-stored representations.
 */
public class DynamoDBSdkValueMappingTest {

    private static final SdkBytes BYTES = SdkBytes.fromByteArray(new byte[] { 0, -1, 42 });

    // ---- toAttributeValue / toValue direct & wrapped SDK types ----

    @Test
    public void wrappedSdkBytesAndToValueFastPaths() {
        final SdkBytes bytes = SdkBytes.fromByteArray(new byte[] { 1, 2, 3 });
        assertEquals(AttributeValue.fromB(bytes), DynamoDBExecutor.toAttributeValue(Optional.of(bytes)));

        final AttributeValue av = AttributeValue.fromB(bytes);
        assertSame(av, DynamoDBExecutor.toValue(av, AttributeValue.class));
        assertNull(DynamoDBExecutor.toValue(null, AttributeValue.class));
        assertSame(bytes, DynamoDBExecutor.toValue(av, SdkBytes.class));
        assertNull(DynamoDBExecutor.toValue(AttributeValue.fromNul(true), SdkBytes.class));
        assertNull(DynamoDBExecutor.toValue(null, SdkBytes.class));

        final String b64 = Base64.getEncoder().encodeToString(new byte[] { 4, 5 });
        assertArrayEquals(new byte[] { 4, 5 }, DynamoDBExecutor.toValue(AttributeValue.fromS(b64), SdkBytes.class).asByteArray());
    }

    @Test
    public void byteListsCanBeReadIntoASingleSdkBuffer() {
        final AttributeValue bytes = AttributeValue.fromL(List.of(AttributeValue.fromN("0"), AttributeValue.fromN("-1"), AttributeValue.fromN("42")));
        assertEquals(BYTES, DynamoDBExecutor.toValue(bytes, SdkBytes.class));
    }

    @Test
    public void containerTextStaysPlainJson() {
        assertEquals("{\"k\": {\"N\": \"1\"}}", DynamoDBExecutor.toAttributeValue(Map.of("k", AttributeValue.fromN("1"))).s());
        assertEquals("{\"k\": [1, 2]}", DynamoDBExecutor.toAttributeValue(Map.of("k", List.of(1, 2))).s());
        assertEquals("[[], {}, null]", DynamoDBExecutor.toAttributeValue(Arrays.asList(List.of(), Map.of(), null)).s());
        // Only the SDK values of a mixed container are replaced.
        assertEquals("[{\"SS\": [\"a\"]}, \"AP8q\", 0, \"x\"]",
                DynamoDBExecutor.toAttributeValue(List.of(AttributeValue.fromSs(List.of("a")), BYTES, new Date(0), "x")).s());
    }

    @Test
    public void unreadableContainersAreRejected() {
        final Collection<Object> ordinary = new ArrayList<>();
        ordinary.add(ordinary);
        assertThrows(RuntimeException.class, () -> DynamoDBExecutor.toAttributeValue(ordinary));

        final Collection<Object> cyclic = new ArrayList<>(List.of(BYTES));
        cyclic.add(cyclic);
        final Map<String, SdkBytes> names = new IdentityHashMap<>();
        names.put(new String("id"), BYTES);
        names.put(new String("id"), BYTES);
        for (final Object invalid : List.of(cyclic, names, List.of(AttributeValue.builder().build()), List.of(AttributeValue.builder().s("a").n("1").build()),
                List.of(AttributeValue.fromL(Arrays.asList((AttributeValue) null))))) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(invalid));
        }
    }

    @Test
    public void oneSdkValueAtAnyPositionLeavesOrdinaryValuesUnchanged() {
        final List<Object> ordinary = ordinaryValues();
        final Map<String, Object> fields = new LinkedHashMap<>();
        ordinary.forEach(value -> fields.put("k" + fields.size(), value));

        for (final Object container : List.of(ordinary, fields, ordinary.toArray())) {
            assertEquals(N.toJson(container), DynamoDBExecutor.toAttributeValue(container).s());
        }

        final String listText = N.toJson(ordinary);
        final String mapText = N.toJson(fields);
        final String tagged = "{\"N\": \"1\"}";

        for (int i = 0; i <= ordinary.size(); i += ordinary.size() / 3) {
            final List<Object> mixed = new ArrayList<>(ordinary);
            mixed.add(i, Optional.of(AttributeValue.fromN("1")));
            assertEquals(
                    N.toJson(ordinary.subList(0, i)).replaceFirst("]$", i == 0 ? "" : ", ") + tagged + (i == ordinary.size() ? "]" : ", ")
                            + N.toJson(ordinary.subList(i, ordinary.size())).substring(1).replaceFirst("^]$", ""),
                    DynamoDBExecutor.toAttributeValue(mixed).s());
        }

        fields.put("sdk", AttributeValue.fromN("1"));
        assertEquals(mapText.substring(0, mapText.length() - 1) + ", \"sdk\": " + tagged + "}", DynamoDBExecutor.toAttributeValue(fields).s());
        assertEquals("[" + listText + ", " + tagged + "]", DynamoDBExecutor.toAttributeValue(List.of(ordinary, AttributeValue.fromN("1"))).s());
    }

    /** The JSON form of a multiset is an object with its elements as the keys, from which no SDK value can be read. */
    @Test
    public void multisetsOfSdkValuesAreRejected() {
        for (final Object value : List.of(BYTES, AttributeValue.fromN("1"))) {
            assertThrows(ParsingException.class, () -> DynamoDBExecutor.toAttributeValue(Multiset.of(value)));
            assertThrows(ParsingException.class, () -> DynamoDBExecutor.toAttributeValue(List.of(Multiset.of(value))));
        }
        assertEquals("{\"a\": 2}", DynamoDBExecutor.toAttributeValue(Multiset.of("a", "a")).s());
    }

    @Test
    public void mapKeysMustBeDistinctAfterEncodingSdkValues() {
        final Map<Object, Object> values = new LinkedHashMap<>();
        final List<?> shared = List.of(BYTES);
        values.put(1, shared);
        values.put("1", shared);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(values));
        values.put("1", null);
        // The earlier reference has already been converted when the map is visited.
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(List.of(shared, Optional.of(values))));
        final UUID uuid = new UUID(1, 2);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(Map.of(uuid, shared, uuid.toString(), shared)));
        assertEquals(DynamoDBExecutor.toAttributeValue(Map.of(uuid.toString(), shared)).s(), DynamoDBExecutor.toAttributeValue(Map.of(uuid, shared)).s());
    }

    @Test
    public void ordinaryIdentityMapsKeepAllEntriesAndReadSharedValuesOnce() {
        final Map<String, Object> values = new IdentityHashMap<>();
        final SinglePass shared = new SinglePass(List.of(1, 2));
        values.put(new String("k"), shared);
        values.put(new String("k"), shared);
        assertEquals("{\"k\": [1, 2], \"k\": [1, 2]}", DynamoDBExecutor.toAttributeValue(values).s());
    }

    @Test
    public void cyclicMapKeysAreRejectedBeforeHashing() {
        final List<Object> key = new ArrayList<>();
        final Map<Object, Object> values = new IdentityHashMap<>();
        values.put(key, AttributeValue.fromN("3"));
        key.add(key);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(values));
        key.set(0, Optional.of(values));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(values));
    }

    @Test
    public void characterArraysKeepTheirOriginalStoredText() {
        final Character[] letters = { 'x', null, '\'', '\\' };
        final String text = N.typeOf(Character[].class).stringOf(letters);
        assertEquals(text, DynamoDBExecutor.toAttributeValue(letters).s());
        assertEquals(text, DynamoDBExecutor.toAttributeValue(Optional.of(letters)).s());
        assertEquals(N.toJson(List.of((Object) letters)), DynamoDBExecutor.toAttributeValue(List.of((Object) letters)).s());
    }

    @Test
    public void malformedSdkMembersAreRejectedBeforeWriting() {
        final Map<String, AttributeValue> duplicateMap = new IdentityHashMap<>();
        duplicateMap.put(new String("a"), AttributeValue.fromS("1"));
        duplicateMap.put(new String("a"), AttributeValue.fromS("2"));
        final AttributeValue duplicateKeysAttr = mock(AttributeValue.class);
        when(duplicateKeysAttr.type()).thenReturn(AttributeValue.Type.M);
        when(duplicateKeysAttr.m()).thenReturn(duplicateMap);

        for (final AttributeValue invalid : List.of(AttributeValue.fromN("NaN"), AttributeValue.fromNs(List.of("1", "x")),
                AttributeValue.fromNs(Arrays.asList("2", null)), AttributeValue.fromSs(Arrays.asList("a", null)),
                AttributeValue.fromBs(Arrays.asList(BYTES, null)), AttributeValue.fromL(Arrays.asList((AttributeValue) null)),
                AttributeValue.fromM(Collections.singletonMap(null, AttributeValue.fromS("a"))), AttributeValue.fromM(Collections.singletonMap("a", null)),
                duplicateKeysAttr)) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(Map.of("data", List.of(Optional.of(invalid)))));
        }
    }

    @Test
    public void ordinaryAndSdkCollectionsAreReadOnceEvenWhenShared() {
        assertEquals("[1, 2, 3]", DynamoDBExecutor.toAttributeValue(new SinglePass(List.of(1, 2, 3))).s());
        final SinglePass mixed = new SinglePass(List.of("x", BYTES, 3));
        final String expected = "[\"x\", \"AP8q\", 3]";
        assertEquals("[" + expected + ", {\"copy\": " + expected + "}]",
                DynamoDBExecutor.toAttributeValue(List.of(Optional.of(mixed), Map.of("copy", mixed))).s());
    }

    @Test
    public void sharedPathsToACycleAreRejectedOnTheFirstTraversal() {
        final List<Object> root = new ArrayList<>();
        Object child = root;
        for (int i = 0; i < 20; i++) {
            child = new SinglePass(List.of(child, child));
        }
        root.add(child);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(root));
    }

    @Test
    public void anSdkValueBeforeADeepBranchCannotBypassTheDepthLimit() {
        Object branch = 1;
        AttributeValue nativeValue = AttributeValue.fromN("1");
        for (int i = 0; i < 5000; i++) {
            branch = List.of(branch);
            nativeValue = AttributeValue.fromL(List.of(nativeValue));
        }
        final List<Object> mixed = List.of(BYTES, branch);
        final List<AttributeValue> nativeValues = List.of(nativeValue);
        assertThrows(ParsingException.class, () -> DynamoDBExecutor.toAttributeValue(mixed));
        assertThrows(ParsingException.class, () -> DynamoDBExecutor.toAttributeValue(nativeValues));
    }

    @Test
    public void deepAndWideCyclicContainersAreScannedInBoundedTime() {
        final List<Object> cyclic = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            cyclic.add(Holder.of(cyclic));
        }
        assertTimeoutPreemptively(Duration.ofSeconds(20), () -> assertThrows(RuntimeException.class, () -> DynamoDBExecutor.toAttributeValue(cyclic)));

        List<Object> nested = List.of(BYTES);
        for (int i = 0; i < 100; i++) {
            nested = Arrays.asList(1, nested);
        }
        assertEquals("[1, ".repeat(100) + "[\"AP8q\"]" + "]".repeat(100), DynamoDBExecutor.toAttributeValue(nested).s());
        for (int i = 0; i < 100_000; i++) {
            nested = Arrays.asList(1, nested);
        }
        final Object tooDeep = nested;
        assertThrows(ParsingException.class, () -> DynamoDBExecutor.toAttributeValue(tooDeep));
    }

    // ---- toEntity / toList round trips with SDK containers, wrappers, and stored JSON ----

    @Test
    public void everyAttributeKindRoundTripsInEveryContainerType() {
        for (final AttributeValue value : List.of(AttributeValue.fromS("text"), AttributeValue.fromS(""), AttributeValue.fromN("1.00"),
                AttributeValue.fromBool(false), AttributeValue.fromNul(true), AttributeValue.fromB(BYTES), AttributeValue.fromBs(List.of(BYTES)),
                AttributeValue.fromSs(List.of("a", "b")), AttributeValue.fromNs(List.of("1", "2")), AttributeValue.fromL(List.of()),
                AttributeValue.fromL(List.of(AttributeValue.fromB(BYTES))), AttributeValue.fromM(Map.of("x", AttributeValue.fromSs(List.of("a")))))) {
            final Map<Integer, AttributeValue[]> arrays = new LinkedHashMap<>(Map.of(7, new AttributeValue[] { value }));
            final Attributes source = new Attributes(Map.of("k", value), Set.of(value), new ArrayDeque<>(List.of(value)), List.of(List.of(), List.of(value)),
                    Map.of("k", List.of(value)), List.of(Optional.empty(), Optional.of(value)), List.of(Map.of("k", Holder.of(Nullable.of(value)))), arrays,
                    Optional.of(List.of(value)));
            final Attributes result = DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(source), Attributes.class);

            assertAll(value.toString(), () -> assertEquals(source.map(), result.map()), () -> assertEquals(source.set(), result.set()),
                    () -> assertEquals(List.copyOf(source.deque()), List.copyOf(result.deque())), () -> assertEquals(source.nested(), result.nested()),
                    () -> assertEquals(source.lists(), result.lists()), () -> assertEquals(source.wrapped(), result.wrapped()),
                    () -> assertEquals(value, result.rows().getFirst().get("k").value().get()), () -> assertEquals(value, result.arrays().get(7)[0]),
                    () -> assertEquals(source.held(), result.held()));
        }
    }

    @Test
    public void binaryValuesRoundTripInEveryContainerType() {
        final Binaries source = new Binaries(Arrays.asList(null, BYTES), Set.of(BYTES), new SdkBytes[] { BYTES }, Map.of("k", BYTES),
                List.of(Optional.of(BYTES), Optional.empty()), Map.of("k", List.of(BYTES)));
        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(source);
        final Binaries result = DynamoDBExecutor.toEntity(item, Binaries.class);

        assertEquals("[\"AP8q\", null]", item.get("wrapped").s());
        assertEquals(source.list(), result.list());
        assertEquals(source.set(), result.set());
        assertArrayEquals(source.array(), result.array());
        assertEquals(source.map(), result.map());
        assertEquals(source.wrapped(), result.wrapped());
        assertEquals(source.lists(), result.lists());
    }

    @Test
    public void mixedMapsReadBackAsOrdinaryJson() {
        final AttributeValue number = AttributeValue.fromN("1");
        final Map<String, Object> data = new LinkedHashMap<>();
        data.put("id", "a");
        data.put("bytes", BYTES);
        data.put("held", Optional.of(BYTES));
        data.put("attribute", Holder.of(number));
        data.put("list", List.of(BYTES));
        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(Map.of("data", data));

        assertEquals("{\"id\": \"a\", \"bytes\": \"AP8q\", \"held\": \"AP8q\", \"attribute\": {\"N\": \"1\"}, \"list\": [\"AP8q\"]}", item.get("data").s());
        assertEquals(Map.of("id", "a", "bytes", "AP8q", "held", "AP8q", "attribute", Map.of("N", "1"), "list", List.of("AP8q")),
                DynamoDBExecutor.toEntity(item, MixedRow.class).data());
    }

    @Test
    public void sdkTypesAreResolvedAtDottedLeavesAndInsideWrappers() {
        final SdkBytes bytes = SdkBytes.fromUtf8String("payload");
        final AttributeValue binary = AttributeValue.fromB(bytes);
        final AttributeValue raw = AttributeValue.fromN("42");
        final Map<String, AttributeValue> dotted = Map.of("fields.held", binary, "fields.available", binary, "fields.raw", raw);
        final BinaryFields fields = DynamoDBExecutor.toEntity(dotted, Envelope.class).fields;

        assertSame(bytes, fields.held.value());
        assertSame(bytes, fields.available.get());
        assertSame(raw, fields.raw);
        assertEquals(Map.of("held", binary, "available", binary, "raw", raw), DynamoDBExecutor.toItem(fields));
    }

    @Test
    public void sdkAttributesAndBinaryWrappersRoundTripInEntityAndPageReads() {
        final SdkBytes bytes = SdkBytes.fromByteArray(new byte[] { 0, -1, 42 });
        for (final AttributeValue value : List.of(AttributeValue.fromS("10"), AttributeValue.fromN("10"), AttributeValue.fromNul(true),
                AttributeValue.fromM(Map.of("inner", AttributeValue.fromB(bytes))))) {
            final NativeItem original = new NativeItem(value, bytes, Optional.of(bytes), Optional.of(Optional.of(bytes)));
            final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(original);
            final NativeItem result = DynamoDBExecutor.toEntity(item, NativeItem.class);
            assertEquals(original, result);
            assertSame(value, result.payload());
            assertSame(bytes, result.data());
            final QueryResponse page = QueryResponse.builder().items(List.of(item)).build();
            assertEquals(List.of(original), DynamoDBExecutor.toList(page, NativeItem.class));
        }

        final NativeItem empty = new NativeItem(AttributeValue.fromNul(true), null, Optional.empty(), Optional.empty());
        assertEquals(empty, DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(empty), NativeItem.class));
        final QueryResponse single = QueryResponse.builder().items(List.of(Map.of("data", AttributeValue.fromB(bytes)))).build();
        assertEquals(List.of(bytes), DynamoDBExecutor.toList(single, BinaryList.class).getFirst());
    }

    @Test
    public void nativeAttributesSurviveWrappedAndNestedReads() {
        final AttributeValue number = AttributeValue.fromN("42");
        final AttributeValue nil = AttributeValue.fromNul(true);
        final AttributeValue nested = AttributeValue.fromM(Map.of("raw", nil));
        final AttributeValue sequence = AttributeValue.fromL(List.of(number, nil, nested));
        final NativeSlots slots = DynamoDBExecutor.toEntity(Map.of("wrapped", number, "sequence", sequence, "entries", nested, "nested", nested, "array",
                sequence, "deep", AttributeValue.fromL(List.of(nested))), NativeSlots.class);

        assertSame(number, slots.wrapped().orElseThrow());
        assertSame(number, DynamoDBExecutor.toAttributeValue(slots.wrapped()));
        assertSame(nil, DynamoDBExecutor.toAttributeValue(Nullable.of(Holder.of(nil))));
        assertSame(number, slots.sequence().getFirst());
        assertSame(nil, slots.sequence().get(1));
        assertSame(nested, slots.sequence().getLast());
        assertSame(nil, slots.entries().get("raw"));
        assertSame(nil, slots.nested().raw);
        assertSame(nested, slots.array()[2]);
        assertSame(nil, slots.deep().getFirst().get("raw").value().get());

        final QueryResponse page = QueryResponse.builder().items(List.of(Map.of("n", number, "nil", nil))).build();
        final WrappedAttributes row = DynamoDBExecutor.toList(page, WrappedAttributes.class).getFirst();
        assertSame(number, row.get("n").orElseThrow());
        assertSame(nil, row.get("nil").orElseThrow());
    }

    @Test
    public void singleMapPreservesAttributesAndBytesInCollectionElements() {
        final AttributeValue number = AttributeValue.fromN("42");
        final SdkBytes bytes = SdkBytes.fromUtf8String("hi");
        final AttributeValue map = AttributeValue.fromM(Map.of("raw", number, "held", AttributeValue.fromB(bytes)));
        for (final AttributeValue value : List.of(map, AttributeValue.fromL(List.of(map)))) {
            final AttributeRows rows = DynamoDBExecutor.toEntity(Map.of("rows", value, "children", value), AttributeRows.class);
            assertSame(number, rows.rows().getFirst().get("raw"));
            assertSame(number, rows.children().getFirst().orElseThrow().raw);
            assertSame(bytes, rows.children().getFirst().orElseThrow().held.value());
            final NativeSlots slots = DynamoDBExecutor.toEntity(Map.of("deep", value), NativeSlots.class);
            assertSame(number, slots.deep().getFirst().get("raw").value().get());
        }
    }

    @Test
    public void storedAttributeMapsRequireAnExplicitAttributeKind() {
        final AttributeValue encoded = AttributeValue.fromS("{\"x\":{\"n\":\"42\"},\"y\":{\"S\":\"42\"}}");
        final NativeSlots slots = DynamoDBExecutor.toEntity(Map.of("entries", encoded), NativeSlots.class);
        assertEquals("42", slots.entries().get("x").n());
        assertEquals("42", slots.entries().get("y").s());

        for (final String invalid : List.of("42", "true", "\"42\"", "{}", "{\"other\":42}", "{\"n\":\"42\",\"s\":\"42\"}", "{\"N\":\"bad\"}", "{\"N\":42}",
                "{\"BOOL\":\"false\"}", "{\"SS\":42}")) {
            final AttributeValue value = AttributeValue.fromS("{\"x\":" + invalid + "}");
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("entries", value), NativeSlots.class));
        }
    }

    @Test
    public void storedAttributeValuesRetainNestedKindsAndWrappers() {
        final String json = """
                [{"item":{"M":{"list":{"L":[{"B":"YWJj"},{"BOOL":false},{"NULL":true}]},
                "strings":{"SS":["a","b"]},"numbers":{"NS":["1","2"]},"bytes":{"BS":["YQ==","Yg=="]}}}}]
                """;
        final NativeSlots slots = DynamoDBExecutor.toEntity(Map.of("deep", AttributeValue.fromS(json)), NativeSlots.class);
        final Map<String, AttributeValue> members = slots.deep().getFirst().get("item").value().get().m();

        assertEquals(List.of(AttributeValue.fromB(SdkBytes.fromUtf8String("abc")), AttributeValue.fromBool(false), AttributeValue.fromNul(true)),
                members.get("list").l());
        assertEquals(List.of("a", "b"), members.get("strings").ss());
        assertEquals(List.of("1", "2"), members.get("numbers").ns());
        assertEquals(List.of(SdkBytes.fromUtf8String("a"), SdkBytes.fromUtf8String("b")), members.get("bytes").bs());
    }

    @Test
    public void storedBinaryMapsDecodeValuesAndRejectNonTextDuringMapping() {
        final AttributeValue encoded = AttributeValue.fromS("{\"x\":\"YWJj\",\"empty\":\"\",\"missing\":null}");
        final BinarySlots slots = DynamoDBExecutor.toEntity(Map.of("entries", encoded), BinarySlots.class);
        assertEquals("abc", slots.entries().get("x").asUtf8String());
        assertEquals(0, slots.entries().get("empty").asByteArray().length);
        assertTrue(slots.entries().containsKey("missing"));
        assertNull(slots.entries().get("missing"));

        final AttributeValue duplicate = AttributeValue.fromS("{\"x\":null,\"x\":\"YWJj\"}");
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("entries", duplicate), BinarySlots.class));
        for (final String invalid : List.of("42", "true", "\"!\"", "{}", "[]")) {
            final AttributeValue value = AttributeValue.fromS("{\"x\":" + invalid + "}");
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("entries", value), BinarySlots.class));
        }
    }

    @Test
    public void storedBinarySequencesDistinguishArraysFromSingletonBase64Text() {
        final SdkBytes abc = SdkBytes.fromUtf8String("abc");
        final AttributeValue array = AttributeValue.fromS("  [ \"YWJj\", \"\", null ] ");
        final BinarySlots slots = DynamoDBExecutor.toEntity(Map.of("sequence", array, "set", array), BinarySlots.class);
        assertEquals(3, slots.sequence().size());
        assertEquals(abc, slots.sequence().getFirst());
        assertEquals(0, slots.sequence().get(1).asByteArray().length);
        assertNull(slots.sequence().getLast());
        assertEquals(Optional.of(abc), slots.set().getFirst());
        assertEquals(Optional.empty(), slots.set().getLast());
        assertEquals(List.of(), DynamoDBExecutor.toEntity(Map.of("sequence", AttributeValue.fromS("[]")), BinarySlots.class).sequence());

        for (final String text : List.of("YWJj", "[\"YWJj\"]")) {
            assertEquals(List.of(abc), DynamoDBExecutor.toEntity(Map.of("sequence", AttributeValue.fromS(text)), BinarySlots.class).sequence());
        }
        for (final String text : List.of("[42]", "[true]", "[\"YWJj\",\"!\"]")) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("sequence", AttributeValue.fromS(text)), BinarySlots.class));
        }
    }

    @Test
    public void nativeBytesSurviveListsSetsMapsAndNestedBeansWithoutChangingUntypedReads() {
        final SdkBytes bytes = SdkBytes.fromUtf8String("payload");
        final AttributeValue binary = AttributeValue.fromB(bytes);
        final AttributeValue map = AttributeValue.fromM(Map.of("held", binary, "available", binary));
        final BinarySlots slots = DynamoDBExecutor.toEntity(Map.of("sequence", AttributeValue.fromL(List.of(binary)), "set",
                AttributeValue.fromBs(List.of(bytes)), "entries", map, "nested", map, "children", AttributeValue.fromL(List.of(map)), "untyped", map),
                BinarySlots.class);

        assertSame(bytes, slots.sequence().getFirst());
        assertSame(bytes, slots.set().getFirst().orElseThrow());
        assertSame(bytes, slots.entries().get("held"));
        assertSame(bytes, slots.nested().held.value());
        assertSame(bytes, slots.children().getFirst().available.get());
        assertArrayEquals(bytes.asByteArray(), (byte[]) slots.untyped().get("held"));
    }

    @Test
    public void typedAttributeSequencesKeepScalarAndSetKindsAndArrayRowComponents() {
        final SdkBytes bytes = SdkBytes.fromUtf8String("hi");
        final AttributeValue number = AttributeValue.fromN("42");
        final AttributeValue text = AttributeValue.fromS("42");
        final AttributeValue binary = AttributeValue.fromB(bytes);
        for (final AttributeValue value : List.of(number, AttributeValue.fromSs(List.of("42")), AttributeValue.fromNs(List.of("42")),
                AttributeValue.fromBs(List.of(bytes)))) {
            final NativeSlots slots = DynamoDBExecutor.toEntity(Map.of("sequence", value), NativeSlots.class);
            assertEquals(List.of(value.hasSs() ? text : value.hasBs() ? binary : number), slots.sequence());
        }

        final QueryResponse page = QueryResponse.builder().items(List.of(Map.of("data", AttributeValue.fromL(List.of(number, text))))).build();
        final AttributeValue[][] result = DynamoDBExecutor.toList(page, AttributeValue[][].class).getFirst();
        assertSame(number, result[0][0]);
        assertSame(text, result[0][1]);

        final QueryResponse maps = QueryResponse.builder().items(List.of(Map.of("data", AttributeValue.fromM(Map.of("n", number))))).build();
        assertSame(number, DynamoDBExecutor.toList(maps, WrappedAttributes[].class).getFirst()[0].get("n").orElseThrow());

        final QueryResponse binaries = QueryResponse.builder().items(List.of(Map.of("data", AttributeValue.fromL(List.of(binary))))).build();
        assertSame(bytes, DynamoDBExecutor.toList(binaries, SdkBytes[][].class).getFirst()[0][0]);
        assertSame(bytes, DynamoDBExecutor.toEntity(Map.of("sequence", binary), BinarySlots.class).sequence().getFirst());

        final AttributeValue encoded = AttributeValue.fromSs(List.of(Base64.getEncoder().encodeToString(bytes.asByteArray())));
        assertEquals(List.of(bytes), DynamoDBExecutor.toEntity(Map.of("sequence", encoded), BinarySlots.class).sequence());
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("sequence", number), BinarySlots.class));
        assertThrows(IllegalArgumentException.class,
                () -> DynamoDBExecutor.toEntity(Map.of("sequence", AttributeValue.fromL(List.of(number))), BinarySlots.class));
    }

    // ---- Helpers & fixtures ----

    private static List<Object> ordinaryValues() {
        final Map<String, Object> equalNames = new IdentityHashMap<>();
        equalNames.put(new String("id"), 1);
        equalNames.put(new String("id"), 1);
        return Arrays.asList("a\"b\n", 1, 2L, 1.5, new BigDecimal("1.00"), true, null, 'c', Thread.State.NEW, new Date(5), Instant.EPOCH, LocalDate.EPOCH,
                new UUID(1, 2), new byte[] { 1, 2 }, new int[] { 3 }, new String[] { "x" }, Optional.of("s"), Optional.empty(), Optional.of(List.of("q", 1)),
                Holder.of(Map.of(1, Optional.of(2))), List.of(), Map.of(), Map.of(Thread.State.NEW, new Date(5)), new Leaf("n", new Date(5), Optional.of(1)),
                List.of(new Leaf("m", null, Optional.empty())), Pair.of(1, "p"), Map.entry("k", 2), Multiset.of("a", "a"), equalNames,
                ByteBuffer.wrap(new byte[] { 1, 2 }).position(1));
    }

    private static final class SinglePass extends AbstractCollection<Object> {
        private final List<Object> values;
        private boolean consumed;

        SinglePass(final List<Object> values) {
            this.values = values;
        }

        @Override
        public int size() {
            return values.size();
        }

        @Override
        public Iterator<Object> iterator() {
            if (consumed) {
                throw new AssertionError("Collection traversed twice");
            }
            consumed = true;
            return values.iterator();
        }
    }

    public record Attributes(Map<String, AttributeValue> map, Set<AttributeValue> set, Deque<AttributeValue> deque, List<List<AttributeValue>> nested,
            Map<String, List<AttributeValue>> lists, List<Optional<AttributeValue>> wrapped, List<Map<String, Holder<Nullable<AttributeValue>>>> rows,
            Map<Integer, AttributeValue[]> arrays, Optional<List<AttributeValue>> held) {
    }

    public record Binaries(List<SdkBytes> list, Set<SdkBytes> set, SdkBytes[] array, Map<String, SdkBytes> map, List<Optional<SdkBytes>> wrapped,
            Map<String, List<SdkBytes>> lists) {
    }

    public record Leaf(String name, Date when, Optional<Integer> count) {
    }

    public record MixedRow(Map<String, Object> data) {
    }

    public record NativeItem(AttributeValue payload, SdkBytes data, Optional<SdkBytes> wrapped, Optional<Optional<SdkBytes>> nested) {
    }

    public static class BinaryList extends ArrayList<SdkBytes> {
        private static final long serialVersionUID = 1L;
    }

    public static class BinaryFields {
        public Holder<SdkBytes> held;
        public Nullable<SdkBytes> available;
        public AttributeValue raw;
    }

    public static class Envelope {
        public BinaryFields fields;
    }

    public record NativeSlots(Optional<AttributeValue> wrapped, List<AttributeValue> sequence, Map<String, AttributeValue> entries, BinaryFields nested,
            AttributeValue[] array, List<Map<String, Holder<Nullable<AttributeValue>>>> deep) {
    }

    public static class WrappedAttributes extends LinkedHashMap<String, Optional<AttributeValue>> {
        private static final long serialVersionUID = 1L;
    }

    public record BinarySlots(List<SdkBytes> sequence, List<Optional<SdkBytes>> set, Map<String, SdkBytes> entries, BinaryFields nested,
            List<BinaryFields> children, Map<String, Object> untyped) {
    }

    public record AttributeRows(List<Map<String, AttributeValue>> rows, List<Optional<BinaryFields>> children) {
    }
}
