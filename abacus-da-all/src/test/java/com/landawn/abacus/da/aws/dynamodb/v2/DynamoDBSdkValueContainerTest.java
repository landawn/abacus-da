package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.AbstractCollection;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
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
import software.amazon.awssdk.services.dynamodb.model.ComparisonOperator;
import software.amazon.awssdk.services.dynamodb.model.Condition;

/** Containers of SDK values are stored as JSON text that the typed reads understand. */
class DynamoDBSdkValueContainerTest {
    private static final SdkBytes BYTES = SdkBytes.fromByteArray(new byte[] { 0, -1, 42 });

    @Test
    void byteListsCanBeReadIntoASingleSdkBuffer() {
        final var bytes = AttributeValue.fromL(List.of(AttributeValue.fromN("0"), AttributeValue.fromN("-1"), AttributeValue.fromN("42")));
        assertEquals(BYTES, DynamoDBExecutor.toValue(bytes, SdkBytes.class));
    }

    public record Attributes(Map<String, AttributeValue> map, Set<AttributeValue> set, Deque<AttributeValue> deque, List<List<AttributeValue>> nested,
            Map<String, List<AttributeValue>> lists, List<Optional<AttributeValue>> wrapped, List<Map<String, Holder<Nullable<AttributeValue>>>> rows,
            Map<Integer, AttributeValue[]> arrays, Optional<List<AttributeValue>> held) {
    }

    public record Binaries(List<SdkBytes> list, Set<SdkBytes> set, SdkBytes[] array, Map<String, SdkBytes> map, List<Optional<SdkBytes>> wrapped,
            Map<String, List<SdkBytes>> lists) {
    }

    @Test
    void everyAttributeKindRoundTripsInEveryContainerType() {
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
    void binaryValuesRoundTripInEveryContainerType() {
        final Binaries source = new Binaries(Arrays.asList(null, BYTES), Set.of(BYTES), new SdkBytes[] { BYTES }, Map.of("k", BYTES),
                List.of(Optional.of(BYTES), Optional.empty()), Map.of("k", List.of(BYTES)));
        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(source);
        final Binaries result = DynamoDBExecutor.toEntity(item, Binaries.class);

        // The wrapped values were stored as SdkBytes.toString(), from which nothing can be read.
        assertEquals("[\"AP8q\", null]", item.get("wrapped").s());
        assertEquals(source.list(), result.list());
        assertEquals(source.set(), result.set());
        assertArrayEquals(source.array(), result.array());
        assertEquals(source.map(), result.map());
        assertEquals(source.wrapped(), result.wrapped());
        assertEquals(source.lists(), result.lists());
    }

    @Test
    void containerTextStaysPlainJson() {
        assertEquals("{\"k\": {\"N\": \"1\"}}", DynamoDBExecutor.toAttributeValue(Map.of("k", AttributeValue.fromN("1"))).s());
        assertEquals("{\"k\": [1, 2]}", DynamoDBExecutor.toAttributeValue(Map.of("k", List.of(1, 2))).s());
        assertEquals("[[], {}, null]", DynamoDBExecutor.toAttributeValue(Arrays.asList(List.of(), Map.of(), null)).s());
        // Only the SDK values of a mixed container are replaced.
        assertEquals("[{\"SS\": [\"a\"]}, \"AP8q\", 0, \"x\"]",
                DynamoDBExecutor.toAttributeValue(List.of(AttributeValue.fromSs(List.of("a")), BYTES, new Date(0), "x")).s());
    }

    @Test
    void unreadableContainersAreRejected() {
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

    public record Leaf(String name, Date when, Optional<Integer> count) {
    }

    public record MixedRow(Map<String, Object> data) {
    }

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

    @Test
    void oneSdkValueAtAnyPositionLeavesOrdinaryValuesUnchanged() {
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

    @Test
    void mixedMapsReadBackAsOrdinaryJson() {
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

    /** The JSON form of a multiset is an object with its elements as the keys, from which no SDK value can be read. */
    @Test
    void multisetsOfSdkValuesAreRejected() {
        for (final Object value : List.of(BYTES, AttributeValue.fromN("1"))) {
            assertThrows(ParsingException.class, () -> DynamoDBExecutor.toAttributeValue(Multiset.of(value)));
            assertThrows(ParsingException.class, () -> DynamoDBExecutor.toAttributeValue(List.of(Multiset.of(value))));
        }
        assertEquals("{\"a\": 2}", DynamoDBExecutor.toAttributeValue(Multiset.of("a", "a")).s());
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

    @Test
    void mapKeysMustBeDistinctAfterEncodingSdkValues() {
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
    void ordinaryIdentityMapsKeepAllEntriesAndReadSharedValuesOnce() {
        final Map<String, Object> values = new IdentityHashMap<>();
        final SinglePass shared = new SinglePass(List.of(1, 2));
        values.put(new String("k"), shared);
        values.put(new String("k"), shared);
        assertEquals("{\"k\": [1, 2], \"k\": [1, 2]}", DynamoDBExecutor.toAttributeValue(values).s());
    }

    @Test
    void cyclicMapKeysAreRejectedBeforeHashing() {
        final List<Object> key = new ArrayList<>();
        final Map<Object, Object> values = new IdentityHashMap<>();
        values.put(key, AttributeValue.fromN("3"));
        key.add(key);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(values));
        key.set(0, Optional.of(values));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(values));
    }

    @Test
    void characterArraysKeepTheirOriginalStoredText() {
        final Character[] letters = { 'x', null, '\'', '\\' };
        final String text = N.typeOf(Character[].class).stringOf(letters);
        assertEquals(text, DynamoDBExecutor.toAttributeValue(letters).s());
        assertEquals(text, DynamoDBExecutor.toAttributeValue(Optional.of(letters)).s());
        assertEquals(N.toJson(List.of((Object) letters)), DynamoDBExecutor.toAttributeValue(List.of((Object) letters)).s());
    }

    @Test
    void malformedSdkMembersAreRejectedBeforeWriting() {
        for (final AttributeValue invalid : List.of(AttributeValue.fromN("NaN"), AttributeValue.fromNs(List.of("1", "x")),
                AttributeValue.fromNs(Arrays.asList("2", null)), AttributeValue.fromSs(Arrays.asList("a", null)),
                AttributeValue.fromBs(Arrays.asList(BYTES, null)), AttributeValue.fromL(Arrays.asList((AttributeValue) null)),
                AttributeValue.fromM(java.util.Collections.singletonMap(null, AttributeValue.fromS("a"))))) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(Map.of("data", List.of(Optional.of(invalid)))));
        }
    }

    @Test
    void ordinaryAndSdkCollectionsAreReadOnceEvenWhenShared() {
        assertEquals("[1, 2, 3]", DynamoDBExecutor.toAttributeValue(new SinglePass(List.of(1, 2, 3))).s());
        final SinglePass mixed = new SinglePass(List.of("x", BYTES, 3));
        final String expected = "[\"x\", \"AP8q\", 3]";
        assertEquals("[" + expected + ", {\"copy\": " + expected + "}]",
                DynamoDBExecutor.toAttributeValue(List.of(Optional.of(mixed), Map.of("copy", mixed))).s());
    }

    @Test
    void sharedPathsToACycleAreRejectedOnTheFirstTraversal() {
        final List<Object> root = new ArrayList<>();
        Object child = root;
        for (int i = 0; i < 20; i++) {
            child = new SinglePass(List.of(child, child));
        }
        root.add(child);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(root));
    }

    @Test
    void anSdkValueBeforeADeepBranchCannotBypassTheDepthLimit() {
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
    void deepAndWideCyclicContainersAreScannedInBoundedTime() {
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

    @Test
    void operandlessConditionsSendNoValueList() {
        for (final Map<String, Condition> filter : List.of(DynamoDBExecutor.Filters.isNull("a"), DynamoDBExecutor.Filters.notNull("a"),
                DynamoDBExecutor.Filters.builder().isNull("a").build(), DynamoDBExecutor.Filters.builder().notNull("a").build())) {
            assertFalse(filter.get("a").hasAttributeValueList());
        }
        // A null operand and an array operand are single values, not an empty or a spread operand list.
        assertEquals(List.of(AttributeValue.fromNul(true)), DynamoDBExecutor.Filters.eq("a", null).get("a").attributeValueList());
        final Condition array = DynamoDBExecutor.Filters.builder().ne("a", new Object[] { 1, 2 }).build().get("a");
        assertEquals(ComparisonOperator.NE, array.comparisonOperator());
        assertEquals(List.of(AttributeValue.fromS("[1, 2]")), array.attributeValueList());
    }
}
