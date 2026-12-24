package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;

import com.amazonaws.services.dynamodbv2.datamodeling.DynamoDBMapperConfig.PaginationLoadingStrategy;
import com.amazonaws.services.dynamodbv2.datamodeling.PaginatedList;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.google.common.collect.HashMultiset;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.Multiset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Pair;

class DynamoDBAttributeTraversalTest {
    public record Payload(Object data) {
    }

    @Test
    void mutableSdkListsAndMapsCannotReferToAnAncestor() {
        final var list = new AttributeValue();
        list.setL(List.of(list));
        final var map = new AttributeValue();
        map.setM(Map.of("child", map));
        final var indirect = new AttributeValue();
        indirect.setM(Map.of("children", new AttributeValue().withL(new AttributeValue("ok"), indirect)));
        for (final AttributeValue value : List.of(list, map, indirect)) {
            final Map<String, AttributeValue> item = Map.of("data", value);
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(item));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(item, Payload.class));
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toValue(value, List.class));
            // Unknown attributes are ignored without decoding their values.
            assertEquals(new Payload("safe"), DynamoDBExecutor.toEntity(Map.of("unknown", value, "data", new AttributeValue("safe")), Payload.class));
        }
    }

    @Test
    void siblingsCanReuseTheSameModelAndReceiveIndependentContainers() {
        final var leaf = new AttributeValue().withM(Map.of("name", new AttributeValue("value")));
        final var shared = new AttributeValue().withL(leaf, leaf);
        final var data = new AttributeValue().withM(Map.of("a", shared, "b", shared));
        final var item = Map.of("data", data);
        final var expectedList = List.of(Map.of("name", "value"), Map.of("name", "value"));
        final var expected = Map.of("a", expectedList, "b", expectedList);
        for (final Object result : List.of(DynamoDBExecutor.toMap(item).get("data"), DynamoDBExecutor.toEntity(item, Payload.class).data())) {
            assertEquals(expected, result);
            final Map<?, ?> fields = (Map<?, ?>) result;
            assertNotSame(fields.get("a"), fields.get("b"));
            final List<?> first = (List<?>) fields.get("a");
            assertNotSame(first.get(0), first.get(1));
        }
        assertEquals(2, shared.getL().size());
    }

    @Test
    void nestedMapDoesNotSilentlyMergeEqualNamesFromAnIdentityMap() {
        // The v1 model retains a supplied map as-is, even if it compares keys by identity.
        final Map<String, AttributeValue> names = new IdentityHashMap<>();
        names.put(new String("id"), new AttributeValue().withNULL(true));
        names.put(new String("id"), new AttributeValue().withN("42"));
        final var item = Map.of("data", new AttributeValue().withM(names));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(item)).getMessage().contains("id"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(item, Payload.class));
        assertEquals(2, names.size());
    }

    public record Containers(Map<String, AttributeValue> map, Set<AttributeValue> set, Deque<AttributeValue> deque, List<List<AttributeValue>> nested,
            Map<String, List<AttributeValue>> lists, List<Optional<AttributeValue>> wrapped, List<Map<String, AttributeValue>> rows,
            Map<Integer, AttributeValue[]> arrays) {
    }

    @Test
    void everyAttributeKindRoundTripsInEveryContainerType() {
        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 0, 1, 2, 3 }).position(1).limit(3);
        for (final AttributeValue value : List.of(new AttributeValue("text"), new AttributeValue().withN("1"), new AttributeValue().withBOOL(false),
                new AttributeValue().withNULL(true), new AttributeValue().withB(bytes), new AttributeValue().withBS(bytes),
                new AttributeValue().withSS("a", "b"), new AttributeValue().withNS("1", "2"), new AttributeValue().withL(new AttributeValue().withB(bytes)),
                new AttributeValue().withM(Map.of("x", new AttributeValue().withSS("a"))))) {
            final Map<Integer, AttributeValue[]> arrays = new LinkedHashMap<>(Map.of(7, new AttributeValue[] { value }));
            final Containers source = new Containers(Map.of("k", value), Set.of(value), new ArrayDeque<>(List.of(value)), List.of(List.of(), List.of(value)),
                    Map.of("k", List.of(value)), List.of(Optional.empty(), Optional.of(value)), List.of(Map.of("k", value)), arrays);
            final Containers result = DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(source), Containers.class);

            assertEquals(source.map(), result.map());
            assertEquals(source.set(), result.set());
            assertEquals(List.copyOf(source.deque()), List.copyOf(result.deque()));
            assertEquals(source.nested(), result.nested());
            assertEquals(source.lists(), result.lists());
            assertEquals(source.wrapped(), result.wrapped());
            assertEquals(source.rows(), result.rows());
            assertEquals(value, result.arrays().get(7)[0]);
        }
        assertEquals(1, bytes.position());
        assertEquals(3, bytes.limit());
    }

    @Test
    void containerTextStaysPlainJson() {
        assertEquals("{\"k\": {\"n\": \"1\"}}", DynamoDBExecutor.toAttributeValue(Map.of("k", new AttributeValue().withN("1"))).getS());
        assertEquals("{\"k\": [1, 2]}", DynamoDBExecutor.toAttributeValue(Map.of("k", List.of(1, 2))).getS());
        assertEquals("[[], {}, null]", DynamoDBExecutor.toAttributeValue(Arrays.asList(List.of(), Map.of(), null)).getS());
        assertEquals("[0]", DynamoDBExecutor.toAttributeValue(List.of(new Date(0))).getS());
        // Only the attributes of a mixed container are replaced.
        assertEquals("[{\"ss\": [\"a\"]}, 0, \"x\"]", DynamoDBExecutor.toAttributeValue(List.of(new AttributeValue().withSS("a"), new Date(0), "x")).getS());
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
            assertEquals(N.toJson(container), DynamoDBExecutor.toAttributeValue(container).getS());
        }

        final String listText = N.toJson(ordinary);
        final String mapText = N.toJson(fields);
        final String tagged = "{\"n\": \"1\"}";

        for (int i = 0; i <= ordinary.size(); i += ordinary.size() / 3) {
            final List<Object> mixed = new ArrayList<>(ordinary);
            mixed.add(i, Optional.of(new AttributeValue().withN("1")));
            assertEquals(
                    N.toJson(ordinary.subList(0, i)).replaceFirst("]$", i == 0 ? "" : ", ") + tagged + (i == ordinary.size() ? "]" : ", ")
                            + N.toJson(ordinary.subList(i, ordinary.size())).substring(1).replaceFirst("^]$", ""),
                    DynamoDBExecutor.toAttributeValue(mixed).getS());
        }

        fields.put("sdk", new AttributeValue().withN("1"));
        assertEquals(mapText.substring(0, mapText.length() - 1) + ", \"sdk\": " + tagged + "}", DynamoDBExecutor.toAttributeValue(fields).getS());
        assertEquals("[" + listText + ", " + tagged + "]", DynamoDBExecutor.toAttributeValue(List.of(ordinary, new AttributeValue().withN("1"))).getS());
    }

    @Test
    void mixedMapsReadBackAsOrdinaryJson() {
        final AttributeValue number = new AttributeValue().withN("1");
        final AttributeValue names = new AttributeValue().withSS("x");
        final Map<String, Object> data = new LinkedHashMap<>();
        data.put("id", "a");
        data.put("attribute", names);
        data.put("held", Optional.of(number));
        data.put("list", List.of(names));
        final Map<String, AttributeValue> item = DynamoDBExecutor.toItem(Map.of("data", data));

        assertEquals("{\"id\": \"a\", \"attribute\": {\"ss\": [\"x\"]}, \"held\": {\"n\": \"1\"}, \"list\": [{\"ss\": [\"x\"]}]}", item.get("data").getS());
        assertEquals(Map.of("id", "a", "attribute", Map.of("ss", List.of("x")), "held", Map.of("n", "1"), "list", List.of(Map.of("ss", List.of("x")))),
                DynamoDBExecutor.toEntity(item, MixedRow.class).data());
    }

    public record Counted(Multiset<AttributeValue> counts) {
    }

    /** The JSON form of a multiset is an object with its elements as the keys, not an array. */
    @Test
    void multisetsAreWrittenByTheirOwnType() {
        final Multiset<AttributeValue> counts = Multiset.of(new AttributeValue("a"), new AttributeValue("a"), new AttributeValue().withN("1"));
        counts.setCount(new AttributeValue("a"), Integer.MAX_VALUE);
        assertEquals(counts, DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(new Counted(counts)), Counted.class).counts());
        assertEquals("{{\"s\": \"a\"}: 2}",
                DynamoDBExecutor.toAttributeValue(HashMultiset.create(List.of(new AttributeValue("a"), new AttributeValue("a")))).getS());
    }

    @Test
    void iterationOnlyListsAreReadOnce() {
        final var iterators = new AtomicInteger();
        final Supplier<List<String>> rows = () -> new PaginatedList<>(null, String.class, null, PaginationLoadingStrategy.ITERATION_ONLY) {
            {
                allResults.addAll(List.of("a", "b"));
            }

            @Override
            protected boolean atEndOfResults() {
                return true;
            }

            @Override
            protected List<String> fetchNextPage() {
                return List.of();
            }

            @Override
            public Iterator<String> iterator() {
                iterators.incrementAndGet();
                return super.iterator();
            }
        };

        assertEquals("{\"rows\": [\"a\", \"b\"]}", DynamoDBExecutor.toAttributeValue(Map.of("rows", rows.get())).getS());
        assertEquals("[[\"a\", \"b\"], {\"n\": \"1\"}]", DynamoDBExecutor.toAttributeValue(List.of(rows.get(), new AttributeValue().withN("1"))).getS());
        assertEquals(2, iterators.get());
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
        final List<?> shared = List.of(new AttributeValue().withN("3"));
        values.put(1, shared);
        values.put("1", shared);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(values));
        values.put("1", null);
        // The earlier reference has already been converted when the map is visited.
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(List.of(shared, Optional.of(values))));
        final UUID uuid = new UUID(1, 2);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(Map.of(uuid, shared, uuid.toString(), shared)));
        assertEquals(DynamoDBExecutor.toAttributeValue(Map.of(uuid.toString(), shared)).getS(), DynamoDBExecutor.toAttributeValue(Map.of(uuid, shared)).getS());
    }

    @Test
    void ordinaryIdentityMapsKeepAllEntriesAndReadSharedValuesOnce() {
        final Map<String, Object> values = new IdentityHashMap<>();
        final SinglePass shared = new SinglePass(List.of(1, 2));
        values.put(new String("k"), shared);
        values.put(new String("k"), shared);
        assertEquals("{\"k\": [1, 2], \"k\": [1, 2]}", DynamoDBExecutor.toAttributeValue(values).getS());
    }

    @Test
    void cyclicMapKeysAreRejectedBeforeHashing() {
        final List<Object> key = new ArrayList<>();
        final Map<Object, Object> values = new IdentityHashMap<>();
        values.put(key, new AttributeValue().withN("3"));
        key.add(key);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(values));
        key.set(0, Optional.of(values));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(values));
    }

    @Test
    void characterArraysKeepTheirOriginalStoredText() {
        final Character[] letters = { 'x', null, '\'', '\\' };
        final String text = N.typeOf(Character[].class).stringOf(letters);
        assertEquals(text, DynamoDBExecutor.toAttributeValue(letters).getS());
        assertEquals(text, DynamoDBExecutor.toAttributeValue(Optional.of(letters)).getS());
        assertEquals(N.toJson(List.of((Object) letters)), DynamoDBExecutor.toAttributeValue(List.of((Object) letters)).getS());
    }

    @Test
    void malformedSdkMembersAreRejectedBeforeWriting() {
        for (final AttributeValue invalid : List.of(new AttributeValue().withN("NaN"), new AttributeValue().withNS("1", "x"),
                new AttributeValue().withNS(Arrays.asList("2", null)), new AttributeValue().withSS(Arrays.asList("a", null)),
                new AttributeValue().withBS(Arrays.asList(ByteBuffer.wrap(new byte[] { 1 }), null)),
                new AttributeValue().withL(Arrays.asList((AttributeValue) null)))) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(Map.of("data", List.of(Optional.of(invalid)))));
        }
    }

    @Test
    void ordinaryAndSdkCollectionsAreReadOnceEvenWhenShared() {
        assertEquals("[1, 2, 3]", DynamoDBExecutor.toAttributeValue(new SinglePass(List.of(1, 2, 3))).getS());
        final SinglePass mixed = new SinglePass(List.of("x", new AttributeValue().withN("1"), 3));
        final String expected = "[\"x\", {\"n\": \"1\"}, 3]";
        assertEquals("[" + expected + ", {\"copy\": " + expected + "}]",
                DynamoDBExecutor.toAttributeValue(List.of(Optional.of(mixed), Map.of("copy", mixed))).getS());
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
        AttributeValue nativeValue = new AttributeValue().withN("1");
        for (int i = 0; i < 5000; i++) {
            branch = List.of(branch);
            nativeValue = new AttributeValue().withL(nativeValue);
        }
        final List<Object> mixed = List.of(new AttributeValue().withN("1"), branch);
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

        List<Object> nested = List.of(new AttributeValue("a"));
        for (int i = 0; i < 100; i++) {
            nested = Arrays.asList(1, nested);
        }
        assertEquals("[1, ".repeat(100) + "[{\"s\": \"a\"}]" + "]".repeat(100), DynamoDBExecutor.toAttributeValue(nested).getS());
        for (int i = 0; i < 100_000; i++) {
            nested = Arrays.asList(1, nested);
        }
        final Object tooDeep = nested;
        assertThrows(ParsingException.class, () -> DynamoDBExecutor.toAttributeValue(tooDeep));
    }

    @Test
    void cyclicContainersFailInsteadOfOverflowingTheStack() {
        final Collection<Object> ordinary = new ArrayList<>();
        ordinary.add(ordinary);
        assertThrows(RuntimeException.class, () -> DynamoDBExecutor.toAttributeValue(ordinary));

        final Collection<Object> attributes = new ArrayList<>(List.of(new AttributeValue("a")));
        attributes.add(attributes);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(attributes));

        final Map<String, AttributeValue> names = new IdentityHashMap<>();
        names.put(new String("id"), new AttributeValue("a"));
        names.put(new String("id"), new AttributeValue("b"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(names));
        names.replaceAll((name, value) -> "a".equals(value.getS()) ? value : null);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(names));
    }
}
