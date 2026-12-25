/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.aws.dynamodb;

import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Box;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Built;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.BuiltBox;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.CollHolder;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.CollWrap;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Imm;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.LiveHolder;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.NullHolder;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Outer;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.Rec;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBMappingFixtures.RecWithBeanHelper;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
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
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.alibaba.fastjson2.annotation.JSONField;
import com.amazonaws.services.dynamodbv2.datamodeling.DynamoDBMapperConfig.PaginationLoadingStrategy;
import com.amazonaws.services.dynamodbv2.datamodeling.PaginatedList;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.google.common.collect.HashMultiset;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.Multiset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.Pair;
import com.landawn.abacus.util.u;

/**
 * SDK v1 attribute graph traversal (cycles, depth limits, shared nodes, mixed SDK containers),
 * immutable/read-only property skipping on dotted paths, deep copying dotted paths, raw wrapper
 * rows, and conflicting/trimmed format annotation resolution.
 */
public class DynamoDBMappingTraversalAndDottedPathTest {

    private static final byte[] BYTES = { 1, 2, 3 };
    private static final List<Class<?>> WRAPPERS = List.of(Optional.class, u.Optional.class, u.Nullable.class, Holder.class);

    // ---- Attribute graph traversal, cycles, depth limits, and SDK container encoding ----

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
        final Map<String, AttributeValue> names = new IdentityHashMap<>();
        names.put(new String("id"), new AttributeValue().withNULL(true));
        names.put(new String("id"), new AttributeValue().withN("42"));
        final var item = Map.of("data", new AttributeValue().withM(names));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(item)).getMessage().contains("id"));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(item, Payload.class));
        assertEquals(2, names.size());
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
    void containerTextStaysPlainJsonAndOneSdkValueLeavesOrdinaryValuesUnchanged() {
        assertEquals("{\"k\": {\"n\": \"1\"}}", DynamoDBExecutor.toAttributeValue(Map.of("k", new AttributeValue().withN("1"))).getS());
        assertEquals("{\"k\": [1, 2]}", DynamoDBExecutor.toAttributeValue(Map.of("k", List.of(1, 2))).getS());
        assertEquals("[[], {}, null]", DynamoDBExecutor.toAttributeValue(Arrays.asList(List.of(), Map.of(), null)).getS());
        assertEquals("[0]", DynamoDBExecutor.toAttributeValue(List.of(new Date(0))).getS());
        assertEquals("[{\"ss\": [\"a\"]}, 0, \"x\"]", DynamoDBExecutor.toAttributeValue(List.of(new AttributeValue().withSS("a"), new Date(0), "x")).getS());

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

    @Test
    void multisetsCharArraysSinglePassListsAndIterationOnlyListsPreserveSemantics() {
        final Multiset<AttributeValue> counts = Multiset.of(new AttributeValue("a"), new AttributeValue("a"), new AttributeValue().withN("1"));
        counts.setCount(new AttributeValue("a"), Integer.MAX_VALUE);
        assertEquals(counts, DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(new Counted(counts)), Counted.class).counts());
        assertEquals("{{\"s\": \"a\"}: 2}",
                DynamoDBExecutor.toAttributeValue(HashMultiset.create(List.of(new AttributeValue("a"), new AttributeValue("a")))).getS());

        final Character[] letters = { 'x', null, '\'', '\\' };
        final String text = N.typeOf(Character[].class).stringOf(letters);
        assertEquals(text, DynamoDBExecutor.toAttributeValue(letters).getS());
        assertEquals(text, DynamoDBExecutor.toAttributeValue(Optional.of(letters)).getS());
        assertEquals(N.toJson(List.of((Object) letters)), DynamoDBExecutor.toAttributeValue(List.of((Object) letters)).getS());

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

        assertEquals("[1, 2, 3]", DynamoDBExecutor.toAttributeValue(new SinglePass(List.of(1, 2, 3))).getS());
        final SinglePass mixed = new SinglePass(List.of("x", new AttributeValue().withN("1"), 3));
        final String expected = "[\"x\", {\"n\": \"1\"}, 3]";
        assertEquals("[" + expected + ", {\"copy\": " + expected + "}]",
                DynamoDBExecutor.toAttributeValue(List.of(Optional.of(mixed), Map.of("copy", mixed))).getS());

        final Map<String, Object> identity = new IdentityHashMap<>();
        final SinglePass shared = new SinglePass(List.of(1, 2));
        identity.put(new String("k"), shared);
        identity.put(new String("k"), shared);
        assertEquals("{\"k\": [1, 2], \"k\": [1, 2]}", DynamoDBExecutor.toAttributeValue(identity).getS());
    }

    @Test
    void mapKeyCollisionsMalformedMembersCyclesAndDepthLimitsAreRejected() {
        final Map<Object, Object> values = new LinkedHashMap<>();
        final List<?> shared = List.of(new AttributeValue().withN("3"));
        values.put(1, shared);
        values.put("1", shared);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(values));
        values.put("1", null);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(List.of(shared, Optional.of(values))));
        final UUID uuid = new UUID(1, 2);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(Map.of(uuid, shared, uuid.toString(), shared)));
        assertEquals(DynamoDBExecutor.toAttributeValue(Map.of(uuid.toString(), shared)).getS(), DynamoDBExecutor.toAttributeValue(Map.of(uuid, shared)).getS());

        final List<Object> key = new ArrayList<>();
        final Map<Object, Object> cyclicKeys = new IdentityHashMap<>();
        cyclicKeys.put(key, new AttributeValue().withN("3"));
        key.add(key);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(cyclicKeys));
        key.set(0, Optional.of(cyclicKeys));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(cyclicKeys));

        for (final AttributeValue invalid : List.of(new AttributeValue().withN("NaN"), new AttributeValue().withNS("1", "x"),
                new AttributeValue().withNS(Arrays.asList("2", null)), new AttributeValue().withSS(Arrays.asList("a", null)),
                new AttributeValue().withBS(Arrays.asList(ByteBuffer.wrap(new byte[] { 1 }), null)),
                new AttributeValue().withL(Arrays.asList((AttributeValue) null)))) {
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toItem(Map.of("data", List.of(Optional.of(invalid)))));
        }

        final List<Object> root = new ArrayList<>();
        Object child = root;
        for (int i = 0; i < 20; i++) {
            child = new SinglePass(List.of(child, child));
        }
        root.add(child);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toAttributeValue(root));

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

        final List<Object> wideCyclic = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            wideCyclic.add(Holder.of(wideCyclic));
        }
        assertTimeoutPreemptively(Duration.ofSeconds(20), () -> assertThrows(RuntimeException.class, () -> DynamoDBExecutor.toAttributeValue(wideCyclic)));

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

    // ---- Immutable bean non-component properties & raw wrapper rows ----

    @Test
    void immutableNonComponentPropertiesAreWrittenAndIgnoredUndecodedOnRead() {
        final Rec expected = new Rec("i", 3);
        final List<Executable> checks = new ArrayList<>();

        unconvertibleValues().forEach((kind, value) -> {
            checks.add(() -> assertEquals(expected, DynamoDBExecutor.toEntity(recItem(value), Rec.class), kind + " through toEntity"));
            checks.add(() -> assertEquals(List.of(expected), DynamoDBExecutor.toList(new QueryResult().withItems(List.of(recItem(value))), Rec.class),
                    kind + " through the row reader"));
            final AttributeValue nested = m(recItem(value));
            checks.add(() -> assertEquals(expected, DynamoDBExecutor.toEntity(Map.of("rec", nested), Box.class).getRec(), kind + " in M"));
            checks.add(() -> assertEquals(List.of(expected), DynamoDBExecutor.toEntity(Map.of("recs", new AttributeValue().withL(nested)), Box.class).getRecs(),
                    kind + " in L"));
            checks.add(() -> assertEquals(Map.of("k", expected), DynamoDBExecutor.toEntity(Map.of("recMap", m(Map.of("k", nested))), Box.class).getRecMap(),
                    kind + " in M of M"));
        });

        final Map<String, AttributeValue> writtenImm = DynamoDBExecutor.toItem(new Imm("i", 3));
        final Map<String, AttributeValue> staleImm = new LinkedHashMap<>(writtenImm);
        staleImm.put("when", s("not-a-date"));
        checks.add(() -> assertEquals(Set.of("id", "n", "when"), writtenImm.keySet()));
        checks.add(() -> assertEquals("2020-01-02", writtenImm.get("when").getS()));
        checks.add(() -> {
            final Imm read = DynamoDBExecutor.toEntity(staleImm, Imm.class);
            assertEquals("i", read.getId());
            assertEquals(3, read.getN());
        });
        checks.add(() -> assertEquals(3, DynamoDBExecutor.toEntity(Map.of("imm", m(staleImm)), Box.class).getImm().getN()));

        final Map<String, AttributeValue> builtItem = new LinkedHashMap<>();
        builtItem.put("when", m(Map.of("x", s("y"))));
        builtItem.put("id", s("i"));
        final Built built = DynamoDBExecutor.toEntity(builtItem, Built.class);
        checks.add(() -> assertEquals("i", built.getId()));
        checks.add(() -> assertEquals(LocalDate.of(2020, 1, 2), built.getWhen()));
        checks.add(() -> assertEquals(Map.of("id", s("i"), "when", s("2020-01-02")), DynamoDBExecutor.toItem(built)));

        final Map<String, AttributeValue> throughHelper = new LinkedHashMap<>();
        throughHelper.put("info.day", s("not-a-date"));
        throughHelper.put("id", s("i"));
        final Map<String, AttributeValue> toHelperOfExisting = new LinkedHashMap<>();
        toHelperOfExisting.put("rec", m(Map.of("id", s("i"), "n", n("3"))));
        toHelperOfExisting.put("rec.when", s("not-a-date"));

        checks.add(() -> assertEquals(new RecWithBeanHelper("i"), DynamoDBExecutor.toEntity(throughHelper, RecWithBeanHelper.class)));
        checks.add(() -> assertEquals(new Rec("i", 3), DynamoDBExecutor.toEntity(toHelperOfExisting, Box.class).getRec()));
        checks.add(() -> assertNull(DynamoDBExecutor.toEntity(Map.of("rec.when", s("not-a-date")), Box.class).getRec()));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toEntity(Map.of("rec.n", n("3")), Box.class)));
        checks.add(() -> assertEquals(LocalDate.of(2021, 3, 4),
                DynamoDBExecutor.toEntity(Map.of("info.day", s("2021-03-04")), LiveHolder.class).getInfo().getDay()));

        assertAll(checks);
    }

    @Test
    @SuppressWarnings("rawtypes")
    void rawWrapperRowsHoldScalarContainerAndNullAttributesAsNaturalValues() {
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> wrapper : WRAPPERS) {
            final String name = wrapper.getName();

            checks.add(() -> assertEquals("x", row(s("x"), wrapper), name));
            checks.add(() -> assertEquals("5", row(n("5"), wrapper), name));
            checks.add(() -> assertSame(Boolean.TRUE, row(new AttributeValue().withBOOL(true), wrapper), name));
            checks.add(() -> {
                final AttributeValue attribute = binary();
                final Object bytes = row(attribute, wrapper);
                assertSame(byte[].class, bytes.getClass(), name);
                assertArrayEquals(BYTES, (byte[]) bytes, name);
                assertEquals(0, attribute.getB().position(), name);
                assertEquals(3, attribute.getB().remaining(), name);
            });
            checks.add(() -> {
                final Object list = row(new AttributeValue().withL(s("x"), n("1"), new AttributeValue().withBOOL(false)), wrapper);
                assertSame(ArrayList.class, list.getClass(), name);
                assertEquals(List.of("x", "1", false), list, name);
            });
            checks.add(() -> {
                final Object map = row(m(Map.of("k", s("x"), "inner", m(Map.of("b", new AttributeValue().withBOOL(true))))), wrapper);
                assertSame(LinkedHashMap.class, map.getClass(), name);
                assertEquals(Map.of("k", "x", "inner", Map.of("b", true)), map, name);
            });
            checks.add(() -> {
                final Object strings = row(new AttributeValue().withSS("a", "b"), wrapper);
                assertSame(ArrayList.class, strings.getClass(), name);
                assertEquals(List.of("a", "b"), strings, name);
            });
            checks.add(() -> assertEquals(List.of("1", "2"), row(new AttributeValue().withNS("1", "2"), wrapper), name));
            checks.add(() -> assertEquals(List.of(ByteBuffer.wrap(new byte[] { 1 }), ByteBuffer.wrap(new byte[] { 2, 3 })),
                    row(new AttributeValue().withBS(ByteBuffer.wrap(new byte[] { 1 }), ByteBuffer.wrap(new byte[] { 2, 3 })), wrapper), name));
        }

        final AttributeValue nul = new AttributeValue().withNULL(true);
        checks.add(() -> assertEquals(Optional.empty(), DynamoDBExecutor.toValue(nul, Optional.class)));
        checks.add(() -> assertEquals(u.Optional.empty(), DynamoDBExecutor.toValue(nul, u.Optional.class)));
        checks.add(() -> assertFalse(DynamoDBExecutor.toValue(nul, u.Nullable.class).isPresent()));
        checks.add(() -> assertNull(DynamoDBExecutor.toValue(nul, Holder.class).value()));
        checks.add(
                () -> assertEquals(Optional.empty(), DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", nul))), Optional.class).get(0)));
        checks.add(() -> assertFalse(DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", nul))), u.Nullable.class).get(0).isPresent()));
        checks.add(() -> assertNull(DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", nul))), Holder.class).get(0).value()));

        assertAll(checks);
    }

    // ---- Dotted paths through null read-only properties and collection properties ----

    @Test
    void dottedAttributesThroughNullReadOnlyAndCollectionPropertiesSkipOrCreateElementsCorrectly() {
        final Map<String, AttributeValue> dotted = item("id", s("x"), "info.a", s("A"));
        final Map<String, AttributeValue> undecodable = item("id", s("x"), "info.n", s("not-a-number"));
        final Map<String, AttributeValue> roList = item("id", s("x"), "roListNull.a", s("A"));
        final Map<String, AttributeValue> roBox = item("id", s("x"), "roBoxNull.items.a", s("A"));
        final Map<String, AttributeValue> roBoxUndecodable = item("id", s("x"), "roBoxNull.items.n", s("not-a-number"));
        final Map<String, AttributeValue> inElement = item("id", s("x"), "mids", new AttributeValue().withL(m(item("s", s("first")))), "mids.roBox.items.a",
                s("A"));

        assertAll(() -> assertEquals("x", DynamoDBExecutor.toEntity(dotted, NullHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(undecodable, NullHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toList(new QueryResult().withItems(List.of(dotted)), NullHolder.class).get(0).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("child", m(dotted)), Outer.class).getChild().getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("id", s("x"), "info", m(item("a", s("A")))), NullHolder.class).getId()),
                () -> assertNull(DynamoDBExecutor.toEntity(item("child.info.a", s("A")), Outer.class).getChild()),
                () -> assertNull(DynamoDBExecutor.toEntity(item("child.info.n", s("invalid")), Outer.class).getChild()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("child.id", s("x"), "child.info.a", s("A")), Outer.class).getChild().getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(roList, CollHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(roBox, CollHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(roBoxUndecodable, CollHolder.class).getId()),
                () -> assertEquals("first", DynamoDBExecutor.toEntity(inElement, CollHolder.class).getMids().get(0).getS()),
                () -> assertEquals("x", DynamoDBExecutor.toList(new QueryResult().withItems(List.of(roBox)), CollHolder.class).get(0).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("h", m(roList)), CollWrap.class).getH().getId()));

        final CollHolder noEmptyOwner = DynamoDBExecutor.toEntity(item("id", s("x"), "m2.roBox.items.a", s("A")), CollHolder.class);
        assertEquals("x", noEmptyOwner.getId());
        assertNull(noEmptyOwner.getM2());

        final AttributeValue mids = new AttributeValue().withL(m(item("s", s("first"))));
        final CollWrap nestedColl = DynamoDBExecutor.toEntity(item("h", m(item("id", s("x"), "mids", mids)), "h.mids.roBox.items.n", s("not-a-number")),
                CollWrap.class);
        assertEquals("x", nestedColl.getH().getId());
        assertEquals("first", nestedColl.getH().getMids().getFirst().getS());
        assertNull(nestedColl.getH().getMids().getFirst().getRoBox());

        final CollHolder createdInEmptyList = DynamoDBExecutor.toEntity(item("mids", new AttributeValue().withL(List.of()), "mids.s", s("first")),
                CollHolder.class);
        assertEquals(1, createdInEmptyList.getMids().size());
        assertEquals("first", createdInEmptyList.getMids().getFirst().getS());

        final CollHolder writtenFirst = DynamoDBExecutor.toEntity(item("box.items.a", s("A"), "box.items.n", n("7")), CollHolder.class);
        assertEquals(1, writtenFirst.getBox().getItems().size());
        assertEquals("A", writtenFirst.getBox().getItems().get(0).getA());
        assertEquals(7, writtenFirst.getBox().getItems().get(0).getN());

        final BuiltBox builtDeep = DynamoDBExecutor.toEntity(item("id", s("x"), "box.items.a", s("A"), "box.items.n", n("7")), BuiltBox.class);
        assertEquals("x", builtDeep.getId());
        assertEquals("A", builtDeep.getBox().getItems().get(0).getA());
        assertEquals(7, builtDeep.getBox().getItems().get(0).getN());

        final BuiltBox builtDirect = DynamoDBExecutor.toEntity(item("id", s("x"), "items.a", s("A"), "items.n", n("7")), BuiltBox.class);
        assertEquals(1, builtDirect.getItems().size());
        assertEquals("A", builtDirect.getItems().getFirst().getA());
        assertEquals(7, builtDirect.getItems().getFirst().getN());

        final CollHolder skippedFirst = DynamoDBExecutor.toEntity(item("id", s("x"), "mids.roBox.items.n", s("invalid")), CollHolder.class);
        assertEquals("x", skippedFirst.getId());
        assertNull(skippedFirst.getMids());

        final CollHolder withSibling = DynamoDBExecutor.toEntity(item("mids.s", s("first"), "mids.roBox.items.a", s("A")), CollHolder.class);
        assertEquals("first", withSibling.getMids().getFirst().getS());
    }

    // ---- Deep 67-segment dotted paths, trimmed format detection, and conflicting type annotations ----

    @Test
    void deepDottedPathsAndFormatAnnotationsWorkWithoutWrapAroundOrExtraSets() {
        final Map<String, AttributeValue> nestedBeanAttr = new LinkedHashMap<>();
        nestedBeanAttr.put("id", s("nested-1"));
        nestedBeanAttr.put("fastjsonDate", s("2026/05/19"));
        nestedBeanAttr.put("jacksonDate", s("2026/05/20"));
        nestedBeanAttr.put("formattedAmount", s("1,234.50"));
        nestedBeanAttr.put("genericNumber", n("42.5"));
        nestedBeanAttr.put("nestedFlags", new AttributeValue().withL(new AttributeValue().withBOOL(true), new AttributeValue().withNULL(true)));
        nestedBeanAttr.put("readOnlyCount", s("not-an-int"));

        final StringBuilder deepKey = new StringBuilder("root");
        for (int i = 0; i < 65; i++) {
            deepKey.append(".next");
        }
        deepKey.append(".leaf");

        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", s("1"));
        item.put("nestedItems", new AttributeValue().withL(m(nestedBeanAttr)));
        item.put("typedCount", s("9876543210"));
        item.put("readOnlyCount", new AttributeValue());
        item.put("unmatched.deep.path", new AttributeValue());
        item.put(deepKey.toString(), s("deepLeaf"));

        final EnvelopeBean envelope = DynamoDBExecutor.toEntity(item, EnvelopeBean.class);
        assertEquals(9876543210L, envelope.getTypedCount());
        assertNull(envelope.getReadOnlyCount());

        final FormatAndReadOnlyBean bean = envelope.getNestedItems().get(0);
        assertEquals(LocalDate.of(2026, 5, 19), bean.getFastjsonDate());
        assertEquals(LocalDate.of(2026, 5, 20), bean.getJacksonDate());
        assertEquals(1234.50d, bean.getFormattedAmount());
        assertEquals(42.5d, bean.getGenericNumber().doubleValue());
        assertEquals(List.of(u.Optional.of(true), u.Optional.empty()), bean.getNestedFlags());
        assertNull(bean.getReadOnlyCount());

        DeepNode cursor = envelope.getRoot();
        for (int i = 0; i < 65; i++) {
            assertNotNull(cursor);
            cursor = cursor.getNext();
        }
        assertNotNull(cursor);
        assertEquals("deepLeaf", cursor.getLeaf());

        final Map<String, Object> rawMap = new LinkedHashMap<>();
        rawMap.put("first_name", "Ada");
        assertTrue(DynamoDBExecutor.toItem(rawMap, NamingPolicy.NO_CHANGE).containsKey("first_name"));
        assertTrue(DynamoDBExecutor.toUpdateItem(rawMap, NamingPolicy.NO_CHANGE).containsKey("first_name"));

        final Map<String, AttributeValue> copyingItem = new LinkedHashMap<>();
        copyingItem.put("id", s("1"));
        copyingItem.put(deepKey.toString(), s("deepLeaf"));
        CountingNode.NEXT_SETS.set(0);
        final CopyingRootEnvelope copyingEnvelope = DynamoDBExecutor.toEntity(copyingItem, CopyingRootEnvelope.class);
        assertEquals(65, CountingNode.NEXT_SETS.get());
        CountingNode copyingCursor = copyingEnvelope.getRoot();
        for (int i = 0; i < 65; i++) {
            assertNotNull(copyingCursor);
            copyingCursor = copyingCursor.getNext();
        }
        assertNotNull(copyingCursor);
        assertEquals("deepLeaf", copyingCursor.getLeaf());
    }

    @Test
    void nestedNumberFormatDetectionHonorsTrimAndOptionalDateAnnotations() {
        assertEquals(42, readNestedTrimmedFormatBean("controlCharFormatNumber", s("42")).getControlCharFormatNumber());
        assertEquals(42, readNestedTrimmedFormatBean("controlCharFormatNumber", n("42")).getControlCharFormatNumber());
        assertEquals(42, N.fromJson("{\"controlCharFormatNumber\":42}", TrimmedFormatNumberBean.class).getControlCharFormatNumber());

        assertThrows(ParsingException.class, () -> readNestedTrimmedFormatBean("emSpaceFormatNumber", s("42")));
        assertThrows(ParsingException.class, () -> readNestedTrimmedFormatBean("emSpaceFormatNumber", n("42")));
        assertThrows(ParsingException.class, () -> N.fromJson("{\"emSpaceFormatNumber\":42}", TrimmedFormatNumberBean.class));

        for (final String attrName : List.of("jacksonDateFormatNumber", "fastjsonDateFormatNumber")) {
            assertThrows(UnsupportedOperationException.class, () -> readNestedTrimmedFormatBean(attrName, s("2026")), attrName);
            assertThrows(UnsupportedOperationException.class, () -> readNestedTrimmedFormatBean(attrName, n("2026")), attrName);
            assertThrows(UnsupportedOperationException.class, () -> N.fromJson("{\"" + attrName + "\":2026}", TrimmedFormatNumberBean.class), attrName);
        }
    }

    @Test
    void conflictingTypeAnnotationsTargetJsonXmlFieldType() {
        final Map<String, AttributeValue> item = new HashMap<>();
        item.put("count", n("5"));
        assertEquals(Long.valueOf(5L), DynamoDBExecutor.toEntity(item, ConflictingTypeBean.class).getCount());

        item.put("count", s("7"));
        assertEquals(Long.valueOf(7L), DynamoDBExecutor.toEntity(item, ConflictingTypeBean.class).getCount());

        final Map<String, AttributeValue> child = new HashMap<>();
        child.put("count", n("9"));
        child.put("flag", new AttributeValue().withBOOL(true));
        item.put("children", new AttributeValue().withL(m(child)));

        final ConflictingTypeBean nested = DynamoDBExecutor.toEntity(item, ConflictingTypeBean.class).getChildren().get(0);
        assertEquals(Long.valueOf(9L), nested.getCount());
        assertEquals(Boolean.TRUE, nested.getFlag());
    }

    // ---- Helpers & fixtures ----

    private static AttributeValue s(final String value) {
        return new AttributeValue().withS(value);
    }

    private static AttributeValue n(final String value) {
        return new AttributeValue().withN(value);
    }

    private static AttributeValue m(final Map<String, AttributeValue> value) {
        return new AttributeValue().withM(value);
    }

    private static AttributeValue binary() {
        return new AttributeValue().withB(ByteBuffer.wrap(BYTES.clone()));
    }

    private static Map<String, AttributeValue> item(final Object... namesAndValues) {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            item.put((String) namesAndValues[i], (AttributeValue) namesAndValues[i + 1]);
        }
        return item;
    }

    private static Map<String, AttributeValue> unconvertibleValues() {
        final Map<String, AttributeValue> values = new LinkedHashMap<>();
        values.put("S", s("not-a-date"));
        values.put("N", n("12.5e3"));
        values.put("BOOL", new AttributeValue().withBOOL(true));
        values.put("B", binary());
        values.put("L", new AttributeValue().withL(s("x")));
        values.put("M", m(Map.of("x", s("y"))));
        values.put("SS", new AttributeValue().withSS("a", "b"));
        return values;
    }

    private static Map<String, AttributeValue> recItem(final AttributeValue when) {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", s("i"));
        item.put("when", when);
        item.put("n", n("3"));
        item.put("label", s("stored-label"));
        return item;
    }

    @SuppressWarnings("rawtypes")
    private static Object content(final Object wrapper) {
        if (wrapper instanceof final Optional optional) {
            return optional.orElse(null);
        } else if (wrapper instanceof final u.Optional optional) {
            return optional.orElseNull();
        } else if (wrapper instanceof final u.Nullable nullable) {
            assertTrue(nullable.isPresent(), "a Nullable row of a non-NULL attribute is present");
            return nullable.orElseNull();
        }
        return ((Holder) wrapper).value();
    }

    private static Object row(final AttributeValue value, final Class<?> rowClass) {
        final Object viaList = DynamoDBExecutor.toList(new QueryResult().withItems(List.of(Map.of("v", value))), rowClass).get(0);
        final Object viaValue = DynamoDBExecutor.toValue(value, rowClass);
        assertSame(rowClass, viaList.getClass());
        assertSame(rowClass, viaValue.getClass());
        assertTrue(Objects.deepEquals(content(viaList), content(viaValue)), "toList vs toValue for " + rowClass.getName());
        return content(viaList);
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

    private static TrimmedFormatNumberBean readNestedTrimmedFormatBean(final String attrName, final AttributeValue attrValue) {
        final Map<String, AttributeValue> nested = new LinkedHashMap<>();
        nested.put(attrName, attrValue);
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", s("1"));
        item.put("items", new AttributeValue().withL(m(nested)));
        return DynamoDBExecutor.toEntity(item, TrimmedFormatEnvelope.class).getItems().get(0);
    }

    public record Payload(Object data) {
    }

    public record Containers(Map<String, AttributeValue> map, Set<AttributeValue> set, Deque<AttributeValue> deque, List<List<AttributeValue>> nested,
            Map<String, List<AttributeValue>> lists, List<Optional<AttributeValue>> wrapped, List<Map<String, AttributeValue>> rows,
            Map<Integer, AttributeValue[]> arrays) {
    }

    public record Leaf(String name, Date when, Optional<Integer> count) {
    }

    public record MixedRow(Map<String, Object> data) {
    }

    public record Counted(Multiset<AttributeValue> counts) {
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

    public static class FormatAndReadOnlyBean {
        @Id
        private String id;
        @JSONField(format = "yyyy/MM/dd")
        private LocalDate fastjsonDate;
        @JsonFormat(pattern = "yyyy/MM/dd")
        private LocalDate jacksonDate;
        @JsonXmlField(numberFormat = "#,##0.00")
        private Double formattedAmount;
        private Number genericNumber;
        private List<u.Optional<Boolean>> nestedFlags;
        private Map<String, Object> root;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public LocalDate getFastjsonDate() {
            return fastjsonDate;
        }

        public void setFastjsonDate(final LocalDate fastjsonDate) {
            this.fastjsonDate = fastjsonDate;
        }

        public LocalDate getJacksonDate() {
            return jacksonDate;
        }

        public void setJacksonDate(final LocalDate jacksonDate) {
            this.jacksonDate = jacksonDate;
        }

        public Double getFormattedAmount() {
            return formattedAmount;
        }

        public void setFormattedAmount(final Double formattedAmount) {
            this.formattedAmount = formattedAmount;
        }

        public Number getGenericNumber() {
            return genericNumber;
        }

        public void setGenericNumber(final Number genericNumber) {
            this.genericNumber = genericNumber;
        }

        public List<u.Optional<Boolean>> getNestedFlags() {
            return nestedFlags;
        }

        public void setNestedFlags(final List<u.Optional<Boolean>> nestedFlags) {
            this.nestedFlags = nestedFlags;
        }

        public Integer getReadOnlyCount() {
            return null;
        }

        public Map<String, Object> getRoot() {
            return root;
        }

        public void setRoot(final Map<String, Object> root) {
            this.root = root;
        }
    }

    public static class DeepNode {
        private DeepNode next;
        private String leaf;

        public DeepNode() {
        }

        public DeepNode(final DeepNode copy) {
            this.next = copy.next;
            this.leaf = copy.leaf;
        }

        public DeepNode getNext() {
            return next == null ? null : new DeepNode(next);
        }

        public void setNext(final DeepNode next) {
            this.next = next == null ? null : new DeepNode(next);
        }

        public String getLeaf() {
            return leaf;
        }

        public void setLeaf(final String leaf) {
            this.leaf = leaf;
        }
    }

    public static class EnvelopeBean {
        @Id
        private String id;
        private List<FormatAndReadOnlyBean> nestedItems;
        @JsonXmlField(type = "java.lang.Long")
        private Object typedCount;
        private DeepNode root;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<FormatAndReadOnlyBean> getNestedItems() {
            return nestedItems;
        }

        public void setNestedItems(final List<FormatAndReadOnlyBean> nestedItems) {
            this.nestedItems = nestedItems;
        }

        public Object getTypedCount() {
            return typedCount;
        }

        public void setTypedCount(final Object typedCount) {
            this.typedCount = typedCount;
        }

        public Integer getReadOnlyCount() {
            return null;
        }

        public DeepNode getRoot() {
            return root == null ? null : new DeepNode(root);
        }

        public void setRoot(final DeepNode root) {
            this.root = root == null ? null : new DeepNode(root);
        }
    }

    public static class TrimmedFormatNumberBean {
        @JsonXmlField(numberFormat = "\u0001")
        private Number controlCharFormatNumber;
        @JsonXmlField(numberFormat = "\u2003")
        private Number emSpaceFormatNumber;
        @JsonFormat(pattern = "yyyy")
        private Number jacksonDateFormatNumber;
        @JSONField(format = "yyyy")
        private Number fastjsonDateFormatNumber;

        public Number getControlCharFormatNumber() {
            return controlCharFormatNumber;
        }

        public void setControlCharFormatNumber(final Number controlCharFormatNumber) {
            this.controlCharFormatNumber = controlCharFormatNumber;
        }

        public Number getEmSpaceFormatNumber() {
            return emSpaceFormatNumber;
        }

        public void setEmSpaceFormatNumber(final Number emSpaceFormatNumber) {
            this.emSpaceFormatNumber = emSpaceFormatNumber;
        }

        public Number getJacksonDateFormatNumber() {
            return jacksonDateFormatNumber;
        }

        public void setJacksonDateFormatNumber(final Number jacksonDateFormatNumber) {
            this.jacksonDateFormatNumber = jacksonDateFormatNumber;
        }

        public Number getFastjsonDateFormatNumber() {
            return fastjsonDateFormatNumber;
        }

        public void setFastjsonDateFormatNumber(final Number fastjsonDateFormatNumber) {
            this.fastjsonDateFormatNumber = fastjsonDateFormatNumber;
        }
    }

    public static class TrimmedFormatEnvelope {
        private String id;
        private List<TrimmedFormatNumberBean> items;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<TrimmedFormatNumberBean> getItems() {
            return items;
        }

        public void setItems(final List<TrimmedFormatNumberBean> items) {
            this.items = items;
        }
    }

    public static class CountingNode {
        static final AtomicInteger NEXT_SETS = new AtomicInteger();
        private CountingNode nextNode;
        private String leaf;

        public CountingNode() {
        }

        CountingNode(final CountingNode copy) {
            this.nextNode = copy.nextNode;
            this.leaf = copy.leaf;
        }

        public CountingNode getNext() {
            return nextNode;
        }

        public void setNext(final CountingNode next) {
            NEXT_SETS.incrementAndGet();
            this.nextNode = next;
        }

        public String getLeaf() {
            return leaf;
        }

        public void setLeaf(final String leaf) {
            this.leaf = leaf;
        }
    }

    public static class CopyingRootEnvelope {
        @Id
        private String id;
        private CountingNode rootNode;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public CountingNode getRoot() {
            return rootNode == null ? null : new CountingNode(rootNode);
        }

        public void setRoot(final CountingNode root) {
            this.rootNode = root;
        }
    }

    public static class ConflictingTypeBean {
        @com.landawn.abacus.annotation.Type(value = "Integer", scope = com.landawn.abacus.annotation.Type.Scope.ALL)
        @JsonXmlField(type = "Long")
        private Object count;
        @com.landawn.abacus.annotation.Type(value = "Boolean", scope = com.landawn.abacus.annotation.Type.Scope.ALL)
        @JsonXmlField(type = "Object")
        private Object flag;
        private List<ConflictingTypeBean> children;

        public Object getCount() {
            return count;
        }

        public void setCount(final Object count) {
            this.count = count;
        }

        public Object getFlag() {
            return flag;
        }

        public void setFlag(final Object flag) {
            this.flag = flag;
        }

        public List<ConflictingTypeBean> getChildren() {
            return children;
        }

        public void setChildren(final List<ConflictingTypeBean> children) {
            this.children = children;
        }
    }
}
