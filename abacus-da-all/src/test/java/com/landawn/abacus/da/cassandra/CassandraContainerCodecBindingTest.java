/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.ADDR;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.NAMED;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.SINGLE_NAMED;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.addr;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.definitions;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.fieldMap;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.TupleType;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.MappingCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.metadata.token.Murmur3Token;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.AddrMapCodec;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;

/**
 * Unit tests for driver 4 container, array, vector, and UDT field-map parameter binding,
 * including registered container codec selection, registration-order independence,
 * cross-kind container validation, and error diagnostics.
 */
public class CassandraContainerCodecBindingTest {

    private static final DataType LIST_INT = DataTypes.listOf(DataTypes.INT);
    private static final DataType LIST_TEXT = DataTypes.listOf(DataTypes.TEXT);
    private static final DataType SET_TEXT = DataTypes.setOf(DataTypes.TEXT);
    private static final TupleType INT_TEXT = DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT);
    private static final byte[] AB = { 0x41, 0x42 };

    private static final UserDefinedType OUTER_HOME = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer_home"))
            .withField(CqlIdentifier.fromInternal("home"), ADDR)
            .withField(CqlIdentifier.fromInternal("items"), DataTypes.listOf(ADDR, true))
            .withField(CqlIdentifier.fromInternal("tag"), DataTypes.TEXT)
            .build();

    private static final UserDefinedType TOP_HOME = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("top_home"))
            .withField(CqlIdentifier.fromInternal("o"), OUTER_HOME)
            .build();

    private static final UserDefinedType OUTER_INN = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer_inn"))
            .withField(CqlIdentifier.fromInternal("name"), DataTypes.TEXT)
            .withField(CqlIdentifier.fromInternal("inn"), ADDR)
            .withField(CqlIdentifier.fromInternal("items"), DataTypes.listOf(ADDR, true))
            .build();

    private static final UserDefinedType TOP_INN = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("top_inn"))
            .withField(CqlIdentifier.fromInternal("x"), OUTER_INN)
            .build();

    private static final UserDefinedType DAY = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("day"))
            .withField(CqlIdentifier.fromInternal("d"), DataTypes.DATE)
            .withField(CqlIdentifier.fromInternal("b"), DataTypes.BLOB)
            .build();

    private static final UserDefinedType WRAP = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("wrap"))
            .withField(CqlIdentifier.fromInternal("w"), DAY)
            .withField(CqlIdentifier.fromInternal("keys"), DataTypes.mapOf(ADDR, DataTypes.INT, true))
            .build();

    private static final UserDefinedType VEC = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("vec"))
            .withField(CqlIdentifier.fromInternal("v"), DataTypes.vectorOf(DataTypes.FLOAT, 3))
            .withField(CqlIdentifier.fromInternal("lv"), DataTypes.listOf(DataTypes.vectorOf(DataTypes.FLOAT, 3)))
            .withField(CqlIdentifier.fromInternal("mv"), DataTypes.mapOf(DataTypes.TEXT, DataTypes.vectorOf(DataTypes.FLOAT, 3)))
            .build();

    private static final UserDefinedType INT_VEC = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("ivec"))
            .withField(CqlIdentifier.fromInternal("vi"), DataTypes.vectorOf(DataTypes.INT, 2))
            .withField(CqlIdentifier.fromInternal("lvi"), DataTypes.listOf(DataTypes.vectorOf(DataTypes.INT, 2)))
            .build();

    private static final UserDefinedType INT_VEC_HOLDER = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("ivech"))
            .withField(CqlIdentifier.fromInternal("w"), INT_VEC)
            .build();

    private static final UserDefinedType DATE_VEC = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("dvec"))
            .withField(CqlIdentifier.fromInternal("d"), DataTypes.vectorOf(DataTypes.DATE, 1))
            .build();

    // ---- Typed parameter arrays and unmodified collection element types ----

    @Test
    public void typedParameterArraysAreConvertedIntoObjectArrayCopy() {
        final String query = "UPDATE t SET a = ?, b = ? WHERE k = 1";

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "a", "b" }, DataTypes.BIGINT, DataTypes.TIMESTAMP)) {
            final Integer[] integers = { 1, 2 };
            assertArrayEquals(new Object[] { 1L, Instant.ofEpochMilli(2) }, fixture.bind(query, (Object[]) integers));
            assertArrayEquals(new Integer[] { 1, 2 }, integers);

            final String[] strings = { "1", "2020-01-01T00:00:00Z" };
            final Object[] expected = { 1L, Instant.parse("2020-01-01T00:00:00Z") };
            assertArrayEquals(expected, fixture.bind(query, (Object[]) strings));
            assertArrayEquals(expected, fixture.bind(query, new Object[] { strings }));
            assertArrayEquals(new String[] { "1", "2020-01-01T00:00:00Z" }, strings);

            assertArrayEquals(expected, fixture.bind(query, "1", "2020-01-01T00:00:00Z"));
            assertArrayEquals(expected, fixture.bind(query, List.of("1", "2020-01-01T00:00:00Z")));
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "nums" }, LIST_INT)) {
            final Object[] bound = fixture.bind("UPDATE t SET nums = ?", (Object) new Integer[] { 1 });
            assertEquals(List.of(1), bound[0]);
        }
    }

    @Test
    public void listOfAnotherElementTypeIsBoundUnchanged() {
        final List<Long> longs = List.of(1L, 2L);

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "nums", "id" }, LIST_INT, DataTypes.INT)) {
            assertSame(longs, fixture.bind("UPDATE t SET nums = ? WHERE id = ?", longs, 1)[0]);
        }

        assertThrows(CodecNotFoundException.class, () -> CodecRegistry.DEFAULT.codecFor(LIST_INT, longs));
    }

    // ---- Registered container & array codec selection ----

    @Test
    public void singleMarkerMapOfMapColumnIsValueWhenRegisteredCodecAcceptsIt() {
        final DataType mapType = DataTypes.mapOf(DataTypes.TEXT, DataTypes.TIMESTAMP);

        try (Fixture fixture = new Fixture(timestampMillisRegistry(), false, new String[] { "ts" }, mapType)) {
            assertEquals(Map.of("ts", 1000L), fixture.bind("UPDATE t SET ts = ? WHERE id = 1", Map.of("ts", 1000L))[0]);
            assertEquals(Map.of("x", 1000L), fixture.bind("UPDATE t SET ts = ? WHERE id = 1", Map.of("x", 1000L))[0]);
            assertEquals(Map.of("a", 1000L), fixture.bind("UPDATE t SET ts = ? WHERE id = 1", Map.of("ts", Map.of("a", 1000L)))[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "ts" }, mapType)) {
            assertEquals(1000L, fixture.bind("UPDATE t SET ts = ? WHERE id = 1", Map.of("ts", 1000L))[0]);
            assertEquals(Map.of("ts", Instant.EPOCH), fixture.bind("UPDATE t SET ts = ? WHERE id = 1", Map.of("ts", Instant.EPOCH))[0]);
        }
    }

    @Test
    public void singleMarkerMapOfOtherColumnWithRegisteredMapCodec() {
        try (Fixture fixture = new Fixture(containerTextRegistry(), false, new String[] { "name" }, DataTypes.TEXT)) {
            assertEquals("x", fixture.bind("SELECT * FROM t WHERE name = ?", Map.of("name", "x"))[0]);
            assertEquals(Map.of("k", "v"), fixture.bind("SELECT * FROM t WHERE name = ?", Map.of("k", "v"))[0]);
            assertEquals("x", fixture.bind("SELECT * FROM t WHERE name = :name", Map.of("name", "x"))[0]);
            assertEquals(Map.of("k", "v"), fixture.bind("SELECT * FROM t WHERE name = :name", Map.of("k", "v"))[0]);
            assertEquals(Map.of("k", "v"), fixture.bind("SELECT * FROM t WHERE name = ?", Optional.of(Map.of("k", "v")))[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "name" }, DataTypes.TEXT)) {
            assertEquals("x", fixture.bind("SELECT * FROM t WHERE name = ?", Map.of("name", "x"))[0]);
            assertThrows(IllegalArgumentException.class, () -> fixture.bind("SELECT * FROM t WHERE name = ?", Map.of("k", "v")));
        }
    }

    @Test
    public void registeredCodecTakesPrecedenceForContainerBindValues() {
        final String query = "UPDATE t SET data = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(containerTextRegistry(), false, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            assertEquals(Map.of("k", "v"), fixture.bind(query, Map.of("k", "v"), 1)[0]);
            assertEquals(List.of("k"), fixture.bind(query, List.of("k"), 1)[0]);
            assertEquals(Map.of("k", "v"), fixture.bind(query, Optional.of(Map.of("k", "v")), 1)[0]);
            assertEquals(Map.of("k", "v"), fixture.bind(query, (Object) new Object[] { Map.of("k", "v"), 1 })[0]);
            assertEquals(Map.of("k", "v"), fixture.bind(query, Map.of("data", Map.of("k", "v"), "id", 1))[0]);
            assertEquals(Map.of(), fixture.bind(query, Map.of(), 1)[0]);
            assertEquals(List.of(), fixture.bind(query, List.of(), 1)[0]);
            assertEquals("[\"k\"]", fixture.bind(query, new String[] { "k" }, 1)[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            assertEquals("{\"k\": \"v\"}", fixture.bind(query, Map.of("k", "v"), 1)[0]);
            assertEquals("[\"k\"]", fixture.bind(query, List.of("k"), 1)[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "nums", "id" }, LIST_INT, DataTypes.INT)) {
            assertEquals(List.of(1L), fixture.bind("UPDATE t SET nums = ? WHERE id = ?", List.of(1L), 1)[0]);
            assertEquals(Arrays.asList(null, 1), fixture.bind("UPDATE t SET nums = ? WHERE id = ?", Arrays.asList(null, 1), 1)[0]);
        }

        try (Fixture fixture = new Fixture(timestampMillisRegistry(), false, new String[] { "m", "id" }, DataTypes.mapOf(DataTypes.TEXT, DataTypes.TIMESTAMP),
                DataTypes.INT)) {
            assertEquals(Map.of("a", 1000L), fixture.bind("UPDATE t SET m = ? WHERE id = ?", Map.of("a", 1000L), 1)[0]);
        }
    }

    @Test
    public void containerWithNullFirstElementIsNotAcceptedRatherThanFailing() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "nums" }, LIST_INT)) {
            final List<Object> nested = List.of(Arrays.asList((Object) null));
            assertEquals(nested, fixture.bind("UPDATE t SET nums = ?", nested)[0]);
        }
    }

    @Test
    public void emptyContainerOfAnotherKindIsConvertedToColumnType() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "c", "id" }, LIST_TEXT, DataTypes.INT)) {
            final Object bound = fixture.bind(POSITIONAL, new HashSet<>(), 1)[0];
            assertInstanceOf(List.class, bound);
            assertTrue(((List<?>) bound).isEmpty());
            assertInstanceOf(List.class, fixture.bind(POSITIONAL, Optional.of(new HashSet<>()), 1)[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "c", "id" }, SET_TEXT, DataTypes.INT)) {
            final Object bound = fixture.bind(POSITIONAL, new ArrayList<>(), 1)[0];
            assertInstanceOf(Set.class, bound);
            assertTrue(((Set<?>) bound).isEmpty());
            assertInstanceOf(Set.class, fixture.bind(POSITIONAL, Optional.of(new ArrayList<>()), 1)[0]);
            assertInstanceOf(Set.class, fixture.bind(POSITIONAL, Map.of("c", new ArrayList<>(), "id", 1))[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "id", "tags", "labels" }, DataTypes.INT, LIST_TEXT, SET_TEXT)) {
            final TagsBean bean = new TagsBean();
            bean.setId(1);
            bean.setTags(new HashSet<>());
            bean.setLabels(new ArrayList<>());

            fixture.binds.clear();
            fixture.executor.insert(bean);
            fixture.executor.batchInsert(List.of(bean), BatchType.LOGGED);
            assertEquals(2, fixture.binds.size());

            for (final Object[] values : fixture.binds) {
                assertInstanceOf(List.class, values[1], Arrays.deepToString(values));
                assertInstanceOf(Set.class, values[2], Arrays.deepToString(values));
            }
        }

        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("u"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .build();

        for (final DataType type : new DataType[] { SET_TEXT, LIST_TEXT, udt, INT_TEXT }) {
            try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "c" }, type)) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_POSITIONAL, new HashMap<>()),
                        type.toString());
                assertTrue(e.getMessage().contains("Missing required parameter"), e.getMessage());
            }
        }
    }

    @Test
    public void containersUseRegisteredCodecAndConvertOtherwiseOnEveryBind() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("container-array-codec");
        registry.register(new MappingCodec<>(TypeCodecs.TEXT, GenericType.of(String[].class)) {
            @Override
            protected String[] innerToOuter(final String value) {
                return new String[] { value };
            }

            @Override
            protected String outerToInner(final String[] value) {
                return String.join(",", value);
            }
        });
        final String query = "UPDATE t SET data = ? WHERE id = ?";
        final String[] array = { "k" };

        try (Fixture fixture = new Fixture(registry, false, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            for (int i = 0; i < 3; i++) {
                assertSame(array, fixture.bind(query, array, 1)[0]);
            }
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            for (int i = 0; i < 3; i++) {
                assertEquals("[\"k\"]", fixture.bind(query, array, 1)[0]);
            }
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "nums", "id" }, LIST_INT, DataTypes.INT)) {
            for (int i = 0; i < 3; i++) {
                assertEquals(List.of(1, 2), fixture.bind("UPDATE t SET nums = ? WHERE id = ?", new int[] { 1, 2 }, 1)[0]);
            }
        }

        try (Fixture fixture = new Fixture(containerTextRegistry(), false, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            for (int i = 0; i < 3; i++) {
                assertEquals(List.of("k"), fixture.bind(query, List.of("k"), 1)[0]);
                assertEquals(Map.of("k", "v"), fixture.bind(query, Map.of("k", "v"), 1)[0]);
            }
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            for (int i = 0; i < 3; i++) {
                assertEquals("[\"k\"]", fixture.bind(query, List.of("k"), 1)[0]);
                assertEquals("{\"k\": \"v\"}", fixture.bind(query, Map.of("k", "v"), 1)[0]);
            }
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void containerCodecMissIsNotRemembered() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("container-miss");
        final String query = "UPDATE t SET data = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(registry, false, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            assertEquals("[\"k\"]", fixture.bind(query, List.of("k"), 1)[0]);

            registry.register(new MappingCodec<>(TypeCodecs.TEXT, GenericType.of(List.class)) {
                @Override
                protected List innerToOuter(final String value) {
                    return List.of(value);
                }

                @Override
                protected String outerToInner(final List value) {
                    return "LIST:" + value;
                }
            });

            assertEquals(List.of("x"), fixture.bind(query, List.of("x"), 1)[0]);
            assertEquals(List.of(1), fixture.bind(query, List.of(1), 1)[0]);
            assertEquals("{\"k\": \"v\"}", fixture.bind(query, Map.of("k", "v"), 1)[0]);
        }
    }

    @Test
    public void arrayIsBoundAsIsForCodecNotRegisteredFirstForListColumn() {
        final DefaultCodecRegistry registry = twoCodecRegistry();
        final int[] array = { 1 };

        final TypeCodec<int[]> selected = registry.codecFor(LIST_INT, array);
        assertEquals(List.of(101), TypeCodecs.listOf(TypeCodecs.INT).decode(selected.encode(array, ProtocolVersion.DEFAULT), ProtocolVersion.DEFAULT));
        assertTrue(registry.codecFor(LIST_INT).accepts(new Box(List.of(1))));

        try (Fixture fixture = new Fixture(registry, false, new String[] { "c", "id" }, LIST_INT, DataTypes.INT)) {
            assertSame(array, fixture.bind(POSITIONAL, array, 1)[0]);
            assertSame(array, fixture.bind(NAMED, array, 1)[0]);
            assertSame(array, fixture.bind(POSITIONAL, List.of(array, 1))[0]);
            assertSame(array, fixture.bind(POSITIONAL, (Object) new Object[] { array, 1 })[0]);
            assertSame(array, fixture.bind(NAMED, params(array))[0]);
            assertSame(array, fixture.bind(POSITIONAL, params(array))[0]);
            assertSame(array, fixture.bind(NAMED, new ArrayBean(array, 1))[0]);

            assertSame(array, fixture.bind(POSITIONAL, Optional.of(array), 1)[0]);
            assertSame(array, fixture.bind(POSITIONAL, Nullable.of(array), 1)[0]);
            assertSame(array, fixture.bind(POSITIONAL, Holder.of(array), 1)[0]);
            assertSame(array, fixture.bind(NAMED, params(Optional.of(array)))[0]);

            fixture.binds.clear();
            fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(array, 1), List.of(Optional.of(array), 2)), BatchType.UNLOGGED);
            assertEquals(2, fixture.binds.size());
            assertSame(array, fixture.binds.get(0)[0]);
            assertSame(array, fixture.binds.get(1)[0]);

            final Box box = new Box(List.of(1));
            final List<Integer> list = List.of(1);
            assertSame(box, fixture.bind(POSITIONAL, box, 1)[0]);
            assertSame(list, fixture.bind(POSITIONAL, list, 1)[0]);

            assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, new Integer[] { 1, 2 }, 1)[0]);
            assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, new LinkedHashSet<>(List.of(1, 2)), 1)[0]);
        }
    }

    @Test
    public void singleArrayParameterIsBoundAsIsForRegisteredCodec() {
        final int[] array = { 1, 2 };

        try (Fixture fixture = new Fixture(twoCodecRegistry(), false, new String[] { "c" }, LIST_INT)) {
            assertSame(array, fixture.bind("UPDATE t SET c = ?", array)[0]);
            assertSame(array, fixture.bind("UPDATE t SET c = :c", array)[0]);
            assertSame(array, fixture.bind("UPDATE t SET c = ?", Optional.of(array))[0]);
            assertSame(array, fixture.bind("UPDATE t SET c = :c", Map.of("c", array))[0]);
        }
    }

    @Test
    public void listToArrayCodecIsUsedRegardlessOfRegistrationOrder() {
        final String[] array = { "a", "b" };

        final DefaultCodecRegistry single = new DefaultCodecRegistry("list-to-array-single");
        single.register(ExtraTypeCodecs.listToArrayOf(TypeCodecs.TEXT));

        try (Fixture fixture = new Fixture(single, false, new String[] { "c", "id" }, LIST_TEXT, DataTypes.INT)) {
            assertSame(array, fixture.bind(POSITIONAL, array, 1)[0]);
            assertSame(array, fixture.bind(POSITIONAL, Optional.of(array), 1)[0]);
        }

        final DefaultCodecRegistry second = new DefaultCodecRegistry("list-to-array-second");
        second.register(boxCodec(TypeCodecs.listOf(TypeCodecs.TEXT)));
        second.register(ExtraTypeCodecs.listToArrayOf(TypeCodecs.TEXT));

        try (Fixture fixture = new Fixture(second, false, new String[] { "c", "id" }, LIST_TEXT, DataTypes.INT)) {
            assertSame(array, fixture.bind(POSITIONAL, array, 1)[0]);
            assertSame(array, fixture.bind(NAMED, params(array))[0]);
            assertSame(array, fixture.bind(POSITIONAL, Optional.of(array), 1)[0]);
        }
    }

    @Test
    public void codecRegisteredAfterArrayWasConvertedIsUsed() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("late-array-codec");
        registry.register(boxCodec(TypeCodecs.listOf(TypeCodecs.INT)));
        final int[] array = { 1, 2 };

        try (Fixture fixture = new Fixture(registry, false, new String[] { "c", "id" }, LIST_INT, DataTypes.INT)) {
            for (int i = 0; i < 2; i++) {
                assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, array, 1)[0]);
                assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, Optional.of(array), 1)[0]);
            }

            registry.register(plus100ArrayCodec());

            assertSame(array, fixture.bind(POSITIONAL, array, 1)[0]);
            assertSame(array, fixture.bind(POSITIONAL, Optional.of(array), 1)[0]);
            assertSame(array, fixture.bind(NAMED, params(array))[0]);
        }
    }

    @Test
    public void collectionOfAnotherKindIsBoundAsIsForRegisteredCodec() {
        final DefaultCodecRegistry listRegistry = new DefaultCodecRegistry("set-as-list");
        listRegistry.register(boxCodec(TypeCodecs.listOf(TypeCodecs.TEXT)));
        listRegistry.register(setAsListCodec());

        try (Fixture fixture = new Fixture(listRegistry, false, new String[] { "c", "id" }, LIST_TEXT, DataTypes.INT)) {
            final Set<String> set = new LinkedHashSet<>(List.of("b", "a"));
            final Set<String> sorted = new TreeSet<>(List.of("b", "a"));
            final Set<String> empty = new LinkedHashSet<>();

            assertSame(set, fixture.bind(POSITIONAL, set, 1)[0]);
            assertSame(sorted, fixture.bind(POSITIONAL, sorted, 1)[0]);
            assertSame(empty, fixture.bind(POSITIONAL, empty, 1)[0]);
            assertSame(set, fixture.bind(NAMED, params(set))[0]);
            assertSame(set, fixture.bind(POSITIONAL, Optional.of(set), 1)[0]);

            assertEquals(List.of("a", "b"), fixture.bind(POSITIONAL, new ArrayDeque<>(List.of("a", "b")), 1)[0]);
            assertEquals(List.of("a", "b"), fixture.bind(POSITIONAL, new String[] { "a", "b" }, 1)[0]);
        }

        final DefaultCodecRegistry setRegistry = new DefaultCodecRegistry("list-as-set");
        setRegistry.register(new MappingCodec<>(TypeCodecs.setOf(TypeCodecs.TEXT), GenericType.of(Box.class)) {
            @Override
            protected Box innerToOuter(final Set<String> value) {
                return new Box(value);
            }

            @Override
            @SuppressWarnings("unchecked")
            protected Set<String> outerToInner(final Box value) {
                return (Set<String>) value.content;
            }
        });
        setRegistry.register(listAsSetCodec());

        try (Fixture fixture = new Fixture(setRegistry, false, new String[] { "c", "id" }, SET_TEXT, DataTypes.INT)) {
            final List<String> list = new ArrayList<>(List.of("b", "a"));

            assertSame(list, fixture.bind(POSITIONAL, list, 1)[0]);
            assertSame(list, fixture.bind(NAMED, params(list))[0]);
            assertSame(list, fixture.bind(POSITIONAL, Nullable.of(list), 1)[0]);
        }
    }

    @Test
    public void arrayBoundAsIsForListOfDatesIsRangeChecked() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("array-dates");
        registry.register(boxCodec(TypeCodecs.listOf(TypeCodecs.DATE)));
        registry.register(ExtraTypeCodecs.listToArrayOf(TypeCodecs.DATE));

        final LocalDate max = LocalDate.ofEpochDay(Integer.MAX_VALUE);
        final LocalDate[] inRange = { LocalDate.EPOCH, max };
        final LocalDate[] outOfRange = { LocalDate.EPOCH, max.plusDays(1) };

        try (Fixture fixture = new Fixture(registry, false, new String[] { "c", "id" }, DataTypes.listOf(DataTypes.DATE), DataTypes.INT)) {
            assertSame(inRange, fixture.bind(POSITIONAL, inRange, 1)[0]);
            assertSame(inRange, fixture.bind(POSITIONAL, Optional.of(inRange), 1)[0]);

            for (final Object value : new Object[] { outOfRange, Optional.of(outOfRange) }) {
                final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, value, 1));
                assertTrue(failure.getMessage().contains("of CQL type list<date> without changing it"), failure.getMessage());
            }
        }
    }

    @Test
    public void valuesNoCodecAcceptsAreConvertedToColumnCollectionKind() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "c", "id" }, LIST_TEXT, DataTypes.INT)) {
            for (final Object value : new Object[] { new String[] { "a", "b" }, new Object[] { "a", "b" }, new LinkedHashSet<>(List.of("a", "b")),
                    new TreeSet<>(List.of("b", "a")), new ArrayDeque<>(List.of("a", "b")) }) {
                final Object bound = fixture.bind(POSITIONAL, value, 1)[0];

                assertEquals(List.of("a", "b"), bound, value.getClass().getName());
                assertNotSame(value, bound);
                assertEquals(bound, fixture.bind(POSITIONAL, Optional.of(value), 1)[0]);
            }

            for (final Object value : new Object[] { new String[0], new LinkedHashSet<>(), new TreeSet<>(), new ArrayDeque<>(), Collections.emptySet() }) {
                assertEquals(List.of(), fixture.bind(POSITIONAL, value, 1)[0], value.getClass().getName());
            }

            final Set<String> nullFirst = new LinkedHashSet<>();
            nullFirst.add(null);
            nullFirst.add("a");
            assertEquals(Arrays.asList(null, "a"), fixture.bind(POSITIONAL, nullFirst, 1)[0]);

            final List<Object> nullList = Arrays.asList((Object) null);
            assertSame(nullList, fixture.bind(POSITIONAL, nullList, 1)[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "c", "id" }, LIST_INT, DataTypes.INT)) {
            assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, new int[] { 1, 2 }, 1)[0]);
            assertEquals(List.of(), fixture.bind(POSITIONAL, new int[0], 1)[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, false, new String[] { "c", "id" }, SET_TEXT, DataTypes.INT)) {
            assertEquals(Set.of("a", "b"), fixture.bind(POSITIONAL, new ArrayList<>(List.of("a", "b")), 1)[0]);
            assertEquals(Set.of("a", "b"), fixture.bind(POSITIONAL, new String[] { "a", "b" }, 1)[0]);
            assertEquals(Set.of(), fixture.bind(POSITIONAL, new ArrayList<>(), 1)[0]);
            assertEquals(Collections.singleton(null), fixture.bind(POSITIONAL, Arrays.asList((Object) null), 1)[0]);
        }
    }

    // ---- UDT field-map binding, cross-kind guards, codec ClassCastException disambiguation ----

    @Test
    public void mapBoundToUdtColumnIsWrittenAsUdt() {
        final UdtValue expected = addr("x", 5);

        try (Fixture fixture = Fixture.of(ADDR)) {
            assertEquals(expected, fixture.bind(POSITIONAL, fieldMap("x", 5), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(fieldMap("x", 5), 1))[0]);
            assertEquals(expected, fixture.bind(NAMED, Map.of("c", fieldMap("x", 5), "id", 1))[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Optional.of(fieldMap("x", 5)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Holder.of(fieldMap("x", 5)), 1)[0]);

            assertEquals(ADDR.newValue().setString(0, "x"), fixture.bind(POSITIONAL, Map.of("street", "x", "other", 1), 1)[0]);
            assertEquals(ADDR.newValue(), fixture.bind(POSITIONAL, fieldMap(null, null), 1)[0]);

            final ColumnDefinitions defs = definitions("c", "id");
            final MapBean bean = CassandraExecutor.toEntity(row(defs, expected, 7), MapBean.class);
            assertEquals(fieldMap("x", 5), bean.getC());
            final Object[] bound = fixture.bind(NAMED, bean);
            assertEquals(expected, bound[0]);
            assertEquals(7, bound[1]);

            fixture.binds.clear();
            fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(fieldMap("x", 5), 1), List.of(fieldMap("y", 6), 2)), BatchType.UNLOGGED);
            assertEquals(2, fixture.binds.size());
            assertEquals(expected, fixture.binds.get(0)[0]);
            assertEquals(addr("y", 6), fixture.binds.get(1)[0]);

            assertSame(expected, fixture.bind(POSITIONAL, expected, 1)[0]);

            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Map.of("street", "x", "zip", 5L), 1));
            assertEquals(DataTypes.INT, e.getCqlType());
            assertEquals(GenericType.of(Long.class), e.getJavaType());
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("'zip'"), e.getMessage());
            assertInstanceOf(CodecNotFoundException.class, e.getCause());
            assertTrue(assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", Map.of("street", 5), "id", 1))).getMessage()
                    .contains("'street'"));
        }
    }

    @Test
    public void singleMapParameterForUdtColumn() {
        final UdtValue expected = addr("x", 5);

        try (Fixture fixture = Fixture.single(ADDR)) {
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, fieldMap("x", 5))[0]);
            assertEquals(expected, fixture.bind(SINGLE_NAMED, fieldMap("x", 5))[0]);
            assertEquals(ADDR.newValue().setInt(1, 5), fixture.bind(SINGLE_POSITIONAL, Map.of("zip", 5))[0]);

            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, Map.of("c", fieldMap("x", 5)))[0]);
            assertEquals(expected, fixture.bind(SINGLE_NAMED, Map.of("c", fieldMap("x", 5)))[0]);
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, List.of(fieldMap("x", 5)))[0]);

            for (final Map<String, Object> map : List.<Map<String, Object>> of(Map.of("id", 7), new LinkedHashMap<>())) {
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_POSITIONAL, map)).getMessage().contains("Missing required"));
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_NAMED, map)).getMessage().contains("Missing required"));
            }
        }
    }

    @Test
    public void fieldMapsBoundForUdtsOfCollectionColumn() {
        final List<UdtValue> expected = List.of(addr("x", 5), addr("y", 6));
        final List<Map<String, Object>> maps = List.of(fieldMap("x", 5), fieldMap("y", 6));

        try (Fixture fixture = Fixture.of(DataTypes.listOf(ADDR, true))) {
            assertEquals(expected, fixture.bind(POSITIONAL, maps, 1)[0]);
            assertEquals(expected, fixture.bind(NAMED, Map.of("c", maps, "id", 1))[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Optional.of(maps), 1)[0]);
            assertSame(expected, fixture.bind(POSITIONAL, expected, 1)[0]);
        }

        try (Fixture fixture = Fixture.single(DataTypes.listOf(ADDR, true))) {
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, maps)[0]);
            assertEquals(List.of(addr("x", 5)), fixture.bind(SINGLE_POSITIONAL, List.of(fieldMap("x", 5)))[0]);
        }

        try (Fixture fixture = Fixture.of(DataTypes.setOf(ADDR, true))) {
            assertEquals(Set.of(addr("x", 5)), fixture.bind(POSITIONAL, new LinkedHashSet<>(List.of(fieldMap("x", 5))), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(DataTypes.TEXT, ADDR, true))) {
            assertEquals(Map.of("k", addr("x", 5)), fixture.bind(POSITIONAL, Map.of("k", fieldMap("x", 5)), 1)[0]);
        }

        try (Fixture fixture = Fixture.single(DataTypes.mapOf(DataTypes.TEXT, ADDR, true))) {
            assertEquals(Map.of("k", addr("x", 5)), fixture.bind(SINGLE_POSITIONAL, Map.of("k", fieldMap("x", 5)))[0]);
            assertEquals(Map.of("k", addr("x", 5)), fixture.bind(SINGLE_NAMED, Map.of("k", fieldMap("x", 5)))[0]);
        }
    }

    @Test
    public void registeredMapCodecForUdtStillEncodesMap() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("udt-map-codec");
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("addr"))
                .withField(CqlIdentifier.fromInternal("street"), DataTypes.TEXT)
                .withField(CqlIdentifier.fromInternal("zip"), DataTypes.INT)
                .withAttachmentPoint(attachmentPoint(registry))
                .build();
        registry.register(new AddrMapCodec(udt));

        final Map<String, Object> map = fieldMap("x", 5);

        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "id" }, udt, DataTypes.INT)) {
            assertSame(map, fixture.bind(POSITIONAL, map, 1)[0]);
        }

        try (Fixture fixture = new Fixture(registry, true, new String[] { "c" }, udt)) {
            assertSame(map, fixture.bind(SINGLE_POSITIONAL, map)[0]);
        }

        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "id" }, DataTypes.listOf(udt, true), DataTypes.INT)) {
            final List<?> bound = (List<?>) fixture.bind(POSITIONAL, List.of(map), 1)[0];
            assertEquals(1, bound.size());
            assertEquals("codec:x", ((UdtValue) bound.get(0)).getString(0));
            assertTrue(((UdtValue) bound.get(0)).isNull(1));
        }
    }

    @Test
    public void containerOfAnotherKindThanColumnFailsWithCodecNotFound() {
        try (Fixture fixture = Fixture.of(INT_TEXT)) {
            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(2, "b"), 1));
            assertEquals(INT_TEXT, e.getCqlType());
            assertInstanceOf(ClassCastException.class, e.getCause());
        }

        try (Fixture fixture = Fixture.of(ADDR)) {
            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of("x", 5), 1));
            assertEquals(ADDR, e.getCqlType());
            assertInstanceOf(ClassCastException.class, e.getCause());
        }

        for (final DataType collectionType : List.of(DataTypes.listOf(ADDR, true), DataTypes.setOf(ADDR, true))) {
            try (Fixture fixture = Fixture.of(collectionType)) {
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, fieldMap("x", 5), 1));
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Optional.of(fieldMap("x", 5)), 1));
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", fieldMap("x", 5), "id", 1)));
                assertEquals(0, fixture.binds.size());
            }

            try (Fixture fixture = Fixture.single(collectionType)) {
                assertThrows(CodecNotFoundException.class, () -> fixture.executor.update(MapBean.class, Map.of("c", fieldMap("x", 5)), Filters.expr("id = 1")));
                assertEquals(0, fixture.binds.size());
            }
        }
    }

    @Test
    public void mapNamingNoFieldOfUdtIsNotWrittenAsUdt() {
        final TreeMap<Integer, String> intKeys = new TreeMap<>(Map.of(1, "x"));

        try (Fixture fixture = Fixture.of(ADDR)) {
            for (final Map<?, ?> map : List.of(new LinkedHashMap<>(), Map.of("Street", "s"), Map.of("bogus", 1), intKeys)) {
                final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, map, 1), map.toString());
                assertEquals(ADDR, e.getCqlType(), map.toString());
                assertEquals(GenericType.of(map.getClass()), e.getJavaType(), map.toString());
                assertInstanceOf(ClassCastException.class, e.getCause(), map.toString());
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", map, "id", 1)), map.toString());
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Optional.of(map), 1), map.toString());
                assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(map, 1)), BatchType.UNLOGGED), map.toString());
            }

            assertEquals(ADDR, assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, new ArrayList<>(), 1)).getCqlType());
            assertEquals(0, fixture.binds.size());
        }

        try (Fixture fixture = Fixture.single(ADDR)) {
            for (final Map<?, ?> map : List.of(new LinkedHashMap<>(), Map.of("Street", "s"), intKeys)) {
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_POSITIONAL, map), map.toString()).getMessage()
                        .contains("Missing required parameter: 'c'"), map.toString());
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_NAMED, map), map.toString()).getMessage()
                        .contains("Missing required parameter: 'c'"), map.toString());
            }

            for (final Map<?, ?> map : List.of(new LinkedHashMap<>(), Map.of("Street", "s"), intKeys)) {
                assertThrows(CodecNotFoundException.class, () -> fixture.executor.update(MapBean.class, Map.of("c", map), Filters.expr("id = 1")),
                        map.toString());
            }

            assertEquals(0, fixture.binds.size());
        }

        try (Fixture fixture = Fixture.of(DataTypes.listOf(ADDR, true))) {
            for (final Map<?, ?> map : List.of(Map.of("Street", "s"), intKeys)) {
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(map), 1), map.toString());
            }

            for (final Map<?, ?> map : List.of(Map.of("Street", "s"), intKeys, new LinkedHashMap<>())) {
                assertInvalidAddrElement(fixture, List.of(fieldMap("x", 5), map));
                assertInvalidAddrElement(fixture, new Object[] { fieldMap("x", 5), map });
            }

            assertInvalidAddrElement(fixture, List.of(new LinkedHashMap<>()));
            assertEquals(0, fixture.binds.size());
        }

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(DataTypes.TEXT, ADDR, true))) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Map.of("k", Map.of("bogus", 1)), 1));
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void mapNamingNoFieldOfNestedUdtIsRejectedAtEveryDepth() {
        final ProtocolVersion v4 = ProtocolVersion.V4;
        final CassandraExecutor.UDTCodec<Map> codec = CassandraExecutor.UDTCodec.create(OUTER_HOME, Map.class);

        for (final Map<?, ?> noField : List.of(new LinkedHashMap<>(), Map.of("Street", "x"), Map.of("bogus", 1))) {
            try (Fixture fixture = Fixture.of(OUTER_HOME)) {
                final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("home", noField), 1));
                assertNamesNoField(e, "home");
                assertTrue(e.getMessage().contains("parameter 'c'"), e.getMessage());

                assertNamesNoField(
                        assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("items", List.of(fieldMap("x", 5), noField)), 1)),
                        "items");
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", mapOf("home", noField), "id", 1))), "home");
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Optional.of(mapOf("home", noField)), 1)), "home");
                assertNamesNoField(assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(mapOf("home", noField), 1)), BatchType.UNLOGGED)),
                        "home");
                assertEquals(0, fixture.binds.size());
            }

            try (Fixture fixture = Fixture.single(OUTER_HOME)) {
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(SINGLE_POSITIONAL, mapOf("home", noField))), "home");
                assertNamesNoField(assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.update(MapBean.class, Map.of("c", mapOf("home", noField)), Filters.expr("id = 1"))), "home");
                assertEquals(0, fixture.binds.size());
            }

            try (Fixture fixture = Fixture.of(TOP_HOME)) {
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("o", mapOf("home", noField)), 1)), "o.home");
            }

            try (Fixture fixture = Fixture.of(DataTypes.listOf(OUTER_HOME, true))) {
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(mapOf("home", noField)), 1)), "home");
            }

            assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> codec.encode(mapOf("home", noField), v4)), "home");
            final CodecNotFoundException root = assertThrows(CodecNotFoundException.class, () -> codec.encode(noField, v4));
            assertTrue(root.getMessage().contains("names no field of ks.outer_home"), root.getMessage());
            assertEquals(OUTER_HOME, root.getCqlType());
        }

        try (Fixture fixture = Fixture.of(OUTER_HOME)) {
            assertEquals(OUTER_HOME.newValue().setUdtValue(0, ADDR.newValue()), fixture.bind(POSITIONAL, mapOf("home", mapOf("street", null)), 1)[0]);
            assertEquals(OUTER_HOME.newValue().setString(2, "t"), fixture.bind(POSITIONAL, mapOf("home", null, "tag", "t"), 1)[0]);
        }

        final List<UdtValue> stored = List.of(OUTER_HOME.newValue().setUdtValue(0, ADDR.newValue()).setList(1, List.of(), UdtValue.class),
                OUTER_HOME.newValue().setList(1, List.of(ADDR.newValue(), addr("x", 5)), UdtValue.class).setString(2, "t"), OUTER_HOME.newValue());

        try (Fixture fixture = Fixture.of(OUTER_HOME)) {
            for (final UdtValue value : stored) {
                final MapBean bean = CassandraExecutor.toEntity(row(definitions("c", "id"), value, 7), MapBean.class);
                assertEquals(value, fixture.bind(NAMED, bean)[0], value.getFormattedContents());

                final Map<?, ?> decoded = codec.decode(TypeCodecs.udtOf(OUTER_HOME).encode(value, v4), v4);
                assertEquals(value, TypeCodecs.udtOf(OUTER_HOME).decode(codec.encode(decoded, v4), v4), value.getFormattedContents());
            }
        }
    }

    @Test
    public void fieldMapsInCollectionOfAnotherKindArrayWrapperOrBesideDriverValues() {
        final List<UdtValue> expected = List.of(addr("x", 5), addr("y", 6));
        final Set<Map<String, Object>> set = new LinkedHashSet<>(List.of(fieldMap("x", 5), fieldMap("y", 6)));

        try (Fixture fixture = Fixture.of(DataTypes.listOf(ADDR, true))) {
            assertEquals(expected, fixture.bind(POSITIONAL, set, 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Optional.of(set), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Holder.of(Optional.of(set)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, new Object[] { fieldMap("x", 5), fieldMap("y", 6) }, 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, new Map[] { fieldMap("x", 5), fieldMap("y", 6) }, 1)[0]);

            assertEquals(expected, fixture.bind(POSITIONAL, List.of(addr("x", 5), fieldMap("y", 6)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(fieldMap("x", 5), addr("y", 6)), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(DataTypes.setOf(ADDR, true))) {
            assertEquals(Set.copyOf(expected), fixture.bind(POSITIONAL, List.of(fieldMap("x", 5), fieldMap("y", 6)), 1)[0]);
        }

        try (Fixture fixture = Fixture.single(DataTypes.listOf(ADDR, true))) {
            fixture.binds.clear();
            fixture.executor.update(MapBean.class, Map.of("c", set), Filters.expr("id = 1"));
            assertEquals(1, fixture.binds.size());
            assertEquals(expected, fixture.binds.get(0)[0]);

            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, List.of(addr("x", 5), fieldMap("y", 6)))[0]);
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, List.of(List.of(addr("x", 5), fieldMap("y", 6))))[0]);
        }
    }

    @Test
    public void classCastExceptionOfCodecIsNotReportedAsMissingCodecOfAnotherParameter() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("failing-box-codec");
        registry.register(new FailingBoxCodec());

        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            final ClassCastException e = assertThrows(ClassCastException.class, () -> fixture.bind(POSITIONAL, new FailingBox(), Map.of("a", 1)));
            assertEquals("the codec's own failure", e.getMessage());

            final CodecNotFoundException notFound = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, "x", Map.of("a", 1)));
            assertEquals(DataTypes.INT, notFound.getCqlType());
            assertInstanceOf(ClassCastException.class, notFound.getCause());
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, true, new String[] { "t", "id" }, DataTypes.BIGINT, DataTypes.INT)) {
            final Object token = new Murmur3Token(7L);
            final CodecNotFoundException notFound = assertThrows(CodecNotFoundException.class,
                    () -> fixture.bind("SELECT * FROM t WHERE token(k) > ? AND id = ?", token, Map.of("a", 1)));
            assertEquals(DataTypes.INT, notFound.getCqlType());
        }
    }

    @Test
    public void classCastExceptionOfCodecAcceptingCollectionIsRethrownAsIs() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("failing-list-codec");
        final FailingListCodec codec = new FailingListCodec();
        registry.register(codec);

        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            final List<String> list = new ArrayList<>(List.of("a"));
            assertSame(codec, registry.codecFor(DataTypes.TEXT, list));

            for (final List<?> value : List.of(list, new ArrayList<>())) {
                final ClassCastException e = assertThrows(ClassCastException.class, () -> fixture.bind(POSITIONAL, value, 1));
                assertEquals("the list codec's own failure", e.getMessage());
            }
        }
    }

    // ---- Vector binding, UDT field paths, set/list conversion, hasNoCodec fast-path ----

    @Test
    public void listOrArrayBoundToVectorColumnIsVectorOfElements() {
        final CqlVector<Float> expected = CqlVector.newInstance(1.0f, 2.0f, 3.5f);

        try (Fixture fixture = Fixture.of(DataTypes.vectorOf(DataTypes.FLOAT, 3))) {
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(1.0f, 2.0f, 3.5f), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, new Float[] { 1.0f, 2.0f, 3.5f }, 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, new float[] { 1.0f, 2.0f, 3.5f }, 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(1.0d, 2.0d, 3.5d), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Optional.of(List.of(1.0f, 2.0f, 3.5f)), 1)[0]);
            assertSame(expected, fixture.bind(POSITIONAL, expected, 1)[0]);

            final IllegalArgumentException lossy = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, List.of(1.0d, 2.0d, 1e300), 1));
            assertTrue(lossy.getMessage().contains("parameter 'c'"), lossy.getMessage());

            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of("1", "x", "y"), 1));
        }

        try (Fixture fixture = Fixture.of(DataTypes.vectorOf(DataTypes.BLOB, 2))) {
            assertEquals(CqlVector.newInstance(ByteBuffer.wrap(AB), ByteBuffer.wrap(new byte[] { 0x43 })),
                    fixture.bind(POSITIONAL, List.of("QUI=", "Qw=="), 1)[0]);
        }

        final DefaultCodecRegistry registry = new DefaultCodecRegistry("vector-array-codec");
        registry.register(ExtraTypeCodecs.floatVectorToArray(3));
        final float[] array = { 1.0f, 2.0f, 3.5f };

        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "id" }, DataTypes.vectorOf(DataTypes.FLOAT, 3), DataTypes.INT)) {
            assertSame(array, fixture.bind(POSITIONAL, array, 1)[0]);
        }
    }

    @Test
    public void failureBelowColumnUdtNamesFieldPathAndParameter() {
        try (Fixture fixture = Fixture.of(OUTER_INN)) {
            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class,
                    () -> fixture.bind(POSITIONAL, mapOf("name", "n", "inn", mapOf("street", 5)), 1));
            assertNamesField(e, "inn.street");
            assertEquals(DataTypes.TEXT, e.getCqlType());
            assertEquals(GenericType.of(Integer.class), e.getJavaType());

            assertNamesField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("items", List.of(mapOf("zip", 5L))), 1)),
                    "items.zip");
            assertNamesField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("name", 5), 1)), "name");
        }

        try (Fixture fixture = Fixture.of(TOP_INN)) {
            assertNamesField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("x", mapOf("inn", mapOf("zip", 5L))), 1)),
                    "x.inn.zip");
        }

        try (Fixture fixture = Fixture.of(DataTypes.listOf(OUTER_INN, true))) {
            assertNamesField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(mapOf("inn", mapOf("zip", 5L))), 1)), "inn.zip");
        }

        try (Fixture fixture = Fixture.of(WRAP)) {
            final IllegalArgumentException day = assertThrows(IllegalArgumentException.class,
                    () -> fixture.bind(POSITIONAL, mapOf("w", mapOf("d", LocalDate.MAX)), 1));
            assertNamesField(day, "w.d");
            assertTrue(day.getMessage().contains("outside the range of a CQL date"), day.getMessage());

            final IllegalArgumentException base64 = assertThrows(IllegalArgumentException.class,
                    () -> fixture.bind(POSITIONAL, mapOf("w", mapOf("b", "!!")), 1));
            assertNamesField(base64, "w.b");
            assertTrue(base64.getMessage().contains("not valid base64"), base64.getMessage());
        }

        @SuppressWarnings({ "rawtypes", "unchecked" })
        final CassandraExecutor.UDTCodec<Map> codec = CassandraExecutor.UDTCodec.create(WRAP, Map.class);
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> codec.encode(mapOf("w", mapOf("b", "!!")), ProtocolVersion.DEFAULT));
        assertTrue(e.getMessage().contains("UDT field 'w.b'"), e.getMessage());
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void setOfFieldMapsForListKeepsEveryElementAndCollidingMapKeysAreRejected() {
        final UdtValue one = ADDR.newValue().setString(0, "s");

        try (Fixture fixture = Fixture.of(DataTypes.listOf(ADDR, true))) {
            assertEquals(List.of(one, one), fixture.bind(POSITIONAL, twoMapsWritingOneUdt(), 1)[0]);
            assertEquals(List.of(one, one), fixture.bind(POSITIONAL, Optional.of(twoMapsWritingOneUdt()), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(DataTypes.setOf(ADDR, true))) {
            assertEquals(Set.of(one), fixture.bind(POSITIONAL, twoMapsWritingOneUdt(), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(OUTER_INN)) {
            assertEquals(List.of(one, one), ((UdtValue) fixture.bind(POSITIONAL, mapOf("items", twoMapsWritingOneUdt()), 1)[0]).getList(2, UdtValue.class));
        }

        final CassandraExecutor.UDTCodec<Map> codec = CassandraExecutor.UDTCodec.create(OUTER_INN, Map.class);
        final Map decoded = codec.decode(codec.encode(mapOf("items", twoMapsWritingOneUdt()), ProtocolVersion.DEFAULT), ProtocolVersion.DEFAULT);
        assertEquals(2, ((List<?>) decoded.get("items")).size());

        final Map<Object, Object> keys = new LinkedHashMap<>();
        keys.put(mapOf("street", "s", "x", 1), 1);
        keys.put(mapOf("street", "s", "x", 2), 2);

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(ADDR, DataTypes.INT, true))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, keys, 1));
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("both written as the key"), e.getMessage());

            final Map<Object, Object> distinct = new LinkedHashMap<>();
            distinct.put(mapOf("street", "s"), 1);
            distinct.put(mapOf("street", "t"), 2);
            assertEquals(Map.of(one, 1, ADDR.newValue().setString(0, "t"), 2), fixture.bind(POSITIONAL, distinct, 1)[0]);
        }

        try (Fixture fixture = Fixture.of(WRAP)) {
            assertNamesField(assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, mapOf("keys", keys), 1)), "keys");
        }
    }

    @Test
    public void fieldMapWithoutRegisteredCodecIsDecidedWithoutRegistryLookup() throws Exception {
        final Map<String, Object> map = mapOf("street", "s");

        assertTrue(hasNoCodec(CodecRegistry.DEFAULT, ADDR, map));
        assertTrue(hasNoCodec(CodecRegistry.DEFAULT, ADDR, new LinkedHashMap<>()));
        assertTrue(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.listOf(ADDR, true), List.of(map)));
        assertTrue(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.listOf(ADDR, true), new LinkedHashSet<>(List.of(map))));
        assertTrue(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.setOf(ADDR, true), List.of(map)));

        assertFalse(hasNoCodec(CodecRegistry.DEFAULT, ADDR, ADDR.newValue()));
        assertFalse(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.listOf(ADDR, true), List.of()));
        assertFalse(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.listOf(ADDR, true), List.of(ADDR.newValue(), map)));
        assertFalse(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.listOf(ADDR, true), List.of(new LinkedHashMap<>())));
        assertFalse(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.mapOf(DataTypes.TEXT, ADDR), Map.of()));
        assertFalse(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.TEXT, map));
        assertFalse(hasNoCodec(mock(CodecRegistry.class), ADDR, map));

        assertTrue(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.mapOf(DataTypes.TEXT, ADDR), Map.of("k", map)));
        assertTrue(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.mapOf(ADDR, DataTypes.INT), Map.of(map, 1)));
        assertFalse(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.mapOf(DataTypes.TEXT, ADDR), Map.of("k", ADDR.newValue())));
        assertFalse(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.mapOf(DataTypes.TEXT, ADDR), Map.of("k", new LinkedHashMap<>())));
        assertFalse(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT), Map.of("k", 1)));

        assertTrue(hasNoCodec(new DefaultCodecRegistry("stock-builtins"), ADDR, map));
        assertFalse(hasNoCodec(new DefaultCodecRegistry("own-builtins", TypeCodecs.INT, TypeCodecs.TEXT), ADDR, map));

        final DefaultCodecRegistry registry = new DefaultCodecRegistry("has-no-codec-registered");
        registry.register(new AddrMapCodec(ADDR));
        assertFalse(hasNoCodec(registry, ADDR, map));
        assertTrue(hasNoCodec(registry, DataTypes.listOf(ADDR, true), List.of(map)));

        final UserDefinedType attached = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("addr"))
                .withField(CqlIdentifier.fromInternal("street"), DataTypes.TEXT)
                .withField(CqlIdentifier.fromInternal("zip"), DataTypes.INT)
                .withAttachmentPoint(attachmentPoint(registry))
                .build();

        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "id" }, DataTypes.listOf(attached, true), DataTypes.INT)) {
            final List<?> bound = (List<?>) fixture.bind(POSITIONAL, List.of(map), 1)[0];
            assertEquals("codec:s", ((UdtValue) bound.get(0)).getString(0));
            assertNull(((UdtValue) bound.get(0)).getObject(1));
        }

        try (Fixture fixture = Fixture.of(OUTER_INN)) {
            fixture.binds.clear();
            fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(mapOf("inn", map), 1)), BatchType.UNLOGGED);
            assertEquals(ADDR.newValue().setString(0, "s"), ((UdtValue) fixture.binds.get(0)[0]).getUdtValue(1));
        }
    }

    @Test
    public void vectorsInUdtsAndCollectionsAreBoundFromListsAndArrays() {
        final CqlVector<Float> expected = CqlVector.newInstance(1.0f, 2.0f, 3.5f);

        try (Fixture fixture = Fixture.of(VEC)) {
            final UdtValue bound = (UdtValue) fixture.bind(POSITIONAL,
                    mapOf("v", List.of(1.0f, 2.0f, 3.5f), "lv", List.of(List.of(1.0d, 2.0d, 3.5d)), "mv", Map.of("k", new float[] { 1.0f, 2.0f, 3.5f })), 1)[0];
            assertEquals(expected, bound.getObject(0));
            assertEquals(List.of(expected), bound.getObject(1));
            assertEquals(Map.of("k", expected), bound.getObject(2));

            final UdtValue mixed = (UdtValue) fixture.bind(POSITIONAL, mapOf("lv", List.of(expected, new float[] { 1.0f, 2.0f, 3.5f })), 1)[0];
            assertEquals(List.of(expected, expected), mixed.getObject(1));

            final IllegalArgumentException lossy = assertThrows(IllegalArgumentException.class,
                    () -> fixture.bind(POSITIONAL, mapOf("v", List.of(1.0d, 2.0d, 1e300)), 1));
            assertNamesField(lossy, "v");
        }

        final CassandraExecutor.UDTCodec<VecBean> codec = CassandraExecutor.UDTCodec.create(VEC, VecBean.class);
        final VecBean bean = new VecBean();
        bean.setV(List.of(1.0f, 2.0f, 3.5f));
        assertEquals(List.of(1.0f, 2.0f, 3.5f), codec.decode(codec.encode(bean, ProtocolVersion.DEFAULT), ProtocolVersion.DEFAULT).getV());

        try (Fixture fixture = Fixture.of(DataTypes.listOf(DataTypes.vectorOf(DataTypes.FLOAT, 3)))) {
            assertEquals(List.of(expected, expected), fixture.bind(POSITIONAL, List.of(List.of(1.0f, 2.0f, 3.5f), new Float[] { 1.0f, 2.0f, 3.5f }), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(DataTypes.TEXT, DataTypes.vectorOf(DataTypes.FLOAT, 3)))) {
            assertEquals(Map.of("k", expected), fixture.bind(POSITIONAL, Map.of("k", List.of(1.0f, 2.0f, 3.5f)), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(DataTypes.vectorOf(DataTypes.FLOAT, 1), DataTypes.INT))) {
            final Map<Object, Object> keys = new LinkedHashMap<>();
            keys.put(List.of(1.0f), 1);
            keys.put(new Float[] { 1.0f }, 2);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, keys, 1));
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("both written as the key"), e.getMessage());
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void collectionOfOtherKindOfUdtValuesForUdtFieldAndDuplicateKeyIndex() {
        final Set<UdtValue> set = new LinkedHashSet<>(List.of(ADDR.newValue().setString(0, "a"), ADDR.newValue().setString(0, "b")));
        final CassandraExecutor.UDTCodec<Map> codec = CassandraExecutor.UDTCodec.create(OUTER_INN, Map.class);
        final Map decoded = codec.decode(codec.encode(mapOf("items", set), ProtocolVersion.DEFAULT), ProtocolVersion.DEFAULT);
        assertEquals(List.of(mapOf("street", "a", "zip", null), mapOf("street", "b", "zip", null)), decoded.get("items"));

        try (Fixture fixture = Fixture.of(OUTER_INN)) {
            assertEquals(new ArrayList<>(set), ((UdtValue) fixture.bind(POSITIONAL, mapOf("items", set), 1)[0]).getList(2, UdtValue.class));
        }

        final Map<Object, Object> keys = new LinkedHashMap<>();
        keys.put(ADDR.newValue().setString(0, "other"), 0);
        keys.put(ADDR.newValue().setString(0, "s"), 1);
        keys.put(mapOf("street", "s"), 2);

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(ADDR, DataTypes.INT, true))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, keys, 1));
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("key of entry 2"), e.getMessage());
        }
    }

    @Test
    public void vectorErrorsIdentifyParameterAndDuplicateKeyIndex() {
        try (Fixture fixture = Fixture.of(DataTypes.vectorOf(DataTypes.INT, 2))) {
            final ArithmeticException e = assertThrows(ArithmeticException.class, () -> fixture.bind(POSITIONAL, List.of(Long.MAX_VALUE, 1L), 1));
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("vector<int, 2>"), e.getMessage());
            assertInstanceOf(ArithmeticException.class, e.getCause());
        }

        try (Fixture fixture = Fixture.of(DataTypes.listOf(DataTypes.vectorOf(DataTypes.INT, 2)))) {
            final ArithmeticException e = assertThrows(ArithmeticException.class, () -> fixture.bind(POSITIONAL, List.of(List.of(Long.MAX_VALUE, 1L)), 1));
            assertTrue(e.getMessage().contains("parameter 'c'"), e.getMessage());
        }

        try (Fixture fixture = Fixture.of(INT_VEC)) {
            assertNamesField(assertThrows(ArithmeticException.class, () -> fixture.bind(POSITIONAL, mapOf("vi", List.of(Long.MAX_VALUE, 1L)), 1)), "vi");
            assertNamesField(assertThrows(ArithmeticException.class, () -> fixture.bind(POSITIONAL, mapOf("lvi", List.of(List.of(Long.MAX_VALUE, 1L))), 1)),
                    "lvi");
        }

        try (Fixture fixture = Fixture.of(INT_VEC_HOLDER)) {
            assertNamesField(assertThrows(ArithmeticException.class, () -> fixture.bind(POSITIONAL, mapOf("w", mapOf("vi", List.of(Long.MAX_VALUE, 1L))), 1)),
                    "w.vi");
        }

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(DataTypes.vectorOf(DataTypes.FLOAT, 2), DataTypes.INT))) {
            final Map<Object, Object> keys = new LinkedHashMap<>();
            keys.put(List.of(1.0f, 2.0f), 1);
            keys.put(new Float[] { 1.0f, 2.0f }, 2);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, keys, 1));
            assertTrue(e.getMessage().contains("key of entry 1") && e.getMessage().contains("vector<float, 2>"), e.getMessage());
            assertFalse(e.getMessage().contains("[1.0, 2.0]") || e.getMessage().contains("[Ljava"), e.getMessage());
        }
    }

    @Test
    public void outOfRangeDayInVectorOfDatesIsRejected() {
        final LocalDate tooLate = LocalDate.ofEpochDay(2147483648L);
        final LocalDate day = LocalDate.of(2024, 6, 21);

        try (Fixture fixture = Fixture.of(DataTypes.vectorOf(DataTypes.DATE, 2))) {
            for (final Object vector : List.of(CqlVector.newInstance(day, tooLate), List.of(day, tooLate))) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, vector, 1));
                assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("outside the range of a CQL date"), e.getMessage());
            }

            assertEquals(CqlVector.newInstance(day, day), fixture.bind(POSITIONAL, List.of(day, day), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(DataTypes.listOf(DataTypes.vectorOf(DataTypes.DATE, 1)))) {
            assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, List.of(CqlVector.newInstance(tooLate)), 1));
            assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, List.of(List.of(tooLate)), 1));
        }

        try (Fixture fixture = Fixture.of(DATE_VEC)) {
            assertNamesField(assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, mapOf("d", List.of(tooLate)), 1)), "d");
            assertEquals(CqlVector.newInstance(day), ((UdtValue) fixture.bind(POSITIONAL, mapOf("d", List.of(day)), 1)[0]).getObject(0));
        }
    }

    @Test
    public void collectionMixingDriverVectorsAndListsBindsEachAsVector() {
        final CqlVector<Float> first = CqlVector.newInstance(1.0f, 2.0f);
        final CqlVector<Float> second = CqlVector.newInstance(3.0f, 4.0f);

        try (Fixture fixture = Fixture.of(DataTypes.listOf(DataTypes.vectorOf(DataTypes.FLOAT, 2)))) {
            assertEquals(List.of(first, second), fixture.bind(POSITIONAL, List.of(first, List.of(3.0f, 4.0f)), 1)[0]);
            assertEquals(List.of(first, second), fixture.bind(POSITIONAL, List.of(first, new float[] { 3.0f, 4.0f }), 1)[0]);
            assertEquals(List.of(first, second), fixture.bind(POSITIONAL, List.of(first, second), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(DataTypes.TEXT, DataTypes.vectorOf(DataTypes.FLOAT, 2)))) {
            final Map<String, Object> values = new LinkedHashMap<>();
            values.put("a", first);
            values.put("b", List.of(3.0f, 4.0f));
            assertEquals(Map.of("a", first, "b", second), fixture.bind(POSITIONAL, values, 1)[0]);
        }
    }

    // ---- helpers and fixtures ----

    private static AttachmentPoint attachmentPoint(final CodecRegistry registry) {
        return new AttachmentPoint() {
            @Override
            public ProtocolVersion getProtocolVersion() {
                return ProtocolVersion.V4;
            }

            @Override
            public CodecRegistry getCodecRegistry() {
                return registry;
            }
        };
    }

    private static DefaultCodecRegistry timestampMillisRegistry() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("ts-millis");
        registry.register(ExtraTypeCodecs.TIMESTAMP_MILLIS_SYSTEM);
        return registry;
    }

    @SuppressWarnings("rawtypes")
    private static DefaultCodecRegistry containerTextRegistry() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("container-text");
        registry.register(new MappingCodec<>(TypeCodecs.TEXT, GenericType.of(Map.class)) {
            @Override
            protected Map innerToOuter(final String value) {
                return Map.of("raw", value);
            }

            @Override
            protected String outerToInner(final Map value) {
                return "MAP:" + value;
            }
        });
        registry.register(new MappingCodec<>(TypeCodecs.TEXT, GenericType.of(List.class)) {
            @Override
            protected List innerToOuter(final String value) {
                return List.of(value);
            }

            @Override
            protected String outerToInner(final List value) {
                return "LIST:" + value;
            }
        });
        return registry;
    }

    private static <E> MappingCodec<List<E>, Box> boxCodec(final TypeCodec<List<E>> inner) {
        return new MappingCodec<>(inner, GenericType.of(Box.class)) {
            @Override
            protected Box innerToOuter(final List<E> value) {
                return new Box(value);
            }

            @Override
            @SuppressWarnings("unchecked")
            protected List<E> outerToInner(final Box value) {
                return (List<E>) value.content;
            }
        };
    }

    private static MappingCodec<List<Integer>, int[]> plus100ArrayCodec() {
        return new MappingCodec<>(TypeCodecs.listOf(TypeCodecs.INT), GenericType.of(int[].class)) {
            @Override
            protected int[] innerToOuter(final List<Integer> value) {
                return value.stream().mapToInt(i -> i - 100).toArray();
            }

            @Override
            protected List<Integer> outerToInner(final int[] value) {
                final List<Integer> list = new ArrayList<>();
                for (final int i : value) {
                    list.add(i + 100);
                }
                return list;
            }
        };
    }

    private static MappingCodec<List<String>, Set<String>> setAsListCodec() {
        return new MappingCodec<>(TypeCodecs.listOf(TypeCodecs.TEXT), GenericType.setOf(String.class)) {
            @Override
            protected Set<String> innerToOuter(final List<String> value) {
                return new LinkedHashSet<>(value);
            }

            @Override
            protected List<String> outerToInner(final Set<String> value) {
                return new ArrayList<>(value);
            }
        };
    }

    private static MappingCodec<Set<String>, List<String>> listAsSetCodec() {
        return new MappingCodec<>(TypeCodecs.setOf(TypeCodecs.TEXT), GenericType.listOf(String.class)) {
            @Override
            protected List<String> innerToOuter(final Set<String> value) {
                return new ArrayList<>(value);
            }

            @Override
            protected Set<String> outerToInner(final List<String> value) {
                return new LinkedHashSet<>(value);
            }
        };
    }

    private static DefaultCodecRegistry twoCodecRegistry() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("two-codecs");
        registry.register(boxCodec(TypeCodecs.listOf(TypeCodecs.INT)));
        registry.register(plus100ArrayCodec());
        return registry;
    }

    private static Map<String, Object> params(final Object value) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("c", value);
        map.put("id", 1);
        return map;
    }

    private static Map<String, Object> mapOf(final Object... keysAndValues) {
        final Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            map.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }
        return map;
    }

    private static Set<Object> twoMapsWritingOneUdt() {
        final Set<Object> set = new LinkedHashSet<>();
        set.add(mapOf("street", "s", "note", 1));
        set.add(mapOf("street", "s", "note", 2));
        return set;
    }

    private static Row row(final ColumnDefinitions defs, final Object... values) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(defs);
        for (int i = 0; i < values.length; i++) {
            when(row.getObject(i)).thenReturn(values[i]);
        }
        return row;
    }

    private static void assertInvalidAddrElement(final Fixture fixture, final Object list) {
        final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, list, 1));
        assertEquals(ADDR, e.getCqlType());
    }

    private static void assertNamesNoField(final CodecNotFoundException e, final String fieldPath) {
        assertTrue(e.getMessage().contains("'" + fieldPath + "'") && e.getMessage().contains("names no field of ks.addr"), e.getMessage());
        assertEquals(ADDR, e.getCqlType(), e.getMessage());
    }

    private static void assertNamesField(final RuntimeException e, final String fieldPath) {
        assertTrue(e.getMessage().contains("UDT field '" + fieldPath + "'") && e.getMessage().contains("parameter 'c'"), e.getMessage());
    }

    private static boolean hasNoCodec(final CodecRegistry registry, final DataType type, final Object value) throws Exception {
        final Method method = CassandraExecutor.class.getDeclaredMethod("hasNoCodec", CodecRegistry.class, DataType.class, Object.class);
        method.setAccessible(true);
        try {
            return (Boolean) method.invoke(null, registry, type, value);
        } catch (final InvocationTargetException e) {
            throw (Exception) e.getCause();
        }
    }

    public static final class Box {
        final Object content;

        Box(final Object content) {
            this.content = content;
        }
    }

    public static final class FailingBox {
    }

    private static final class FailingBoxCodec extends MappingCodec<String, FailingBox> {
        FailingBoxCodec() {
            super(TypeCodecs.TEXT, GenericType.of(FailingBox.class));
        }

        @Override
        protected FailingBox innerToOuter(final String value) {
            return null;
        }

        @Override
        protected String outerToInner(final FailingBox value) {
            throw new ClassCastException("the codec's own failure");
        }
    }

    @SuppressWarnings("rawtypes")
    private static final class FailingListCodec extends MappingCodec<String, List> {
        FailingListCodec() {
            super(TypeCodecs.TEXT, GenericType.of(List.class));
        }

        @Override
        protected List innerToOuter(final String value) {
            return null;
        }

        @Override
        protected String outerToInner(final List value) {
            throw new ClassCastException("the list codec's own failure");
        }
    }

    public static class ArrayBean {
        private int[] c;
        private int id;

        public ArrayBean() {
        }

        public ArrayBean(final int[] c, final int id) {
            this.c = c;
            this.id = id;
        }

        public int[] getC() {
            return c;
        }

        public void setC(final int[] c) {
            this.c = c;
        }

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }

    public static class MapBean {
        private Map<String, Object> c;
        private int id;

        public Map<String, Object> getC() {
            return c;
        }

        public void setC(final Map<String, Object> c) {
            this.c = c;
        }

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }

    public static class TagsBean {
        private int id;
        private Set<String> tags;
        private List<String> labels;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public Set<String> getTags() {
            return tags;
        }

        public void setTags(final Set<String> tags) {
            this.tags = tags;
        }

        public List<String> getLabels() {
            return labels;
        }

        public void setLabels(final List<String> labels) {
            this.labels = labels;
        }
    }

    public static class VecBean {
        private List<Float> v;

        public List<Float> getV() {
            return v;
        }

        public void setV(final List<Float> v) {
            this.v = v;
        }
    }
}
