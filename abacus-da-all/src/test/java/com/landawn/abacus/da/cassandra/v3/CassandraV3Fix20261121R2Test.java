/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra.v3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;

import org.junit.jupiter.api.Test;
import org.mockito.Answers;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.Configuration;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ProtocolOptions;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.TypeCodec;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;

/**
 * Regression tests of the second 2026-11-21 pass in the driver 3 {@link CassandraExecutor}: an array or a {@code Collection}
 * bound to a {@code list} or {@code set} column is given to the codec the registry selects for the column type and the value,
 * as the driver selects it, whichever other codecs are registered for the same CQL type; only a value no registered codec
 * accepts is converted into the column's collection.
 */
public class CassandraV3Fix20261121R2Test {

    private static final DataType LIST_INT = DataType.list(DataType.cint());
    private static final DataType LIST_TEXT = DataType.list(DataType.varchar());
    private static final DataType SET_TEXT = DataType.set(DataType.varchar());

    private static final String POSITIONAL = "UPDATE t SET c = ? WHERE id = ?";
    private static final String NAMED = "UPDATE t SET c = :c WHERE id = :id";

    private static final class Fixture implements AutoCloseable {
        final List<Object[]> binds = new ArrayList<>();
        final CassandraExecutor executor;

        Fixture(final CodecRegistry registry, final String[] names, final DataType... types) {
            final Session session = mock(Session.class);
            final Cluster cluster = mock(Cluster.class);
            final PreparedStatement prepared = mock(PreparedStatement.class);
            final ColumnDefinitions columns = mock(ColumnDefinitions.class);
            final Configuration configuration = mock(Configuration.class);
            final ProtocolOptions protocolOptions = mock(ProtocolOptions.class);
            when(session.init()).thenReturn(session);
            when(session.getCluster()).thenReturn(cluster);
            when(cluster.getConfiguration()).thenReturn(configuration);
            when(configuration.getCodecRegistry()).thenReturn(registry);
            when(configuration.getProtocolOptions()).thenReturn(protocolOptions);
            when(protocolOptions.getProtocolVersion()).thenReturn(ProtocolVersion.V4);
            when(session.prepare(anyString())).thenReturn(prepared);
            when(prepared.getVariables()).thenReturn(columns);
            when(columns.size()).thenReturn(names.length);

            for (int i = 0; i < names.length; i++) {
                when(columns.getType(i)).thenReturn(types[i]);
                when(columns.getName(i)).thenReturn(names[i]);
            }

            when(prepared.bind(any(Object[].class))).thenAnswer(inv -> {
                binds.add(((Object[]) inv.getRawArguments()[0]).clone());
                return mock(BoundStatement.class, Answers.RETURNS_SELF);
            });
            executor = new CassandraExecutor(session, null);
        }

        static Fixture of(final CodecRegistry registry, final DataType type) {
            return new Fixture(registry, new String[] { "c", "id" }, type, DataType.cint());
        }

        Object[] bind(final String query, final Object... parameters) {
            binds.clear();
            executor.prepareStatement(query, parameters);
            assertEquals(1, binds.size());
            return binds.get(0);
        }

        @Override
        public void close() {
            executor.close();
        }
    }

    /** A value class of the application; the codecs registered FIRST for a CQL type map it, and reject every array and collection. */
    public static final class Box {
        final Object content;

        Box(final Object content) {
            this.content = content;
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

    // A codec for values of javaClass stored as the CQL type of the inner codec.
    private static final class MappedCodec<T, I> extends TypeCodec<T> {
        private final TypeCodec<I> inner;
        private final Function<T, I> toInner;

        MappedCodec(final Class<T> javaClass, final TypeCodec<I> inner, final Function<T, I> toInner) {
            super(inner.getCqlType(), javaClass);
            this.inner = inner;
            this.toInner = toInner;
        }

        @Override
        public ByteBuffer serialize(final T value, final ProtocolVersion protocolVersion) {
            return value == null ? null : inner.serialize(toInner.apply(value), protocolVersion);
        }

        @Override
        public T deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
            return null;
        }

        @Override
        public T parse(final String value) {
            return null;
        }

        @Override
        public String format(final T value) {
            return String.valueOf(value);
        }
    }

    @SuppressWarnings("unchecked")
    private static <E> TypeCodec<Box> boxCodec(final TypeCodec<E> inner) {
        return new MappedCodec<>(Box.class, inner, box -> (E) box.content);
    }

    // An int[] codec for list<int> whose encoding is recognizable: it writes every element plus 100.
    private static TypeCodec<int[]> plus100ArrayCodec() {
        return new MappedCodec<>(int[].class, TypeCodec.list(TypeCodec.cint()), array -> {
            final List<Integer> list = new ArrayList<>();

            for (final int i : array) {
                list.add(i + 100);
            }

            return list;
        });
    }

    private static CodecRegistry twoCodecRegistry() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(boxCodec(TypeCodec.list(TypeCodec.cint()))); // the column's codec (codecFor(list<int>)): rejects an int[]
        registry.register(plus100ArrayCodec());
        return registry;
    }

    private static Map<String, Object> params(final Object value) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("c", value);
        map.put("id", 1);
        return map;
    }

    /**
     * The reported case. With two codecs registered for {@code list<int>} the driver selects the {@code int[]} codec for an
     * {@code int[]} (it encodes {@code [101]} for {@code {1}}); the executor offered the array only to the first registered
     * codec, and converted it into an {@code ArrayList} holding {@code [1]}, bypassing the matching codec. The array is now
     * handed to the driver unchanged on every bind path.
     */
    @Test
    public void testArrayIsBoundAsIsForACodecThatIsNotTheFirstRegisteredForTheListColumn() {
        final CodecRegistry registry = twoCodecRegistry();
        final int[] array = { 1 };

        // The premise: what the driver does with the value.
        final TypeCodec<int[]> selected = registry.codecFor(LIST_INT, array);
        assertEquals(List.of(101), TypeCodec.list(TypeCodec.cint()).deserialize(selected.serialize(array, ProtocolVersion.V4), ProtocolVersion.V4));
        assertTrue(registry.codecFor(LIST_INT).accepts(new Box(List.of(1))));

        try (Fixture fixture = Fixture.of(registry, LIST_INT)) {
            assertSame(array, fixture.bind(POSITIONAL, array, 1)[0]);
            assertSame(array, fixture.bind(NAMED, array, 1)[0]);
            assertSame(array, fixture.bind(POSITIONAL, List.of(array, 1))[0]);
            assertSame(array, fixture.bind(POSITIONAL, (Object) new Object[] { array, 1 })[0]);
            assertSame(array, fixture.bind(NAMED, params(array))[0]);
            assertSame(array, fixture.bind(POSITIONAL, params(array))[0]);
            assertSame(array, fixture.bind(NAMED, new ArrayBean(array, 1))[0]);

            // Inside a value wrapper.
            assertSame(array, fixture.bind(POSITIONAL, Optional.of(array), 1)[0]);
            assertSame(array, fixture.bind(POSITIONAL, Nullable.of(array), 1)[0]);
            assertSame(array, fixture.bind(POSITIONAL, Holder.of(array), 1)[0]);
            assertSame(array, fixture.bind(NAMED, params(Optional.of(array)))[0]);

            // A batch row.
            fixture.binds.clear();
            fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(array, 1), List.of(Optional.of(array), 2)), BatchStatement.Type.UNLOGGED);
            assertEquals(2, fixture.binds.size());
            assertSame(array, fixture.binds.get(0)[0]);
            assertSame(array, fixture.binds.get(1)[0]);

            // The first registered codec's own value, and the column's own Java type, are bound as is as before.
            final Box box = new Box(List.of(1));
            final List<Integer> list = List.of(1);
            assertSame(box, fixture.bind(POSITIONAL, box, 1)[0]);
            assertSame(list, fixture.bind(POSITIONAL, list, 1)[0]);

            // A value neither codec accepts is still converted into the column's list.
            assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, new Integer[] { 1, 2 }, 1)[0]);
            assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, new LinkedHashSet<>(List.of(1, 2)), 1)[0]);
        }
    }

    /**
     * The single-parameter path: a single {@code int[]} for the one marker of a {@code list<int>} column is no parameter bundle
     * (only an {@code Object[]} or a {@code Collection} is), so it reaches the same check and is bound as is.
     */
    @Test
    public void testSingleArrayParameterIsBoundAsIsForARegisteredCodec() {
        final int[] array = { 1, 2 };

        try (Fixture fixture = new Fixture(twoCodecRegistry(), new String[] { "c" }, LIST_INT)) {
            assertSame(array, fixture.bind("UPDATE t SET c = ?", array)[0]);
            assertSame(array, fixture.bind("UPDATE t SET c = :c", array)[0]);
            assertSame(array, fixture.bind("UPDATE t SET c = ?", Optional.of(array))[0]);
            assertSame(array, fixture.bind("UPDATE t SET c = :c", Map.of("c", array))[0]);
        }
    }

    /**
     * No history: an array converted for want of a codec is bound as is once a codec for it is registered.
     */
    @Test
    public void testCodecRegisteredAfterAnArrayWasConvertedIsUsed() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(boxCodec(TypeCodec.list(TypeCodec.cint())));
        final int[] array = { 1, 2 };

        try (Fixture fixture = Fixture.of(registry, LIST_INT)) {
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

    /**
     * A {@code Collection} of another kind than the column's: a {@code Set} for a {@code list} column and a {@code List} for a
     * {@code set} column go to a codec registered for that mapping (an empty one included, which that codec accepts), and a
     * collection the codec does not accept is still converted.
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testCollectionOfAnotherKindIsBoundAsIsForARegisteredCodec() {
        final CodecRegistry listRegistry = new CodecRegistry();
        listRegistry.register(boxCodec(TypeCodec.list(TypeCodec.varchar())));
        listRegistry.register(new MappedCodec<Set, List<String>>(Set.class, TypeCodec.list(TypeCodec.varchar()), set -> new ArrayList<String>(set)));

        try (Fixture fixture = Fixture.of(listRegistry, LIST_TEXT)) {
            final Set<String> set = new LinkedHashSet<>(List.of("b", "a"));
            final Set<String> sorted = new TreeSet<>(List.of("b", "a"));
            final Set<String> empty = new LinkedHashSet<>();

            assertSame(set, fixture.bind(POSITIONAL, set, 1)[0]);
            assertSame(sorted, fixture.bind(POSITIONAL, sorted, 1)[0]);
            assertSame(empty, fixture.bind(POSITIONAL, empty, 1)[0]);
            assertSame(set, fixture.bind(NAMED, params(set))[0]);
            assertSame(set, fixture.bind(POSITIONAL, Optional.of(set), 1)[0]);

            // Neither codec takes a deque or an array: converted into the column's list.
            assertEquals(List.of("a", "b"), fixture.bind(POSITIONAL, new ArrayDeque<>(List.of("a", "b")), 1)[0]);
            assertEquals(List.of("a", "b"), fixture.bind(POSITIONAL, new String[] { "a", "b" }, 1)[0]);
        }

        final CodecRegistry setRegistry = new CodecRegistry();
        setRegistry.register(boxCodec(TypeCodec.set(TypeCodec.varchar())));
        setRegistry.register(new MappedCodec<List, Set<String>>(List.class, TypeCodec.set(TypeCodec.varchar()), list -> new LinkedHashSet<String>(list)));

        try (Fixture fixture = Fixture.of(setRegistry, SET_TEXT)) {
            final List<String> list = new ArrayList<>(List.of("b", "a"));

            assertSame(list, fixture.bind(POSITIONAL, list, 1)[0]);
            assertSame(list, fixture.bind(NAMED, params(list))[0]);
            assertSame(list, fixture.bind(POSITIONAL, Nullable.of(list), 1)[0]);
        }
    }

    /**
     * With no codec registered for the value nothing changes: an array or a collection of another kind is converted into the
     * column's collection, also the shapes the registry's own inference fails on (an empty collection, a null first element),
     * and no lookup failure escapes.
     */
    @Test
    public void testValuesNoCodecAcceptsAreConvertedAsBefore() {
        try (Fixture fixture = Fixture.of(new CodecRegistry(), LIST_TEXT)) {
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

            // The column's own Java type is bound as is, whatever it holds.
            final List<Object> nullList = Arrays.asList((Object) null);
            assertSame(nullList, fixture.bind(POSITIONAL, nullList, 1)[0]);
        }

        try (Fixture fixture = Fixture.of(new CodecRegistry(), LIST_INT)) {
            assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, new int[] { 1, 2 }, 1)[0]);
            assertEquals(List.of(), fixture.bind(POSITIONAL, new int[0], 1)[0]);
        }

        try (Fixture fixture = Fixture.of(new CodecRegistry(), SET_TEXT)) {
            assertEquals(Set.of("a", "b"), fixture.bind(POSITIONAL, new ArrayList<>(List.of("a", "b")), 1)[0]);
            assertEquals(Set.of("a", "b"), fixture.bind(POSITIONAL, new String[] { "a", "b" }, 1)[0]);
            assertEquals(Set.of(), fixture.bind(POSITIONAL, new ArrayList<>(), 1)[0]);
            assertEquals(Collections.singleton(null), fixture.bind(POSITIONAL, Arrays.asList((Object) null), 1)[0]);
        }
    }
}
