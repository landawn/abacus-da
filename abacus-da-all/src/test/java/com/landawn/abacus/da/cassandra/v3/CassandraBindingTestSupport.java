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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.function.Function;

import org.mockito.Answers;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.TupleType;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.google.common.reflect.TypeToken;
import com.landawn.abacus.annotation.Id;

/** Offline UDT definitions, codecs and prepared statements shared by driver 3 binding tests. */
@SuppressWarnings("deprecation") // Exercises the legacy driver 3 API.
final class CassandraBindingTestSupport {
    static final String POSITIONAL = "UPDATE t SET c = ? WHERE id = ?";
    static final String NAMED = "UPDATE t SET c = :c WHERE id = :id";
    static final String SINGLE_POSITIONAL = "UPDATE t SET c = ? WHERE id = 1";
    static final String SINGLE_NAMED = "UPDATE t SET c = :c WHERE id = 1";

    static final CodecRegistry REGISTRY = new CodecRegistry();
    static final UserType ADDR = userType(REGISTRY, "addr", "street", DataType.text(), "zip", DataType.cint());
    static final UserType INNER = userType(REGISTRY, "inner", "a", DataType.cint());
    static final TupleType INT_TEXT = TupleType.of(ProtocolVersion.V4, REGISTRY, DataType.cint(), DataType.text());

    private CassandraBindingTestSupport() {
    }

    // Driver 3 has no public constructor for a standalone UDT definition.
    static UserType userType(final CodecRegistry registry, final String name, final Object... namesAndTypes) {
        try {
            final var fieldConstructor = UserType.Field.class.getDeclaredConstructor(String.class, DataType.class);
            fieldConstructor.setAccessible(true);
            final List<UserType.Field> fields = new ArrayList<>();

            for (int i = 0; i < namesAndTypes.length; i += 2) {
                fields.add(fieldConstructor.newInstance(namesAndTypes[i], namesAndTypes[i + 1]));
            }

            final var typeConstructor = UserType.class.getDeclaredConstructor(String.class, String.class, boolean.class, Collection.class,
                    ProtocolVersion.class, CodecRegistry.class);
            typeConstructor.setAccessible(true);

            return typeConstructor.newInstance("ks", name, false, fields, ProtocolVersion.V4, registry);
        } catch (final ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    static UDTValue addr(final String street, final int zip) {
        return ADDR.newValue().setString("street", street).setInt("zip", zip);
    }

    static UDTValue inner(final int a) {
        return INNER.newValue().setInt("a", a);
    }

    // Compare the wire value chosen by each write path. Looking only at the objects
    // supplied to bind() would miss a codec which silently changes the encoded value.
    static void assertEncoded(final CodecRegistry registry, final TypeCodec<?> nativeCodec, final Object input, final Object expected) {
        final DataType type = nativeCodec.getCqlType();
        try (Fixture fixture = Fixture.of(registry, type)) {
            fixture.bind(POSITIONAL, input, 1);
            assertEquals(expected, nativeCodec.deserialize(fixture.encoded[0], ProtocolVersion.V4));
            fixture.bind(NAMED, Map.of("c", java.util.Optional.of(input), "id", 1));
            assertEquals(expected, nativeCodec.deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }
        try (Fixture fixture = Fixture.single(registry, type)) {
            fixture.bind(SINGLE_POSITIONAL, input);
            assertEquals(expected, nativeCodec.deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }
        final UserType holder = userType(registry, "grouped", "items", type);
        final UDTValue stored = CassandraExecutor.UDTCodec.create(holder, Map.class).serialize(Map.of("items", input));
        assertEquals(expected, nativeCodec.deserialize(stored.getBytesUnsafe(0), ProtocolVersion.V4));
    }

    /** Captures both initial bind values and the bytes written by explicit per-parameter codecs. */
    static final class Fixture implements AutoCloseable {
        final List<Object[]> binds;
        final ByteBuffer[] encoded;
        final CassandraExecutor executor;

        Fixture(final CodecRegistry registry, final String[] names, final DataType... types) {
            final CassandraTestFixture driver = new CassandraTestFixture(registry);
            executor = driver.executor;
            binds = driver.values;
            encoded = new ByteBuffer[types.length];
            when(driver.columns.size()).thenReturn(names.length);

            for (int i = 0; i < names.length; i++) {
                when(driver.columns.getType(i)).thenReturn(types[i]);
                when(driver.columns.getName(i)).thenReturn(names[i]);
            }

            // Replace capture-only binding with the same by-value serialization used by driver 3.
            doAnswer(inv -> {
                final Object[] values = ((Object[]) inv.getRawArguments()[0]).clone();

                for (int i = 0; i < values.length; i++) {
                    if (values[i] != null) {
                        final ByteBuffer bytes = registry.codecFor(types[i], values[i]).serialize(values[i], ProtocolVersion.V4);
                        encoded[i] = bytes;
                    }
                }

                binds.add(values);
                // A per-parameter codec is supplied to set(), after the initial bind.
                return mock(BoundStatement.class, call -> {
                    if ("set".equals(call.getMethod().getName()) && call.getArgument(0) instanceof final Integer index
                            && call.getArgument(2) instanceof final TypeCodec<?> codec) {
                        @SuppressWarnings("unchecked")
                        final ByteBuffer bytes = ((TypeCodec<Object>) codec).serialize(call.getArgument(1), ProtocolVersion.V4);
                        encoded[index] = bytes;
                    }
                    return Answers.RETURNS_SELF.answer(call);
                });
            }).when(driver.prepared).bind(any(Object[].class));
        }

        static Fixture of(final CodecRegistry registry, final DataType type) {
            return new Fixture(registry, new String[] { "c", "id" }, type, DataType.cint());
        }

        static Fixture single(final CodecRegistry registry, final DataType type) {
            return new Fixture(registry, new String[] { "c" }, type);
        }

        Object[] bind(final String query, final Object... parameters) {
            binds.clear();
            Arrays.fill(encoded, null);
            executor.prepareStatement(query, parameters);
            assertEquals(1, binds.size());
            return binds.get(0);
        }

        @Override
        public void close() {
            executor.close();
        }
    }

    // A codec for values of javaClass stored as the CQL type of the inner codec.
    static class MappedCodec<T, I> extends TypeCodec<T> {
        private final TypeCodec<I> inner;
        private final Function<T, I> toInner;
        private final Function<I, T> fromInner;

        MappedCodec(final Class<T> javaClass, final TypeCodec<I> inner, final Function<T, I> toInner, final Function<I, T> fromInner) {
            this(TypeToken.of(javaClass), inner, toInner, fromInner);
        }

        MappedCodec(final TypeToken<T> javaType, final TypeCodec<I> inner, final Function<T, I> toInner, final Function<I, T> fromInner) {
            super(inner.getCqlType(), javaType);
            this.inner = inner;
            this.toInner = toInner;
            this.fromInner = fromInner;
        }

        @Override
        public ByteBuffer serialize(final T value, final ProtocolVersion protocolVersion) {
            return value == null ? null : inner.serialize(toInner.apply(value), protocolVersion);
        }

        @Override
        public T deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
            final I value = inner.deserialize(bytes, protocolVersion);
            return value == null ? null : fromInner.apply(value);
        }

        @Override
        public T parse(final String value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String format(final T value) {
            return String.valueOf(value);
        }
    }

    static ColumnDefinitions definitions(final DataType cqlType, final String... names) {
        final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            when(definitions.getName(i)).thenReturn(names[i]);
            when(definitions.getType(i)).thenReturn(cqlType);
        }

        return definitions;
    }

    static ColumnDefinitions definitions(final String[] names, final DataType[] types) {
        final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            when(definitions.getName(i)).thenReturn(names[i]);
            when(definitions.getType(i)).thenReturn(types[i]);
        }

        return definitions;
    }

    static Row row(final ColumnDefinitions definitions, final Object... values) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(definitions);

        for (int i = 0; i < values.length; i++) {
            when(row.getObject(i)).thenReturn(values[i]);
        }

        return row;
    }

    static Row row(final String[] names, final Object... values) {
        final Row row = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            when(columns.getName(i)).thenReturn(names[i]);
            when(columns.getType(i)).thenReturn(values[i] instanceof Number ? DataType.bigint() : DataType.text());
            when(row.getObject(i)).thenReturn(values[i]);
        }

        return row;
    }

    static ResultSet resultSet(final ColumnDefinitions definitions, final Row... rows) {
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getColumnDefinitions()).thenReturn(definitions);
        when(resultSet.iterator()).thenAnswer(inv -> Arrays.asList(rows).iterator());
        when(resultSet.getAvailableWithoutFetching()).thenReturn(rows.length);
        return resultSet;
    }

    static ResultSet rows(final String[] names, final DataType[] types, final Object[][] values) {
        final ColumnDefinitions columns = definitions(names, types);
        final List<Row> rowList = Arrays.stream(values).map(rowValues -> row(columns, rowValues)).toList();
        final ListIterator<Row> iterator = rowList.listIterator();
        final ResultSet result = mock(ResultSet.class);
        when(result.getColumnDefinitions()).thenReturn(columns);
        when(result.getAvailableWithoutFetching()).thenAnswer(inv -> rowList.size() - iterator.nextIndex());
        when(result.iterator()).thenReturn(iterator);
        when(result.one()).thenAnswer(inv -> iterator.hasNext() ? iterator.next() : null);
        when(result.all()).thenAnswer(inv -> {
            final List<Row> remaining = new ArrayList<>();
            while (iterator.hasNext()) {
                remaining.add(iterator.next());
            }
            return remaining;
        });
        when(result.isExhausted()).thenAnswer(inv -> !iterator.hasNext());
        return result;
    }

    static ResultSet rows(final String[] names, final DataType type, final Object[][] values) {
        final DataType[] types = new DataType[names.length];
        Arrays.fill(types, type);
        return rows(names, types, values);
    }

    static ResultSet rows(final DataType type, final Object... values) {
        return rows(new String[] { "v" }, type, Arrays.stream(values).map(value -> new Object[] { value }).toArray(Object[][]::new));
    }

    static ResultSetFuture immediateFuture(final ResultSet resultSet) throws Exception {
        final ResultSetFuture future = mock(ResultSetFuture.class);
        when(future.get()).thenReturn(resultSet);
        when(future.isDone()).thenReturn(true);
        return future;
    }

    /** A real driver 3 row ({@code ArrayBackedRow}) built through its package-private factory. */
    static Row driverRow(final String[] names, final DataType[] types, final ByteBuffer... values) throws Exception {
        final Constructor<ColumnDefinitions.Definition> definitionConstructor = ColumnDefinitions.Definition.class.getDeclaredConstructor(String.class,
                String.class, String.class, DataType.class);
        definitionConstructor.setAccessible(true);
        final ColumnDefinitions.Definition[] definitions = new ColumnDefinitions.Definition[names.length];

        for (int i = 0; i < names.length; i++) {
            definitions[i] = definitionConstructor.newInstance("ks", "t", names[i], types[i]);
        }

        final Constructor<ColumnDefinitions> columnsConstructor = ColumnDefinitions.class.getDeclaredConstructor(ColumnDefinitions.Definition[].class,
                CodecRegistry.class);
        columnsConstructor.setAccessible(true);
        final ColumnDefinitions columns = columnsConstructor.newInstance(definitions, new CodecRegistry());
        final Class<?> rowClass = Class.forName("com.datastax.driver.core.ArrayBackedRow");
        final Method fromData = rowClass.getDeclaredMethod("fromData", ColumnDefinitions.class, Class.forName("com.datastax.driver.core.Token$Factory"),
                ProtocolVersion.class, List.class);
        fromData.setAccessible(true);

        return (Row) fromData.invoke(null, columns, null, ProtocolVersion.V4, Arrays.asList(values));
    }

    static Map<String, Object> mapOf(final Object... keysAndValues) {
        final Map<String, Object> map = new LinkedHashMap<>();

        for (int i = 0; i < keysAndValues.length; i += 2) {
            map.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }

        return map;
    }

    /** Shared entity bean used by statement binding and batch tests. */
    public static class Item {
        @Id
        private long id;
        private long value;

        public Item() {
        }

        public Item(final long id, final long value) {
            this.id = id;
            this.value = value;
        }

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public long getValue() {
            return value;
        }

        public void setValue(final long value) {
            this.value = value;
        }
    }
}
