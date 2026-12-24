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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;

import org.junit.jupiter.api.Test;
import org.mockito.Answers;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.Configuration;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.LocalDate;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ProtocolOptions;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.TypeCodec;

/**
 * Tests of the 2026-11-21 round for the driver 3 {@link CassandraExecutor}: codec acceptance of a container value no longer
 * depends on earlier binds, and a guard that no value bound to a {@code date} column is silently changed.
 */
public class CassandraV3Fix20261121Test {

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

    // A codec for varchar values of the given Java class that accepts a value only if the predicate does.
    private static final class TextCodec<T> extends TypeCodec<T> {
        private final Predicate<Object> accepted;

        TextCodec(final Class<T> javaClass, final Predicate<Object> accepted) {
            super(DataType.varchar(), javaClass);
            this.accepted = accepted;
        }

        @Override
        public boolean accepts(final Object value) {
            return super.accepts(value) && accepted.test(value);
        }

        @Override
        public ByteBuffer serialize(final T value, final ProtocolVersion protocolVersion) {
            return value == null ? null : TypeCodec.varchar().serialize(String.valueOf(value), protocolVersion);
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

    // A text codec for a List that accepts it only if every element is a String: its accepts(Object) looks beyond the first element.
    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static TypeCodec<List> allStringsListCodec() {
        return new TextCodec<>((Class) List.class, value -> ((List<?>) value).stream().allMatch(e -> e instanceof String));
    }

    /**
     * Whether a registered codec takes a container value does not depend on what was bound before. A failed lookup used to be
     * remembered by the value's class and its first element's class, so after {@code ["a", 1]} (rejected by the codec and
     * converted to JSON text) the list {@code ["a", "b"]}, which the codec accepts, was converted as well; bound first, it was
     * given to the codec.
     */
    @Test
    public void testContainerCodecAcceptanceDoesNotDependOnEarlierBinds() {
        final String query = "UPDATE t SET data = ? WHERE id = ?";
        final List<Object> mixed = List.of("a", 1);
        final List<Object> strings = List.of("a", "b");
        assertSame(mixed.getClass(), strings.getClass());

        for (final boolean mixedFirst : new boolean[] { true, false }) {
            final CodecRegistry registry = new CodecRegistry();
            registry.register(allStringsListCodec());

            try (Fixture fixture = new Fixture(registry, new String[] { "data", "id" }, DataType.text(), DataType.cint())) {
                if (mixedFirst) {
                    assertEquals("[\"a\", 1]", fixture.bind(query, mixed, 1)[0]);
                }

                for (int i = 0; i < 2; i++) {
                    assertSame(strings, fixture.bind(query, strings, 1)[0], "mixedFirst=" + mixedFirst);
                    assertEquals("[\"a\", 1]", fixture.bind(query, mixed, 1)[0], "mixedFirst=" + mixedFirst);
                    assertSame(strings, fixture.bind(query, Optional.of(strings), 1)[0], "mixedFirst=" + mixedFirst);
                }
            }
        }
    }

    /**
     * A codec registered after a container value was converted for want of one is used by the next bind of such a value.
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testCodecRegisteredAfterAFailedContainerBindIsUsed() {
        final CodecRegistry registry = new CodecRegistry();
        final String query = "UPDATE t SET data = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(registry, new String[] { "data", "id" }, DataType.text(), DataType.cint())) {
            final List<String> list = List.of("k");
            final Map<String, String> map = Map.of("k", "v");
            final String[] array = { "k" };

            assertEquals("[\"k\"]", fixture.bind(query, list, 1)[0]);
            assertEquals("{\"k\": \"v\"}", fixture.bind(query, map, 1)[0]);
            assertInstanceOf(String.class, fixture.bind(query, array, 1)[0]);

            registry.register(allStringsListCodec());
            registry.register(new TextCodec<>((Class) Map.class, value -> true));
            registry.register(new TextCodec<>(String[].class, value -> true));

            assertSame(list, fixture.bind(query, list, 1)[0]);
            assertSame(map, fixture.bind(query, map, 1)[0]);
            assertSame(array, fixture.bind(query, array, 1)[0]);
        }
    }

    /**
     * Guard: nothing bound to a {@code date} column by this executor is silently stored as another day. The column's Java type is
     * the driver's own {@code LocalDate}, whose factories reject a day outside the CQL range and whose boundary days round-trip
     * through the codec. Any other value is bound as the driver's {@code LocalDate} of its day, rejected when that day is outside
     * the range, or bound unchanged, which the driver rejects, when it has no day.
     */
    @Test
    public void testNoValueBoundToADateColumnIsSilentlyChanged() {
        final LocalDate maxDay = LocalDate.fromDaysSinceEpoch(Integer.MAX_VALUE);
        final LocalDate minDay = LocalDate.fromDaysSinceEpoch(Integer.MIN_VALUE);
        final long dayMillis = 86_400_000L;

        assertThrows(IllegalArgumentException.class, () -> LocalDate.fromMillisSinceEpoch((Integer.MAX_VALUE + 1L) * dayMillis));
        assertThrows(IllegalArgumentException.class, () -> LocalDate.fromMillisSinceEpoch((Integer.MIN_VALUE - 1L) * dayMillis));
        assertThrows(IllegalArgumentException.class, () -> LocalDate.fromYearMonthDay(5881580, 7, 12));
        assertThrows(IllegalArgumentException.class, () -> LocalDate.fromYearMonthDay(-5877641, 6, 22));
        assertEquals(maxDay, LocalDate.fromYearMonthDay(5881580, 7, 11));
        assertEquals(minDay, LocalDate.fromYearMonthDay(-5877641, 6, 23));

        final String query = "UPDATE t SET day = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT_INSTANCE, new String[] { "day", "id" }, DataType.date(), DataType.cint())) {
            for (final LocalDate day : List.of(minDay, maxDay, LocalDate.fromDaysSinceEpoch(0))) {
                final Object bound = fixture.bind(query, day, 1)[0];

                assertSame(day, bound);
                assertEquals(day, TypeCodec.date().deserialize(TypeCodec.date().serialize((LocalDate) bound, ProtocolVersion.V4), ProtocolVersion.V4));
                assertSame(day, fixture.bind(query, Optional.of(day), 1)[0]);
            }

            assertEquals(maxDay, fixture.bind(query, java.time.LocalDate.ofEpochDay(Integer.MAX_VALUE), 1)[0]);
            assertEquals(minDay, fixture.bind(query, "-5877641-06-23", 1)[0]);

            for (final Object value : List.of(java.time.LocalDate.ofEpochDay(Integer.MAX_VALUE + 1L), java.time.LocalDate.ofEpochDay(Integer.MIN_VALUE - 1L),
                    java.time.LocalDate.MAX, new Date(Long.MAX_VALUE), new java.sql.Date(Long.MIN_VALUE), Long.MAX_VALUE, (Integer.MAX_VALUE + 2L) * dayMillis,
                    "+9999999-01-01")) {
                final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> fixture.bind(query, value, 1),
                        String.valueOf(value));
                assertTrue(failure.getMessage().contains("parameter 'day' (index 0) of CQL type date"), failure.getMessage());
                assertTrue(failure.getMessage().contains("outside the range of a CQL date (-5877641-06-23 to +5881580-07-11)"), failure.getMessage());
            }

            for (final Object value : List.of("5881580-07-12", "not a date", Instant.MAX, java.time.LocalDateTime.MAX, java.time.LocalTime.NOON)) {
                assertSame(value, fixture.bind(query, value, 1)[0], String.valueOf(value));
            }
        }
    }
}
