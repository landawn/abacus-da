/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.MappingCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;

/**
 * Regression tests of the 2026-11-21 fixes in the driver 4 {@link CassandraExecutor}: a {@code java.time.LocalDate} outside the
 * range of a CQL {@code date} bound without conversion, and codec acceptance of a container value that depended on earlier binds.
 */
public class CassandraExecutorFix20261121Test {

    private static final LocalDate MIN_DAY = LocalDate.ofEpochDay(Integer.MIN_VALUE);
    private static final LocalDate MAX_DAY = LocalDate.ofEpochDay(Integer.MAX_VALUE);
    private static final LocalDate BELOW_MIN = MIN_DAY.minusDays(1);
    private static final LocalDate ABOVE_MAX = MAX_DAY.plusDays(1); // epoch day 2147483648

    private static final class Fixture implements AutoCloseable {
        final List<Object[]> binds = new ArrayList<>();
        final CassandraExecutor executor;

        Fixture(final CodecRegistry registry, final String[] names, final DataType... types) {
            final CqlSession session = mock(CqlSession.class);
            final PreparedStatement prepared = mock(PreparedStatement.class);
            final DriverContext context = mock(DriverContext.class);
            when(session.getContext()).thenReturn(context);
            when(context.getCodecRegistry()).thenReturn(registry);

            final ColumnDefinitions variables = mock(ColumnDefinitions.class);
            when(variables.size()).thenReturn(names.length);

            for (int i = 0; i < names.length; i++) {
                final ColumnDefinition variable = mock(ColumnDefinition.class);
                when(variables.get(i)).thenReturn(variable);
                when(variable.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
                when(variable.getType()).thenReturn(types[i]);
            }

            when(prepared.getVariableDefinitions()).thenReturn(variables);
            when(prepared.bind(any(Object[].class))).thenAnswer(inv -> {
                binds.add(((Object[]) inv.getRawArguments()[0]).clone());
                return mock(BoundStatement.class);
            });
            when(session.prepare(anyString())).thenReturn(prepared);
            when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            executor = new CassandraExecutor(session);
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

    public static class DayBean {
        private LocalDate day;
        private int id;

        public DayBean() {
        }

        public DayBean(final LocalDate day, final int id) {
            this.day = day;
            this.id = id;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }

    public static class OptionalDayBean {
        private Optional<LocalDate> day;
        private int id;

        public OptionalDayBean() {
        }

        public OptionalDayBean(final Optional<LocalDate> day, final int id) {
            this.day = day;
            this.id = id;
        }

        public Optional<LocalDate> getDay() {
            return day;
        }

        public void setDay(final Optional<LocalDate> day) {
            this.day = day;
        }

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }

    private static void assertOutOfRange(final String cqlType, final Executable executable) {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, executable);

        assertTrue(failure.getMessage().contains("of CQL type " + cqlType + " without changing it"), failure.getMessage());
        assertTrue(failure.getMessage().contains("outside the range of a CQL date (" + MIN_DAY + " to " + MAX_DAY + ")"), failure.getMessage());
    }

    // The day the driver's date codec stores for the bound value.
    private static LocalDate stored(final Object bound) {
        return TypeCodecs.DATE.decode(TypeCodecs.DATE.encode(assertInstanceOf(LocalDate.class, bound), ProtocolVersion.DEFAULT), ProtocolVersion.DEFAULT);
    }

    private static Map<String, Object> params(final Object day) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("day", day);
        map.put("id", 1);
        return map;
    }

    /**
     * The premise: the driver's date codec stores a day outside the int range as another day, silently.
     */
    @Test
    public void testTheDriverDateCodecWrapsADayOutsideTheIntRange() {
        assertEquals(MIN_DAY, stored(ABOVE_MAX));
        assertEquals(MAX_DAY, stored(BELOW_MIN));
    }

    /**
     * A {@code LocalDate} is the Java type of a {@code date} column and is bound without conversion, so the range check of
     * converted values was bypassed: {@code LocalDate.ofEpochDay(2147483648L)} was bound and stored as epoch day -2147483648.
     * It is rejected on every bind path (positional values, a positional bundle, named and Map parameters, a bean, SP-style
     * single values, a batch row); the boundary days bind and round-trip through the codec.
     */
    @Test
    public void testNativeLocalDateOutsideTheCqlDateRangeIsRejectedOnEveryBindPath() {
        final String positional = "UPDATE t SET day = ? WHERE id = ?";
        final String named = "UPDATE t SET day = :day WHERE id = :id";

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "day", "id" }, DataTypes.DATE, DataTypes.INT)) {
            for (final LocalDate day : List.of(MIN_DAY, MAX_DAY, LocalDate.EPOCH, LocalDate.of(2026, 11, 21))) {
                assertEquals(day, stored(fixture.bind(positional, day, 1)[0]));
                assertEquals(day, stored(fixture.bind(positional, List.of(day, 1))[0]));
                assertEquals(day, stored(fixture.bind(positional, (Object) new Object[] { day, 1 })[0]));
                assertEquals(day, stored(fixture.bind(named, day, 1)[0]));
                assertEquals(day, stored(fixture.bind(named, params(day))[0]));
                assertEquals(day, stored(fixture.bind(positional, params(day))[0]));
                assertEquals(day, stored(fixture.bind(named, new DayBean(day, 1))[0]));
            }

            for (final LocalDate day : List.of(ABOVE_MAX, BELOW_MIN, LocalDate.MAX, LocalDate.MIN)) {
                assertOutOfRange("date", () -> fixture.bind(positional, day, 1));
                assertOutOfRange("date", () -> fixture.bind(positional, List.of(day, 1)));
                assertOutOfRange("date", () -> fixture.bind(positional, (Object) new Object[] { day, 1 }));
                assertOutOfRange("date", () -> fixture.bind(named, day, 1));
                assertOutOfRange("date", () -> fixture.bind(named, params(day)));
                assertOutOfRange("date", () -> fixture.bind(positional, params(day)));
                assertOutOfRange("date", () -> fixture.bind(named, new DayBean(day, 1)));
                assertOutOfRange("date", () -> fixture.executor.prepareBatchUpdateStatement(positional, List.of(List.of(LocalDate.EPOCH, 1), List.of(day, 2)),
                        BatchType.UNLOGGED));
            }

            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> fixture.bind(positional, ABOVE_MAX, 1));
            assertTrue(failure.getMessage().startsWith("Cannot bind LocalDate value " + ABOVE_MAX + " to parameter 'day' (index 0) of CQL type date"),
                    failure.getMessage());
        }

        // The single-parameter paths, which bind a value of the column's Java type at once.
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "day" }, DataTypes.DATE)) {
            assertEquals(MAX_DAY, stored(fixture.bind("SELECT * FROM t WHERE day = ?", MAX_DAY)[0]));
            assertEquals(MIN_DAY, stored(fixture.bind("SELECT * FROM t WHERE day = ?", List.of(MIN_DAY))[0]));
            assertOutOfRange("date", () -> fixture.bind("SELECT * FROM t WHERE day = ?", ABOVE_MAX));
            assertOutOfRange("date", () -> fixture.bind("SELECT * FROM t WHERE day = :day", BELOW_MIN));
            assertOutOfRange("date", () -> fixture.bind("SELECT * FROM t WHERE day = ?", List.of(ABOVE_MAX)));
            assertOutOfRange("date", () -> fixture.bind("SELECT * FROM t WHERE day = ?", Map.of("day", ABOVE_MAX)));
            assertOutOfRange("date", () -> fixture.bind("SELECT * FROM t WHERE day = ?", Optional.of(ABOVE_MAX)));
        }
    }

    /**
     * A wrapper's content of the column's Java type is bound as is too: a wrapped out-of-range day is rejected, a wrapped
     * boundary day binds.
     */
    @Test
    public void testWrappedNativeLocalDateOutsideTheCqlDateRangeIsRejected() {
        final String query = "UPDATE t SET day = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "day", "id" }, DataTypes.DATE, DataTypes.INT)) {
            assertEquals(MAX_DAY, stored(fixture.bind(query, Optional.of(MAX_DAY), 1)[0]));
            assertEquals(MIN_DAY, stored(fixture.bind(query, Nullable.of(MIN_DAY), 1)[0]));
            assertEquals(MIN_DAY, stored(fixture.bind(query, Holder.of(MIN_DAY), 1)[0]));
            assertEquals(MAX_DAY, stored(fixture.bind(query, Optional.of(Optional.of(MAX_DAY)), 1)[0]));
            assertEquals(MAX_DAY, stored(fixture.bind("UPDATE t SET day = :day WHERE id = :id", new OptionalDayBean(Optional.of(MAX_DAY), 1))[0]));

            assertOutOfRange("date", () -> fixture.bind(query, Optional.of(ABOVE_MAX), 1));
            assertOutOfRange("date", () -> fixture.bind(query, Nullable.of(BELOW_MIN), 1));
            assertOutOfRange("date", () -> fixture.bind(query, Holder.of(ABOVE_MAX), 1));
            assertOutOfRange("date", () -> fixture.bind(query, Optional.of(Optional.of(ABOVE_MAX)), 1));
            assertOutOfRange("date", () -> fixture.bind("UPDATE t SET day = :day WHERE id = :id", params(Optional.of(ABOVE_MAX))));
            assertOutOfRange("date", () -> fixture.bind("UPDATE t SET day = :day WHERE id = :id", new OptionalDayBean(Optional.of(ABOVE_MAX), 1)));
        }
    }

    /**
     * A wrapper that a registered codec accepts ({@code ExtraTypeCodecs.optionalOf(TypeCodecs.DATE)}) is bound as is, not
     * unwrapped, and that codec encodes its content with the date codec: the wrapped out-of-range day was stored as another day.
     */
    @Test
    public void testWrapperBoundAsIsByARegisteredCodecIsRangeChecked() {
        final String query = "UPDATE t SET day = ? WHERE id = ?";
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix20261121-optional-date");
        registry.register(ExtraTypeCodecs.optionalOf(TypeCodecs.DATE));

        try (Fixture fixture = new Fixture(registry, new String[] { "day", "id" }, DataTypes.DATE, DataTypes.INT)) {
            assertEquals(Optional.of(MAX_DAY), fixture.bind(query, Optional.of(MAX_DAY), 1)[0]);
            assertEquals(Optional.empty(), fixture.bind(query, Optional.empty(), 1)[0]);

            assertOutOfRange("date", () -> fixture.bind(query, Optional.of(ABOVE_MAX), 1));
            assertOutOfRange("date", () -> fixture.bind(query, Optional.of(BELOW_MIN), 1));
            assertOutOfRange("date", () -> fixture.bind("UPDATE t SET day = :day WHERE id = :id", params(Optional.of(ABOVE_MAX))));
        }
    }

    /**
     * The driver's collection codecs encode their elements with the same date codec, so the elements, keys and values of a
     * list, set or map of dates are checked as well (the list codec stored epoch day 2147483648 as -2147483648).
     */
    @Test
    public void testNativeLocalDateElementsOutsideTheCqlDateRangeAreRejected() {
        final TypeCodec<List<LocalDate>> listCodec = TypeCodecs.listOf(TypeCodecs.DATE);
        assertEquals(List.of(MIN_DAY), listCodec.decode(listCodec.encode(List.of(ABOVE_MAX), ProtocolVersion.DEFAULT), ProtocolVersion.DEFAULT));

        final String query = "UPDATE t SET days = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "days", "id" }, DataTypes.listOf(DataTypes.DATE), DataTypes.INT)) {
            assertEquals(List.of(MIN_DAY, MAX_DAY), fixture.bind(query, List.of(MIN_DAY, MAX_DAY), 1)[0]);
            assertEquals(List.of(), fixture.bind(query, List.of(), 1)[0]);
            assertOutOfRange("list<date>", () -> fixture.bind(query, List.of(LocalDate.EPOCH, ABOVE_MAX), 1));
            assertOutOfRange("list<date>", () -> fixture.bind(query, Optional.of(List.of(BELOW_MIN)), 1));
            // An array and a Set are converted into the column's list, which is checked as it is bound.
            assertOutOfRange("list<date>", () -> fixture.bind(query, new LocalDate[] { ABOVE_MAX }, 1));
            assertOutOfRange("list<date>", () -> fixture.bind(query, Set.of(ABOVE_MAX), 1));
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "days", "id" }, DataTypes.setOf(DataTypes.DATE), DataTypes.INT)) {
            assertEquals(Set.of(MIN_DAY, MAX_DAY), fixture.bind(query, Set.of(MIN_DAY, MAX_DAY), 1)[0]);
            assertOutOfRange("set<date>", () -> fixture.bind(query, Set.of(LocalDate.EPOCH, BELOW_MIN), 1));
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "days", "id" }, DataTypes.mapOf(DataTypes.TEXT, DataTypes.DATE),
                DataTypes.INT)) {
            assertEquals(Map.of("a", MAX_DAY), fixture.bind(query, Map.of("a", MAX_DAY), 1)[0]);
            assertOutOfRange("map<text, date>", () -> fixture.bind(query, Map.of("a", LocalDate.EPOCH, "b", ABOVE_MAX), 1));
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "days", "id" },
                DataTypes.mapOf(DataTypes.DATE, DataTypes.frozenListOf(DataTypes.DATE)), DataTypes.INT)) {
            assertEquals(Map.of(MIN_DAY, List.of(MAX_DAY)), fixture.bind(query, Map.of(MIN_DAY, List.of(MAX_DAY)), 1)[0]);
            assertOutOfRange("map<date, list<date>>", () -> fixture.bind(query, Map.of(ABOVE_MAX, List.of(MAX_DAY)), 1));
            assertOutOfRange("map<date, list<date>>", () -> fixture.bind(query, Map.of(MIN_DAY, List.of(MAX_DAY, BELOW_MIN)), 1));
        }

        // An array a registered codec encodes as the list, element by element with the date codec.
        final DefaultCodecRegistry arrayRegistry = new DefaultCodecRegistry("fix20261121-array");
        arrayRegistry.register(ExtraTypeCodecs.listToArrayOf(TypeCodecs.DATE));

        try (Fixture fixture = new Fixture(arrayRegistry, new String[] { "days" }, DataTypes.listOf(DataTypes.DATE))) {
            final CassandraExecutor executor = fixture.executor;
            final PreparedStatement prepared = executor.prepare("UPDATE t SET days = ?");

            executor.bind(prepared, (Object) new LocalDate[] { MIN_DAY, MAX_DAY });
            assertOutOfRange("list<date>", () -> executor.bind(prepared, (Object) new LocalDate[] { MIN_DAY, ABOVE_MAX }));
        }

        // A LocalDate for a column of another type is not this check's business (it is converted or left to the driver).
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "days", "id" }, DataTypes.listOf(DataTypes.TEXT), DataTypes.INT)) {
            final PreparedStatement prepared = fixture.executor.prepare(query);

            fixture.executor.bind(prepared, List.of(ABOVE_MAX), 1);
            fixture.executor.bind(prepared, ABOVE_MAX, ABOVE_MAX);
        }
    }

    private static UdtValue setUdtField(final UserDefinedType udt, final int index, final Object value) throws Throwable {
        final UdtValue udtValue = udt.newValue();
        // namePath false: as a UDTCodec sets a field (the field's own message).
        final Method setUdtField = CassandraExecutor.class.getDeclaredMethod("setUdtField", UserDefinedType.class, UdtValue.class, int.class, Object.class,
                boolean.class);
        setUdtField.setAccessible(true);

        try {
            setUdtField.invoke(null, udt, udtValue, index, value, false);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }

        return udtValue;
    }

    /**
     * A UDT field is written with the same codecs: an out-of-range day for a {@code date} field (bare, wrapped, or an element of a
     * collection field) is rejected, naming the field; the boundary days are stored unchanged.
     */
    @Test
    public void testNativeLocalDateUdtFieldOutsideTheCqlDateRangeIsRejected() throws Throwable {
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("u"))
                .withField(CqlIdentifier.fromInternal("day"), DataTypes.DATE)
                .withField(CqlIdentifier.fromInternal("days"), DataTypes.frozenListOf(DataTypes.DATE))
                .withField(CqlIdentifier.fromInternal("by_day"), DataTypes.frozenMapOf(DataTypes.DATE, DataTypes.INT))
                .build();

        assertEquals(MAX_DAY, setUdtField(udt, 0, MAX_DAY).getLocalDate(0));
        assertEquals(MIN_DAY, setUdtField(udt, 0, MIN_DAY).getLocalDate(0));
        assertEquals(MIN_DAY, setUdtField(udt, 0, Optional.of(MIN_DAY)).getLocalDate(0));
        assertEquals(List.of(MIN_DAY, MAX_DAY), setUdtField(udt, 1, List.of(MIN_DAY, MAX_DAY)).getList(1, LocalDate.class));
        assertEquals(Map.of(MAX_DAY, 1), setUdtField(udt, 2, Map.of(MAX_DAY, 1)).getMap(2, LocalDate.class, Integer.class));

        assertOutOfRange("date", () -> setUdtField(udt, 0, ABOVE_MAX));
        assertOutOfRange("date", () -> setUdtField(udt, 0, BELOW_MIN));
        assertOutOfRange("date", () -> setUdtField(udt, 0, Optional.of(ABOVE_MAX)));
        assertOutOfRange("list<date>", () -> setUdtField(udt, 1, List.of(MAX_DAY, ABOVE_MAX)));
        assertOutOfRange("map<date, int>", () -> setUdtField(udt, 2, Map.of(BELOW_MIN, 1)));

        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> setUdtField(udt, 0, ABOVE_MAX));
        assertTrue(failure.getMessage().startsWith("Cannot set LocalDate value " + ABOVE_MAX + " to UDT field 'day' (index 0) of CQL type date"),
                failure.getMessage());
    }

    @Test
    public void aRegisteredDateCodecInsideAnotherWrapperStillChecksTheUdtFieldRange() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("nested-optional-date");
        registry.register(ExtraTypeCodecs.optionalOf(TypeCodecs.DATE));
        final AttachmentPoint attachment = mock(AttachmentPoint.class);
        when(attachment.getCodecRegistry()).thenReturn(registry);
        when(attachment.getProtocolVersion()).thenReturn(ProtocolVersion.V4);
        final UserDefinedType type = new UserDefinedTypeBuilder("ks", "dates").withField("day", DataTypes.DATE).build();
        type.attach(attachment);
        final var codec = CassandraExecutor.UDTCodec.create(type, Map.class);

        // The registry accepts Optional, so encoding stops after removing just the outer Holder.
        final var valid = codec.encode(Map.of("day", Holder.of(Optional.of(MAX_DAY))), ProtocolVersion.V4);
        assertEquals(MAX_DAY, codec.decode(valid, ProtocolVersion.V4).get("day"));
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> codec.encode(Map.of("day", Holder.of(Optional.of(ABOVE_MAX))), ProtocolVersion.V4));
        assertTrue(error.getMessage().contains("UDT field 'day' (index 0)"), error.getMessage());
        assertTrue(error.getMessage().contains(ABOVE_MAX.toString()), error.getMessage());
    }

    // A text codec for a List that accepts it only if every element is a String: its accepts(Object) looks beyond the first element.
    @SuppressWarnings("rawtypes")
    private static MappingCodec<String, List> allStringsListCodec() {
        return new MappingCodec<>(TypeCodecs.TEXT, GenericType.of(List.class)) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof final List<?> list && list.stream().allMatch(e -> e instanceof String);
            }

            @Override
            protected List innerToOuter(final String value) {
                return List.of(value);
            }

            @Override
            protected String outerToInner(final List value) {
                return "LIST:" + value;
            }
        };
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
            final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix20261121-all-strings");
            registry.register(allStringsListCodec());

            try (Fixture fixture = new Fixture(registry, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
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
    @SuppressWarnings("rawtypes")
    public void testCodecRegisteredAfterAFailedContainerBindIsUsed() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix20261121-late");
        final String query = "UPDATE t SET data = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(registry, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            final List<String> list = List.of("k");
            final Map<String, String> map = Map.of("k", "v");
            final String[] array = { "k" };

            assertEquals("[\"k\"]", fixture.bind(query, list, 1)[0]);
            assertEquals("{\"k\": \"v\"}", fixture.bind(query, map, 1)[0]);
            assertInstanceOf(String.class, fixture.bind(query, array, 1)[0]);

            registry.register(allStringsListCodec());
            registry.register(new MappingCodec<String, Map>(TypeCodecs.TEXT, GenericType.of(Map.class)) {
                @Override
                protected Map innerToOuter(final String value) {
                    return Map.of("raw", value);
                }

                @Override
                protected String outerToInner(final Map value) {
                    return "MAP:" + value;
                }
            });
            registry.register(new MappingCodec<String, String[]>(TypeCodecs.TEXT, GenericType.of(String[].class)) {
                @Override
                protected String[] innerToOuter(final String value) {
                    return new String[] { value };
                }

                @Override
                protected String outerToInner(final String[] value) {
                    return "ARRAY:" + List.of(value);
                }
            });

            assertSame(list, fixture.bind(query, list, 1)[0]);
            assertSame(map, fixture.bind(query, map, 1)[0]);
            assertSame(array, fixture.bind(query, array, 1)[0]);
        }
    }
}
