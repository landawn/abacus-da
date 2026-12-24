/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.context.DriverContext;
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
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.MappingCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;

/**
 * Regression tests for the driver-4 {@link CassandraExecutor}: an empty {@code Map} for a UDT (a nested UDT field, or a UDT
 * element, key or value of a collection field; rejected as a {@code Map} naming no field), an empty collection of the wrong
 * kind for a UDT collection field, and a number
 * that is not a whole number of milliseconds bound to a {@code date} or {@code time} column.
 */
public class CassandraExecutorFix11Test {

    private static final class Fixture implements AutoCloseable {
        final List<Object[]> binds = new ArrayList<>();
        final CassandraExecutor executor;

        Fixture(final String[] names, final DataType... types) {
            final CqlSession session = mock(CqlSession.class);
            final PreparedStatement prepared = mock(PreparedStatement.class);
            final DriverContext context = mock(DriverContext.class);
            when(session.getContext()).thenReturn(context);
            when(context.getCodecRegistry()).thenReturn(CodecRegistry.DEFAULT);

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

    private static void setUdtField(final UserDefinedType udt, final UdtValue udtValue, final int index, final Object value) throws Throwable {
        // namePath false: as a UDTCodec sets a field (the driver's own exception propagates unchanged).
        final Method method = CassandraExecutor.class.getDeclaredMethod("setUdtField", UserDefinedType.class, UdtValue.class, int.class, Object.class,
                boolean.class);
        method.setAccessible(true);

        try {
            method.invoke(null, udt, udtValue, index, value, false);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static UserDefinedType inner() {
        return new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("inner"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .withField(CqlIdentifier.fromInternal("b"), DataTypes.TEXT)
                .frozen()
                .build();
    }

    /**
     * An empty {@code Map} for a nested UDT is rejected as a {@code Map} with no entry named after a field is, with a
     * {@code CodecNotFoundException} (both were written as that UDT with every field {@code null}, silently): for a nested UDT
     * field, for a UDT element of a list or set field and a UDT value of a map field, in any element position, and as a
     * wrapper's content. (Before that rule, the registry returned the UDT's own codec for an empty map without checking it, so
     * these failed with ClassCastException or IllegalArgumentException.) A {@code Map} with an entry named after a field is that
     * UDT, a field mapped to {@code null} included.
     */
    @Test
    public void testAnEmptyMapForANestedUdtIsRejectedAsAMapNamingNoFieldIs() throws Throwable {
        final UserDefinedType inner = inner();
        final UserDefinedType outer = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer"))
                .withField(CqlIdentifier.fromInternal("n"), inner)
                .withField(CqlIdentifier.fromInternal("l"), DataTypes.listOf(inner))
                .withField(CqlIdentifier.fromInternal("s"), DataTypes.setOf(inner))
                .withField(CqlIdentifier.fromInternal("m"), DataTypes.mapOf(DataTypes.TEXT, inner))
                .build();

        for (final Map<?, ?> noField : List.of(Map.of(), new HashMap<>(), Map.of("c", 5))) {
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), 0, noField));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), 1, List.of(Map.of("a", 1), noField)));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), 1, List.of(noField, Map.of("a", 2))));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), 2, new LinkedHashSet<>(List.of(noField))));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), 3, Map.of("k", noField)));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), 0, Optional.of(noField)));
        }

        final UdtValue value = outer.newValue();
        final Map<String, Object> nullField = new HashMap<>();
        nullField.put("a", null);
        setUdtField(outer, value, 0, nullField);
        assertTrue(value.getUdtValue(0).isNull(0));
        assertTrue(value.getUdtValue(0).isNull(1));

        setUdtField(outer, value, 1, List.of(Map.of("a", 1), nullField));
        final List<UdtValue> list = value.getList(1, UdtValue.class);
        assertEquals(1, list.get(0).getInt(0));
        assertTrue(list.get(1).isNull(0));

        setUdtField(outer, value, 3, Map.of("k", nullField));
        assertTrue(value.getMap(3, String.class, UdtValue.class).get("k").isNull(0));

        // Neighbour: a Map with matching entries.
        setUdtField(outer, value, 0, Map.of("a", 5, "b", "x"));
        assertEquals(5, value.getUdtValue(0).getInt(0));
        assertEquals("x", value.getUdtValue(0).getString(1));

        // Neighbour: empty collections of the field's own kind are set as they are.
        setUdtField(outer, value, 1, List.of());
        assertTrue(value.getList(1, UdtValue.class).isEmpty());
        setUdtField(outer, value, 3, Map.of());
        assertTrue(value.getMap(3, String.class, UdtValue.class).isEmpty());
    }

    /**
     * An empty container of the wrong kind for a collection field is handled as the same container with elements: a Set for a
     * list field and a List for a set field are copied into the field's kind, in iteration order, and a Map for a list or set
     * field, or a List for a map field, fails with {@code CodecNotFoundException}.
     */
    @Test
    public void testAContainerOfTheWrongKindForACollectionField() throws Throwable {
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("u"))
                .withField(CqlIdentifier.fromInternal("lt"), DataTypes.listOf(DataTypes.TEXT))
                .withField(CqlIdentifier.fromInternal("si"), DataTypes.setOf(DataTypes.INT))
                .withField(CqlIdentifier.fromInternal("mt"), DataTypes.mapOf(DataTypes.TEXT, DataTypes.TEXT))
                .withField(CqlIdentifier.fromInternal("lu"), DataTypes.listOf(inner()))
                .build();

        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), 0, new HashMap<>()));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), 1, new HashMap<>()));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), 2, new ArrayList<>()));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), 3, new HashMap<>()));

        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), 2, new ArrayList<>(List.of("x"))));

        final UdtValue copied = udt.newValue();
        setUdtField(udt, copied, 0, new LinkedHashSet<>());
        setUdtField(udt, copied, 1, new ArrayList<>());
        assertTrue(copied.getList(0, String.class).isEmpty());
        assertTrue(copied.getSet(1, Integer.class).isEmpty());
        setUdtField(udt, copied, 0, Optional.of(new LinkedHashSet<>(List.of("y", "x"))));
        setUdtField(udt, copied, 1, new ArrayList<>(List.of(2, 1, 2)));
        assertEquals(List.of("y", "x"), copied.getList(0, String.class));
        assertEquals(List.of(2, 1), new ArrayList<>(copied.getSet(1, Integer.class)));
        setUdtField(udt, copied, 3, new LinkedHashSet<>());
        assertTrue(copied.getList(3, UdtValue.class).isEmpty());

        // The elements must still have the element type.
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), 0, new LinkedHashSet<>(List.of(1))));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), 1, new ArrayList<>(List.of("x"))));

        // Neighbours: empty containers of the field's own kind are set.
        final UdtValue value = udt.newValue();
        setUdtField(udt, value, 0, new ArrayList<>());
        setUdtField(udt, value, 1, new LinkedHashSet<>());
        setUdtField(udt, value, 2, new HashMap<>());
        assertTrue(value.getList(0, String.class).isEmpty());
        assertTrue(value.getSet(1, Integer.class).isEmpty());
        assertTrue(value.getMap(2, String.class, String.class).isEmpty());
    }

    private static Object toBindValue(final Object value, final Class<?> javaClass, final DataType colType) throws Throwable {
        final Method method = CassandraExecutor.class.getDeclaredMethod("toBindValue", Object.class, Class.class, DataType.class, ColumnDefinitions.class,
                Map.class, int.class);
        method.setAccessible(true);

        try {
            return method.invoke(null, value, javaClass, colType, mock(ColumnDefinitions.class), null, 0);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    /**
     * A number bound to a {@code date} or {@code time} column is read as epoch milliseconds, so one that is not a whole number of
     * milliseconds within the {@code long} range is rejected, as for a {@code timestamp} column, instead of being bound truncated,
     * saturated or wrapped (1.5 was bound as the day or time of day of 1 ms).
     */
    @Test
    public void testALossyNumberForADateOrTimeColumnIsRejected() throws Throwable {
        final Object[] lossy = { 1.5, -1.5, 1.5f, new BigDecimal("1.5"), Double.NaN, Double.POSITIVE_INFINITY, 1e300, 0x1p63,
                new BigInteger("18446744073709551617"), new BigDecimal("1e30") };

        for (final Object number : lossy) {
            final IllegalArgumentException dateFailure = assertThrows(IllegalArgumentException.class,
                    () -> toBindValue(number, LocalDate.class, DataTypes.DATE), String.valueOf(number));
            assertTrue(dateFailure.getMessage().contains("of CQL type date without changing it"), dateFailure.getMessage());

            final IllegalArgumentException timeFailure = assertThrows(IllegalArgumentException.class,
                    () -> toBindValue(number, LocalTime.class, DataTypes.TIME), String.valueOf(number));
            assertTrue(timeFailure.getMessage().contains("of CQL type time without changing it"), timeFailure.getMessage());
        }

        // Neighbours: whole numbers of milliseconds within the long range bind as that instant's day or time of day.
        final long millis = 3L * 86_400_000L + 5;
        final java.time.ZonedDateTime zoned = Instant.ofEpochMilli(millis).atZone(ZoneId.systemDefault());

        for (final Object number : new Object[] { millis, (double) millis, new BigDecimal(millis + ".0"), BigInteger.valueOf(millis) }) {
            assertEquals(zoned.toLocalDate(), toBindValue(number, LocalDate.class, DataTypes.DATE), String.valueOf(number));
            assertEquals(zoned.toLocalTime(), toBindValue(number, LocalTime.class, DataTypes.TIME), String.valueOf(number));
        }

        // Neighbour: the timestamp rule is unchanged, and empty text still binds null.
        assertThrows(IllegalArgumentException.class, () -> toBindValue(1.5, Instant.class, DataTypes.TIMESTAMP));
        assertNull(toBindValue("", LocalDate.class, DataTypes.DATE));
        assertNull(toBindValue("", LocalTime.class, DataTypes.TIME));
    }

    /**
     * A value converted for a {@code date} column to a day outside the range a CQL {@code date} holds (an {@code int} count of
     * days since the epoch, -5877641-06-23 to +5881580-07-11) is rejected, as the driver's date codec would store another day
     * (Long.MAX_VALUE ms is +292278994-08-17, stored as -1701532-04-06); a day at either end of the range binds.
     */
    @Test
    public void testADayOutsideTheCqlDateRangeIsRejected() throws Throwable {
        final ZoneId zone = ZoneId.systemDefault();
        final LocalDate maxDay = LocalDate.ofEpochDay(Integer.MAX_VALUE);
        final LocalDate minDay = LocalDate.ofEpochDay(Integer.MIN_VALUE);
        final long firstMillisAfterMax = maxDay.plusDays(1).atStartOfDay(zone).toInstant().toEpochMilli();
        final long firstMillisOfMin = minDay.atStartOfDay(zone).toInstant().toEpochMilli();

        // Last accepted and first rejected, positive and negative.
        assertEquals(maxDay, toBindValue(firstMillisAfterMax - 1, LocalDate.class, DataTypes.DATE));
        assertEquals(minDay, toBindValue(firstMillisOfMin, LocalDate.class, DataTypes.DATE));
        assertEquals(maxDay, toBindValue(BigInteger.valueOf(firstMillisAfterMax - 1), LocalDate.class, DataTypes.DATE));

        for (final Object number : new Object[] { firstMillisAfterMax, firstMillisOfMin - 1, Long.MAX_VALUE, -Long.MAX_VALUE, Long.MIN_VALUE,
                200_000_000_000_000_000L, BigInteger.valueOf(firstMillisAfterMax), (double) (firstMillisAfterMax + 86_400_000L) }) {
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> toBindValue(number, LocalDate.class, DataTypes.DATE),
                    String.valueOf(number));
            assertTrue(failure.getMessage().contains("of CQL type date without changing it"), failure.getMessage());
            assertTrue(failure.getMessage().contains("outside the range of a CQL date (" + minDay + " to " + maxDay + ")"), failure.getMessage());
        }

        // The same day converted from a source other than a number.
        for (final Object source : new Object[] { "+9999999-01-01", Instant.ofEpochMilli(Long.MAX_VALUE), new java.util.Date(Long.MAX_VALUE),
                maxDay.plusDays(1).toString(), minDay.minusDays(1).toString() }) {
            assertThrows(IllegalArgumentException.class, () -> toBindValue(source, LocalDate.class, DataTypes.DATE), String.valueOf(source));
        }

        assertEquals(maxDay, toBindValue(maxDay.toString(), LocalDate.class, DataTypes.DATE));
        assertEquals(minDay, toBindValue(minDay.toString(), LocalDate.class, DataTypes.DATE));

        // Neighbours: such numbers still bind to a time column (its time of day), and to a timestamp column within the long range.
        assertEquals(Instant.ofEpochMilli(Long.MAX_VALUE).atZone(zone).toLocalTime(), toBindValue(Long.MAX_VALUE, LocalTime.class, DataTypes.TIME));
        assertEquals(Instant.ofEpochMilli(Long.MAX_VALUE), toBindValue(Long.MAX_VALUE, Instant.class, DataTypes.TIMESTAMP));
    }

    // A codec for the UDT inner <-> a Map holding its field a under the key "A"; an empty Map is a = -1 (so its use is visible).
    @SuppressWarnings("rawtypes")
    private static final class EmptyAwareInnerMapCodec extends MappingCodec<UdtValue, Map> {
        EmptyAwareInnerMapCodec(final UserDefinedType inner) {
            super(TypeCodecs.udtOf(inner), GenericType.of(Map.class));
        }

        @Override
        protected Map innerToOuter(final UdtValue value) {
            return value == null ? null : new java.util.LinkedHashMap<>(Map.of("A", value.getInt(0)));
        }

        @Override
        protected UdtValue outerToInner(final Map value) {
            return value == null ? null : ((UserDefinedType) getCqlType()).newValue().setInt(0, value.isEmpty() ? -1 : (Integer) value.get("A"));
        }
    }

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

    /**
     * A codec registered for a UDT and a Map still receives an empty Map at every position (a bare field, a wrapper's content, a
     * list element first and later, a set element, a map value, and a Map field of a nested UDT given as a Map, also inside a
     * list), since such a codec accepts the Map; and a codec registered for a list of that UDT and a List receives an empty list.
     */
    @Test
    public void testARegisteredCodecStillReceivesAnEmptyMapOrList() throws Throwable {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix11-empty-map");
        final UserDefinedType inner = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("inner"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .frozen()
                .withAttachmentPoint(attachmentPoint(registry))
                .build();
        registry.register(new EmptyAwareInnerMapCodec(inner));
        final UserDefinedType outer = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer"))
                .withField(CqlIdentifier.fromInternal("n"), inner)
                .withField(CqlIdentifier.fromInternal("l"), DataTypes.listOf(inner))
                .withField(CqlIdentifier.fromInternal("s"), DataTypes.setOf(inner))
                .withField(CqlIdentifier.fromInternal("m"), DataTypes.mapOf(DataTypes.TEXT, inner))
                .frozen()
                .withAttachmentPoint(attachmentPoint(registry))
                .build();
        final UserDefinedType top = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("top"))
                .withField(CqlIdentifier.fromInternal("o"), outer)
                .withField(CqlIdentifier.fromInternal("lo"), DataTypes.listOf(outer))
                .withAttachmentPoint(attachmentPoint(registry))
                .build();

        final UdtValue value = outer.newValue();
        setUdtField(outer, value, 0, Map.of());
        assertEquals(-1, value.getUdtValue(0).getInt(0));
        setUdtField(outer, value, 0, new HashMap<>());
        assertEquals(-1, value.getUdtValue(0).getInt(0));
        setUdtField(outer, value, 0, Optional.of(Map.of()));
        assertEquals(-1, value.getUdtValue(0).getInt(0));

        setUdtField(outer, value, 1, List.of(Map.of(), Map.of("A", 2)));
        assertEquals(List.of(-1, 2), value.getList(1, UdtValue.class).stream().map(u -> u.getInt(0)).toList());
        setUdtField(outer, value, 1, List.of(Map.of("A", 1), Map.of()));
        assertEquals(List.of(1, -1), value.getList(1, UdtValue.class).stream().map(u -> u.getInt(0)).toList());
        setUdtField(outer, value, 1, Optional.of(List.of(Map.of())));
        assertEquals(-1, value.getList(1, UdtValue.class).get(0).getInt(0));

        setUdtField(outer, value, 2, new LinkedHashSet<>(List.of(Map.of())));
        assertEquals(-1, value.getSet(2, UdtValue.class).iterator().next().getInt(0));
        setUdtField(outer, value, 3, Map.of("k", Map.of()));
        assertEquals(-1, value.getMap(3, String.class, UdtValue.class).get("k").getInt(0));

        // Depth 2: the outer UDT given as a Map (no codec for it) is written field by field, and its empty Map reaches the codec.
        final UdtValue topValue = top.newValue();
        setUdtField(top, topValue, 0, Map.of("n", Map.of(), "l", List.of(Map.of())));
        assertEquals(-1, topValue.getUdtValue(0).getUdtValue(0).getInt(0));
        assertEquals(-1, topValue.getUdtValue(0).getList(1, UdtValue.class).get(0).getInt(0));
        setUdtField(top, topValue, 1, List.of(Map.of("n", Map.of())));
        assertEquals(-1, topValue.getList(1, UdtValue.class).get(0).getUdtValue(0).getInt(0));

        // A codec registered for list<frozen<inner>> <-> List<String> receives an empty list.
        final DefaultCodecRegistry listRegistry = new DefaultCodecRegistry("fix11-empty-list");
        final UserDefinedType listInner = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("inner"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .frozen()
                .withAttachmentPoint(attachmentPoint(listRegistry))
                .build();
        listRegistry.register(new MappingCodec<>(TypeCodecs.listOf(TypeCodecs.udtOf(listInner)), GenericType.listOf(String.class)) {
            @Override
            protected List<String> innerToOuter(final List<UdtValue> v) {
                return v == null ? null : v.stream().map(u -> String.valueOf(u.getInt(0))).toList();
            }

            @Override
            protected List<UdtValue> outerToInner(final List<String> v) {
                if (v == null) {
                    return null;
                }

                final List<UdtValue> result = new ArrayList<>();

                for (final String s : v) {
                    result.add(listInner.newValue().setInt(0, Integer.parseInt(s)));
                }

                if (v.isEmpty()) {
                    result.add(listInner.newValue().setInt(0, -9));
                }

                return result;
            }
        });
        final UserDefinedType listOuter = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("list_outer"))
                .withField(CqlIdentifier.fromInternal("l"), DataTypes.listOf(listInner))
                .withAttachmentPoint(attachmentPoint(listRegistry))
                .build();
        final UdtValue listValue = listOuter.newValue();
        setUdtField(listOuter, listValue, 0, List.of());
        assertEquals(-9, listValue.getList(0, UdtValue.class).get(0).getInt(0));
        setUdtField(listOuter, listValue, 0, new ArrayList<>());
        assertEquals(-9, listValue.getList(0, UdtValue.class).get(0).getInt(0));
        setUdtField(listOuter, listValue, 0, List.of("7"));
        assertEquals(7, listValue.getList(0, UdtValue.class).get(0).getInt(0));
    }

    /**
     * The same rule through a statement bind: the bind fails with a message naming the parameter and the column's CQL type.
     */
    @Test
    public void testALossyNumberBoundToADateOrTimeColumnFailsTheBind() {
        try (Fixture fixture = new Fixture(new String[] { "d", "t" }, DataTypes.DATE, DataTypes.TIME)) {
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                    () -> fixture.bind("UPDATE t SET d = ?, t = ? WHERE id = 1", 1.5, 5L));
            assertTrue(failure.getMessage().contains("CQL type date"), failure.getMessage());
            assertThrows(IllegalArgumentException.class, () -> fixture.bind("UPDATE t SET d = ?, t = ? WHERE id = 1", LocalDate.EPOCH, 0.25));

            final Object[] bound = fixture.bind("UPDATE t SET d = ?, t = ? WHERE id = 1", LocalDate.EPOCH, LocalTime.NOON);
            assertEquals(LocalDate.EPOCH, bound[0]);
            assertEquals(LocalTime.NOON, bound[1]);
        }
    }
}
