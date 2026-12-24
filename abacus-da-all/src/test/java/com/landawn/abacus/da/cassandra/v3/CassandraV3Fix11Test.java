/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;

/**
 * Guards of the driver-3 {@link CassandraExecutor} for the rules the 4.x executor follows: an empty {@code Map} for a nested UDT
 * is rejected as a {@code Map} naming no field is, in any position, an empty container of the wrong kind for a UDT field is handled as the same
 * container with elements is, and a number that is not a whole number for a {@code date} or {@code time} column is never bound
 * changed.
 */
public class CassandraV3Fix11Test {

    private static UserType userType(final CodecRegistry registry, final String name, final Object... namesAndTypes) throws Exception {
        final var fieldConstructor = UserType.Field.class.getDeclaredConstructor(String.class, DataType.class);
        fieldConstructor.setAccessible(true);
        final List<UserType.Field> fields = new ArrayList<>();

        for (int i = 0; i < namesAndTypes.length; i += 2) {
            fields.add(fieldConstructor.newInstance(namesAndTypes[i], namesAndTypes[i + 1]));
        }

        final var typeConstructor = UserType.class.getDeclaredConstructor(String.class, String.class, boolean.class, Collection.class, ProtocolVersion.class,
                CodecRegistry.class);
        typeConstructor.setAccessible(true);

        return typeConstructor.newInstance("ks", name, false, fields, ProtocolVersion.V4, registry);
    }

    private static void setUdtField(final UserType udt, final UDTValue value, final String field, final Object fieldValue) throws Throwable {
        // namePath false: as a UDTCodec sets a field (the driver's own exception propagates unchanged).
        final Method method = CassandraExecutor.class.getDeclaredMethod("setUdtField", UDTValue.class, int.class, DataType.class, Object.class, boolean.class);
        method.setAccessible(true);

        try {
            method.invoke(null, value, udt.getFieldNames().stream().toList().indexOf(field), udt.getFieldType(field), fieldValue, false);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    /**
     * An empty {@code Map} for a nested UDT field, and for a UDT element of a list or set field or a UDT value of a map field in
     * any position, is rejected as a {@code Map} with no entry named after a field is, with a {@code CodecNotFoundException} (both
     * were written as that UDT with every field {@code null}, silently). A {@code Map} with a field mapped to {@code null} is that
     * UDT with every field {@code null}.
     */
    @Test
    public void testAnEmptyMapForANestedUdtIsRejectedAsAMapNamingNoFieldIs() throws Throwable {
        final CodecRegistry registry = new CodecRegistry();
        final UserType inner = userType(registry, "inner", "a", DataType.cint());
        final UserType outer = userType(registry, "outer", "n", inner, "l", DataType.list(inner, true), "s", DataType.set(inner, true), "m",
                DataType.map(DataType.text(), inner, true));

        for (final Map<?, ?> noField : List.of(Map.of(), new HashMap<>(), Map.of("A", 1))) {
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), "n", noField));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), "l", List.of(noField, Map.of("a", 1))));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), "l", List.of(Map.of("a", 1), noField)));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), "s", new LinkedHashSet<>(List.of(noField))));
            assertThrows(CodecNotFoundException.class, () -> setUdtField(outer, outer.newValue(), "m", Map.of("k", noField)));
        }

        final Map<String, Object> nullField = new HashMap<>();
        nullField.put("a", null);
        final UDTValue value = outer.newValue();
        setUdtField(outer, value, "n", nullField);
        assertTrue(value.getUDTValue("n").isNull("a"));

        setUdtField(outer, value, "l", List.of(nullField, Map.of("a", 1)));
        assertTrue(value.getList("l", UDTValue.class).get(0).isNull("a"));
        assertEquals(1, value.getList("l", UDTValue.class).get(1).getInt("a"));

        setUdtField(outer, value, "s", new LinkedHashSet<>(List.of(nullField)));
        assertTrue(value.getSet("s", UDTValue.class).iterator().next().isNull("a"));

        setUdtField(outer, value, "m", Map.of("k", nullField));
        assertTrue(value.getMap("m", String.class, UDTValue.class).get("k").isNull("a"));
    }

    /**
     * An empty container of the wrong kind for a collection field is handled as the same container with elements: a Set for a
     * list field and a List for a set field are copied into the field's kind, and a Map for a list or set field, or a List for a
     * map field, fails with {@code CodecNotFoundException}.
     */
    @Test
    public void testAnEmptyContainerOfTheWrongKindForACollectionField() throws Throwable {
        final UserType udt = userType(new CodecRegistry(), "u", "lt", DataType.list(DataType.text()), "si", DataType.set(DataType.cint()), "mt",
                DataType.map(DataType.text(), DataType.text()));

        final UDTValue value = udt.newValue();
        setUdtField(udt, value, "lt", new LinkedHashSet<>());
        setUdtField(udt, value, "si", new ArrayList<>());
        assertTrue(value.getList("lt", String.class).isEmpty());
        assertTrue(value.getSet("si", Integer.class).isEmpty());

        setUdtField(udt, value, "lt", new LinkedHashSet<>(List.of("x")));
        assertEquals(List.of("x"), value.getList("lt", String.class));

        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), "lt", new HashMap<>()));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), "si", new HashMap<>()));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), "mt", new ArrayList<>()));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), "mt", new ArrayList<>(List.of("x"))));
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
     * A whole number for a {@code date} column is the day of those epoch milliseconds; a fractional number for it or for a
     * {@code time} column (a {@code Long} of nanoseconds) is rejected, not bound changed.
     */
    @Test
    public void testANumberForADateOrTimeColumnIsNeverBoundChanged() throws Throwable {
        final Class<?> dateClass = com.datastax.driver.core.LocalDate.class;

        for (final Object number : new Object[] { 1.5, Double.NaN, Double.POSITIVE_INFINITY }) {
            assertThrows(IllegalArgumentException.class, () -> toBindValue(number, dateClass, DataType.date()), String.valueOf(number));
        }

        final java.time.LocalDate day = java.time.Instant.ofEpochMilli(86_400_000L).atZone(java.time.ZoneId.systemDefault()).toLocalDate();
        assertEquals(com.datastax.driver.core.LocalDate.fromDaysSinceEpoch((int) day.toEpochDay()), toBindValue(86_400_000L, dateClass, DataType.date()));

        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> toBindValue(1.5, Long.class, DataType.time()));
        assertTrue(failure.getMessage().contains("of CQL type time without changing it"), failure.getMessage());
        assertEquals(5L, toBindValue(5, Long.class, DataType.time()));
    }
}
