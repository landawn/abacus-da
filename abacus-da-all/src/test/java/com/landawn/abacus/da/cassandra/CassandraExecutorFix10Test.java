/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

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
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinition;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinitions;
import com.datastax.oss.driver.internal.core.cql.DefaultRow;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.result.ColumnSpec;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.landawn.abacus.util.Dataset;

/**
 * Regression tests for the driver-4 {@link CassandraExecutor}: typed
 * varargs arrays, rows whose column definitions differ from the result set's, a container wrapped for a text UDT field, a
 * {@code byte[]} read into text, and a {@code UDTCodec<Map>} reading a nested UDT as its field map.
 */
public class CassandraExecutorFix10Test {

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

    private static final AttachmentPoint ATTACHMENT = new AttachmentPoint() {
        @Override
        public ProtocolVersion getProtocolVersion() {
            return ProtocolVersion.V4;
        }

        @Override
        public CodecRegistry getCodecRegistry() {
            return CodecRegistry.DEFAULT;
        }
    };

    // Real driver definitions of int / text columns, in the given order ("id" is an int, any other name text).
    private static ColumnDefinitions definitions(final String... names) {
        final List<ColumnDefinition> columns = new ArrayList<>();

        for (int i = 0; i < names.length; i++) {
            final RawType type = RawType.PRIMITIVES.get("id".equals(names[i]) ? ProtocolConstants.DataType.INT : ProtocolConstants.DataType.VARCHAR);
            columns.add(new DefaultColumnDefinition(new ColumnSpec("ks", "t", names[i], i, type), ATTACHMENT));
        }

        return DefaultColumnDefinitions.valueOf(columns);
    }

    // A real driver row of definitions(names) holding values (Integer for "id", String otherwise).
    private static Row row(final ColumnDefinitions definitions, final Object... values) {
        final List<ByteBuffer> data = new ArrayList<>();

        for (final Object value : values) {
            data.add(value instanceof final Integer i ? TypeCodecs.INT.encode(i, ProtocolVersion.V4)
                    : TypeCodecs.TEXT.encode((String) value, ProtocolVersion.V4));
        }

        return new DefaultRow(definitions, data, ATTACHMENT);
    }

    private static ResultSet resultSet(final ColumnDefinitions definitions, final Row... rows) {
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getColumnDefinitions()).thenReturn(definitions);
        when(resultSet.iterator()).thenAnswer(inv -> Arrays.asList(rows).iterator());
        when(resultSet.getAvailableWithoutFetching()).thenReturn(rows.length);
        return resultSet;
    }

    public static class IdName {
        private int id;
        private String name;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    /**
     * A typed array as the varargs array (or as the single parameter) whose values are converted for their columns
     * failed with {@code ArrayStoreException} (an {@code Integer[]} for {@code bigint}/{@code timestamp} columns, a {@code String[]}),
     * because the defensive copy kept the array's component type. The caller's array stays unchanged.
     */
    @Test
    public void testTypedParameterArraysAreConvertedIntoAnObjectArrayCopy() {
        final String query = "UPDATE t SET a = ?, b = ? WHERE k = 1";

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "a", "b" }, DataTypes.BIGINT, DataTypes.TIMESTAMP)) {
            final Integer[] integers = { 1, 2 };
            assertArrayEquals(new Object[] { 1L, Instant.ofEpochMilli(2) }, fixture.bind(query, (Object[]) integers));
            assertArrayEquals(new Integer[] { 1, 2 }, integers);

            final String[] strings = { "1", "2020-01-01T00:00:00Z" };
            final Object[] expected = { 1L, Instant.parse("2020-01-01T00:00:00Z") };
            assertArrayEquals(expected, fixture.bind(query, (Object[]) strings));
            assertArrayEquals(expected, fixture.bind(query, new Object[] { strings }));
            assertArrayEquals(new String[] { "1", "2020-01-01T00:00:00Z" }, strings);

            // Neighbours: an Object[] and a List keep working.
            assertArrayEquals(expected, fixture.bind(query, "1", "2020-01-01T00:00:00Z"));
            assertArrayEquals(expected, fixture.bind(query, List.of("1", "2020-01-01T00:00:00Z")));
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "nums" }, DataTypes.listOf(DataTypes.INT))) {
            final Object[] bound = fixture.bind("UPDATE t SET nums = ?", (Object) new Integer[] { 1 });
            assertEquals(List.of(1), bound[0]);
        }
    }

    /**
     * Doc guard: a value already of a collection column's Java class is bound unchanged, its elements included, so a
     * {@code List<Long>} for a {@code list<int>} column reaches the driver, which has no codec for it.
     */
    @Test
    public void testAListOfAnotherElementTypeIsBoundUnchanged() {
        final List<Long> longs = List.of(1L, 2L);

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "nums", "id" }, DataTypes.listOf(DataTypes.INT), DataTypes.INT)) {
            assertSame(longs, fixture.bind("UPDATE t SET nums = ? WHERE id = ?", longs, 1)[0]);
        }

        assertThrows(CodecNotFoundException.class, () -> CodecRegistry.DEFAULT.codecFor(DataTypes.listOf(DataTypes.INT), longs));
    }

    /**
     * A row whose own definitions differ from the result set's (other order, fewer columns) is read by column name: a
     * reordered row was read under the wrong names (bean target: conversion failure) and a narrower one failed with
     * {@code IndexOutOfBoundsException}. A row with equal definitions keeps the positional read.
     */
    @Test
    public void testExtractDataReadsARowWithOtherDefinitionsByName() {
        final ColumnDefinitions first = definitions("id", "name");
        final Row same = row(definitions("id", "name"), 1, "a");
        final Row reordered = row(definitions("name", "id"), "b", 2);
        final Row narrower = row(definitions("id"), 3);
        final Row wider = row(definitions("extra", "id", "name"), "x", 4, "d");

        final Dataset raw = CassandraExecutor.extractData(resultSet(first, same, reordered, narrower, wider), null);
        assertEquals(List.of("id", "name"), raw.columnNames());
        assertEquals(Arrays.asList(1, 2, 3, 4), raw.getColumn("id"));
        assertEquals(Arrays.asList("a", "b", null, "d"), raw.getColumn("name"));

        final Dataset beans = CassandraExecutor.extractData(resultSet(first, same, reordered, narrower, wider), IdName.class);
        assertEquals(Arrays.asList(1, 2, 3, 4), beans.getColumn("id"));
        assertEquals(Arrays.asList("a", "b", null, "d"), beans.getColumn("name"));
    }

    /**
     * The {@code (ColumnDefinitions, Row)} adapter passes each row's own definitions, not the first row's.
     */
    @Test
    public void testBiFunctionRowMapperGetsEachRowsOwnDefinitions() {
        final Row first = row(definitions("id", "name"), 1, "a");
        final Row second = row(definitions("name", "id"), "b", 2);

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] {}, new DataType[0])) {
            final Function<Row, String> mapper = fixture.executor.createRowMapper((definitions, row) -> row.getString(definitions.firstIndexOf("name")));

            assertEquals("a", mapper.apply(first));
            assertEquals("b", mapper.apply(second));
            assertSame(second.getColumnDefinitions(), fixture.executor.createRowMapper((definitions, row) -> definitions).apply(second));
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

    /**
     * A container no codec accepts for a UDT field (bare or as a wrapper's content) fails with
     * {@code CodecNotFoundException}, the exception setUdtField's fallbacks handle; before the fix the registry's inference failed
     * with {@code ClassCastException} (a List or Map for a text field) or {@code IllegalArgumentException} (a null first element).
     */
    @Test
    public void testAContainerNoCodecAcceptsForAUdtFieldFailsWithCodecNotFound() throws Throwable {
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("u"))
                .withField(CqlIdentifier.fromInternal("t"), DataTypes.TEXT)
                .withField(CqlIdentifier.fromInternal("n"), DataTypes.listOf(DataTypes.INT))
                .withField(CqlIdentifier.fromInternal("ts"), DataTypes.TIMESTAMP)
                .build();

        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), 0, Optional.of(List.of(1))));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), 0, List.of(1)));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), 0, Map.of(1, 2)));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), 1, Arrays.asList(null, 1)));
        assertThrows(CodecNotFoundException.class, () -> setUdtField(udt, udt.newValue(), 2, List.of(1)));

        // Neighbours: values the field takes keep being set.
        final UdtValue value = udt.newValue();
        setUdtField(udt, value, 0, Optional.of("x"));
        setUdtField(udt, value, 1, Optional.of(List.of(1, 2)));
        setUdtField(udt, value, 2, 5L);
        assertEquals("x", value.getString(0));
        assertEquals(List.of(1, 2), value.getList(1, Integer.class));
        assertEquals(Instant.ofEpochMilli(5), value.getInstant(2));
    }

    public static class BlobText {
        private String s;
        private Optional<String> o;
        private List<String> l;
        private byte[] b;
        private ByteBuffer buffer;

        public String getS() {
            return s;
        }

        public void setS(final String s) {
            this.s = s;
        }

        public Optional<String> getO() {
            return o;
        }

        public void setO(final Optional<String> o) {
            this.o = o;
        }

        public List<String> getL() {
            return l;
        }

        public void setL(final List<String> l) {
            this.l = l;
        }

        public byte[] getB() {
            return b;
        }

        public void setB(final byte[] b) {
            this.b = b;
        }

        public ByteBuffer getBuffer() {
            return buffer;
        }

        public void setBuffer(final ByteBuffer buffer) {
            this.buffer = buffer;
        }
    }

    // A row whose every column holds the byte[] {65, 66} (a blob a registered codec decoded), with real definitions.
    private static Row bytesRow(final ColumnDefinitions definitions) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(definitions);
        when(row.size()).thenReturn(definitions.size());
        when(row.getObject(anyInt())).thenAnswer(inv -> new byte[] { 65, 66 });
        return row;
    }

    /**
     * A {@code byte[]} read into a text target is its base64 text, as a {@code ByteBuffer} blob is; before the fix it
     * was {@code N.convert}'s array text {@code "[65, 66]"} for a String, {@code Optional<String>} and {@code List<String>}
     * property (toEntity, extractData) and a String single-value target. A byte[] property keeps the bytes, a ByteBuffer one a
     * buffer of them.
     */
    @Test
    public void testAByteArrayReadIntoTextIsItsBase64() {
        final ColumnDefinitions definitions = definitions("s", "o", "l", "b", "buffer");
        final Row row = bytesRow(definitions);

        final BlobText entity = CassandraExecutor.toEntity(row, BlobText.class);
        assertEquals("QUI=", entity.getS());
        assertEquals(Optional.of("QUI="), entity.getO());
        assertEquals(List.of("QUI="), entity.getL());
        assertArrayEquals(new byte[] { 65, 66 }, entity.getB());
        assertEquals(ByteBuffer.wrap(new byte[] { 65, 66 }), entity.getBuffer());

        final Dataset dataset = CassandraExecutor.extractData(resultSet(definitions, row), BlobText.class);
        assertEquals("QUI=", dataset.getColumn("s").get(0));
        assertEquals(Optional.of("QUI="), dataset.getColumn("o").get(0));
        assertEquals(List.of("QUI="), dataset.getColumn("l").get(0));
        assertArrayEquals(new byte[] { 65, 66 }, (byte[]) dataset.getColumn("b").get(0));

        final Row single = bytesRow(definitions("s"));
        assertEquals("QUI=", CassandraExecutor.toList(resultSet(definitions("s"), single), String.class).get(0));
        assertEquals(new StringBuilder("QUI=").toString(),
                CassandraExecutor.toList(resultSet(definitions("s"), single), StringBuilder.class).get(0).toString());
        assertArrayEquals(new byte[] { 65, 66 }, CassandraExecutor.toList(resultSet(definitions("s"), single), byte[].class).get(0));
    }

    /**
     * Guard: a byte[] BOUND to a text column keeps N.convert's text, which a text column read into a byte[] parses back.
     */
    @Test
    public void testAByteArrayBoundToATextColumnKeepsItsArrayText() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "s", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            assertEquals("[65, 66]", fixture.bind("UPDATE t SET s = ? WHERE id = ?", new byte[] { 65, 66 }, 1)[0]);
        }
    }

    /**
     * Driver-4 twin: a {@code UDTCodec<Map>} reads a nested UDT, also one in a collection field, as its own field map,
     * as a {@code Map<String, Object>} property of that UDT holds it (before the fix: the raw {@code UdtValue}), and writes such
     * a map back as that UDT.
     */
    @Test
    @SuppressWarnings("rawtypes")
    public void testUdtCodecMapReadsNestedUdtsAsFieldMapsAndWritesThemBack() {
        final UserDefinedType inner = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("inner"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .build();
        final UserDefinedType outer = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer"))
                .withField(CqlIdentifier.fromInternal("n"), DataTypes.INT)
                .withField(CqlIdentifier.fromInternal("in"), inner)
                .withField(CqlIdentifier.fromInternal("items"), DataTypes.listOf(inner, true))
                .build();
        final UdtValue value = outer.newValue()
                .setInt(0, 1)
                .setUdtValue(1, inner.newValue().setInt(0, 9))
                .setList(2, List.of(inner.newValue().setInt(0, 7), inner.newValue().setInt(0, 8)), UdtValue.class);

        final CassandraExecutor.UDTCodec<Map> codec = CassandraExecutor.UDTCodec.create(outer, Map.class);
        final Map<?, ?> map = codec.deserialize(value);

        assertEquals(1, map.get("n"));
        assertInstanceOf(LinkedHashMap.class, map.get("in"));
        assertEquals(Map.of("a", 9), map.get("in"));
        assertEquals(List.of(Map.of("a", 7), Map.of("a", 8)), map.get("items"));

        // Same as the unregistered path (a Map<String, Object> read of the UDT).
        final Object struct = invokeToStructValue(value);
        assertEquals(struct, map);

        final UdtValue written = codec.serialize(map);
        assertEquals(1, written.getInt(0));
        assertEquals(9, written.getUdtValue(1).getInt(0));
        assertEquals(2, written.getList(2, UdtValue.class).size());
        assertEquals(8, written.getList(2, UdtValue.class).get(1).getInt(0));

        // Neighbour: a raw UdtValue in the map is written as is, a missing nested entry as null.
        final Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("n", 2);
        raw.put("in", inner.newValue().setInt(0, 3));
        final UdtValue rawWritten = codec.serialize(raw);
        assertEquals(3, rawWritten.getUdtValue(1).getInt(0));
        assertTrue(rawWritten.isNull(2));
    }

    private static Object invokeToStructValue(final Object value) {
        try {
            final Method method = CassandraExecutor.class.getDeclaredMethod("toStructValue", com.landawn.abacus.type.Type.class, Object.class);
            method.setAccessible(true);
            return method.invoke(null, com.landawn.abacus.type.TypeFactory.getType("Map<String, Object>"), value);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * Guard of the documented behaviour: a scalar no codec accepts is looked up in the registry on every
     * bind, so a codec registered after a miss applies at once (no miss is cached for a scalar).
     */
    @Test
    public void testAScalarCodecRegisteredAfterAMissAppliesAtOnce() {
        final com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry registry = new com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry(
                "fix10-scalar");

        try (Fixture fixture = new Fixture(registry, new String[] { "s", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            final java.time.DayOfWeek day = java.time.DayOfWeek.MONDAY;
            assertEquals("MONDAY", fixture.bind("UPDATE t SET s = ? WHERE id = ?", day, 1)[0]);

            registry.register(new CassandraExecutor.StringCodec<>(java.time.DayOfWeek.class) {
            });

            assertSame(day, fixture.bind("UPDATE t SET s = ? WHERE id = ?", day, 1)[0]);
        }
    }

    // The executor a ScopeProbe setter calls while being mapped, and the values each nested bind received.
    private static volatile CassandraExecutor nestedExecutor;
    private static final List<Object[]> NESTED_BINDS = new java.util.concurrent.CopyOnWriteArrayList<>();

    public static class ScopeProbe {
        private int id;
        // Not named after the property, so the property is set through its setter (abacus sets a same-named field directly).
        private String text;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public String getName() {
            return text;
        }

        public void setName(final String name) {
            // A setter that runs a query of its own with a positional parameter List while its row is being mapped.
            nestedExecutor.execute("SELECT * FROM other WHERE a = ? AND b = ?", List.of(1, 2));
            this.text = name;
        }
    }

    /**
     * Sync twins: findFirst, queryForSingleValue and queryForSingleNonNull map the row outside the
     * positional-SP scope, so a setter (converter, codec) that calls the executor with a parameter List while the row is mapped
     * gets that List unpacked into its two values; inside the scope it was bound as one value ("Too many/Not enough parameters").
     */
    @Test
    public void testRowMappingOfConditionQueriesRunsOutsideThePositionalSpScope() {
        final CqlSession session = mock(CqlSession.class);
        final DriverContext context = mock(DriverContext.class);
        when(session.getContext()).thenReturn(context);
        when(context.getCodecRegistry()).thenReturn(CodecRegistry.DEFAULT);
        when(session.prepare(anyString())).thenAnswer(inv -> {
            final String cql = inv.getArgument(0);
            final int markers = (int) cql.chars().filter(c -> c == '?').count();
            final PreparedStatement prepared = mock(PreparedStatement.class);
            final ColumnDefinitions variables = mock(ColumnDefinitions.class);
            when(variables.size()).thenReturn(markers);

            for (int i = 0; i < markers; i++) {
                final ColumnDefinition variable = mock(ColumnDefinition.class);
                when(variables.get(i)).thenReturn(variable);
                when(variable.getName()).thenReturn(CqlIdentifier.fromInternal("v" + i));
                when(variable.getType()).thenReturn(DataTypes.INT);
            }

            when(prepared.getVariableDefinitions()).thenReturn(variables);
            when(prepared.bind(any(Object[].class))).thenAnswer(bindInv -> {
                if (cql.contains("other")) {
                    NESTED_BINDS.add(((Object[]) bindInv.getRawArguments()[0]).clone());
                }

                return mock(BoundStatement.class);
            });
            return prepared;
        });

        final ResultSet rows = mock(ResultSet.class);
        when(rows.one()).thenAnswer(inv -> row(definitions("id", "name"), 1, "x"));
        // A text column holding a ScopeProbe's JSON, which the value conversion reads through the setters.
        final ResultSet values = mock(ResultSet.class);
        when(values.one()).thenAnswer(inv -> row(definitions("name"), "{\"id\": 2, \"name\": \"y\"}"));
        final java.util.concurrent.atomic.AtomicReference<ResultSet> result = new java.util.concurrent.atomic.AtomicReference<>(rows);
        when(session.execute(any(Statement.class))).thenAnswer(inv -> result.get());

        final CassandraExecutor executor = new CassandraExecutor(session);

        try {
            nestedExecutor = executor;
            NESTED_BINDS.clear();

            assertEquals("x", executor.findFirst(ScopeProbe.class, com.landawn.abacus.query.Filters.eq("id", 1)).get().getName());
            assertEquals(1, NESTED_BINDS.size());
            assertArrayEquals(new Object[] { 1, 2 }, NESTED_BINDS.get(0));

            NESTED_BINDS.clear();
            assertEquals("x", executor.findFirst(ScopeProbe.class, List.of("id", "name"), com.landawn.abacus.query.Filters.eq("id", 1)).get().getName());
            assertArrayEquals(new Object[] { 1, 2 }, NESTED_BINDS.get(0));

            result.set(values);
            NESTED_BINDS.clear();
            assertEquals("y",
                    executor.queryForSingleValue(ScopeProbe.class, ScopeProbe.class, "name", com.landawn.abacus.query.Filters.eq("id", 1)).get().getName());
            assertArrayEquals(new Object[] { 1, 2 }, NESTED_BINDS.get(0));

            NESTED_BINDS.clear();
            assertEquals("y",
                    executor.queryForSingleNonNull(ScopeProbe.class, ScopeProbe.class, "name", com.landawn.abacus.query.Filters.eq("id", 1)).get().getName());
            assertArrayEquals(new Object[] { 1, 2 }, NESTED_BINDS.get(0));
        } finally {
            nestedExecutor = null;
            executor.close();
        }
    }

    // A codec for the UDT inner <-> a Map holding its field a under the key "A", plus 1000 (so its use is visible).
    @SuppressWarnings("rawtypes")
    private static final class InnerMapCodec extends com.datastax.oss.driver.api.core.type.codec.MappingCodec<UdtValue, Map> {
        InnerMapCodec(final UserDefinedType inner) {
            super(TypeCodecs.udtOf(inner), com.datastax.oss.driver.api.core.type.reflect.GenericType.of(Map.class));
        }

        @Override
        protected Map innerToOuter(final UdtValue value) {
            return value == null ? null : new LinkedHashMap<>(Map.of("A", value.getInt(0)));
        }

        @Override
        protected UdtValue outerToInner(final Map value) {
            return value == null ? null : ((UserDefinedType) getCqlType()).newValue().setInt(0, ((Integer) value.get("A")) + 1000);
        }
    }

    /**
     * A codec registered for a UDT and a Map encodes a Map element, key or value of a collection field of that UDT, as it encodes
     * a Map for a plain field of it; before this change the field-by-field rule wrote such an element ({A=5}) as a UDT whose
     * field a is NULL, silently, and earlier versions failed with ClassCastException. Without such a codec the field-by-field
     * rule still applies.
     */
    @Test
    public void testARegisteredMapCodecEncodesUdtElementsOfCollectionFields() throws Throwable {
        final com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry registry = new com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry(
                "fix10-udt-map");
        final AttachmentPoint attachmentPoint = new AttachmentPoint() {
            @Override
            public ProtocolVersion getProtocolVersion() {
                return ProtocolVersion.V4;
            }

            @Override
            public CodecRegistry getCodecRegistry() {
                return registry;
            }
        };
        final UserDefinedType inner = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("inner"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .frozen()
                .withAttachmentPoint(attachmentPoint)
                .build();
        registry.register(new InnerMapCodec(inner));
        final UserDefinedType outer = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer"))
                .withField(CqlIdentifier.fromInternal("in"), inner)
                .withField(CqlIdentifier.fromInternal("lst"), DataTypes.listOf(inner))
                .withField(CqlIdentifier.fromInternal("mv"), DataTypes.mapOf(DataTypes.TEXT, inner))
                .withField(CqlIdentifier.fromInternal("st"), DataTypes.setOf(inner))
                .withAttachmentPoint(attachmentPoint)
                .build();

        final UdtValue value = outer.newValue();
        setUdtField(outer, value, 0, Map.of("A", 4));
        setUdtField(outer, value, 1, List.of(Map.of("A", 5)));
        setUdtField(outer, value, 2, Map.of("k", Map.of("A", 6)));
        setUdtField(outer, value, 3, java.util.Set.of(Map.of("A", 7)));

        assertEquals(1004, value.getUdtValue(0).getInt(0));
        assertEquals(1005, value.getList(1, UdtValue.class).get(0).getInt(0));
        assertEquals(1006, value.getMap(2, String.class, UdtValue.class).get("k").getInt(0));
        assertEquals(1007, value.getSet(3, UdtValue.class).iterator().next().getInt(0));

        // Neighbour: without a registered codec the entries named after the fields are written.
        final UserDefinedType plainInner = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("plain_inner"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .frozen()
                .build();
        final UserDefinedType plainOuter = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("plain_outer"))
                .withField(CqlIdentifier.fromInternal("lst"), DataTypes.listOf(plainInner))
                .build();
        final UdtValue plain = plainOuter.newValue();
        setUdtField(plainOuter, plain, 0, List.of(Map.of("a", 5)));
        assertEquals(5, plain.getList(0, UdtValue.class).get(0).getInt(0));
    }
}
