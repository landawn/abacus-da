/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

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
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import org.junit.jupiter.api.Test;
import org.mockito.Answers;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.Configuration;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ProtocolOptions;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.landawn.abacus.util.Dataset;

/**
 * Regression tests for the driver-3 {@link CassandraExecutor}:
 * typed varargs arrays, rows whose column definitions differ from the result set's, a {@code byte[]} read into text, and a
 * {@code UDTCodec<Map>} reading time and nested UDT fields as the unregistered path does and writing them back.
 */
public class CassandraV3Fix10Test {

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

    private static ColumnDefinitions definitions(final String... names) {
        final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            when(definitions.getName(i)).thenReturn(names[i]);
            when(definitions.getType(i)).thenReturn("id".equals(names[i]) ? DataType.cint() : DataType.varchar());
        }

        return definitions;
    }

    private static Row row(final ColumnDefinitions definitions, final Object... values) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(definitions);

        for (int i = 0; i < values.length; i++) {
            when(row.getObject(i)).thenReturn(values[i]);
        }

        when(row.getObject(values.length)).thenThrow(new IndexOutOfBoundsException(String.valueOf(values.length)));

        return row;
    }

    private static ResultSet resultSet(final ColumnDefinitions definitions, final Row... rows) {
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getColumnDefinitions()).thenReturn(definitions);
        when(resultSet.iterator()).thenAnswer(inv -> Arrays.asList(rows).iterator());
        when(resultSet.getAvailableWithoutFetching()).thenReturn(rows.length);
        return resultSet;
    }

    private static UserType userType(final String name, final Object... namesAndTypes) throws Exception {
        return userType(new CodecRegistry(), name, namesAndTypes);
    }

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
     * Driver-3 twin: a typed array as the varargs array (or as the single parameter) whose values are converted for
     * their columns failed with {@code ArrayStoreException}. The caller's array stays unchanged.
     */
    @Test
    public void testTypedParameterArraysAreConvertedIntoAnObjectArrayCopy() {
        final String query = "UPDATE t SET a = ?, b = ? WHERE k = 1";

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "a", "b" }, DataType.bigint(), DataType.timestamp())) {
            final Integer[] integers = { 1, 2 };
            assertArrayEquals(new Object[] { 1L, new Date(2) }, fixture.bind(query, (Object[]) integers));
            assertArrayEquals(new Integer[] { 1, 2 }, integers);
        }

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "a", "b" }, DataType.bigint(), DataType.bigint())) {
            final String[] strings = { "1", "5" };
            assertArrayEquals(new Object[] { 1L, 5L }, fixture.bind(query, (Object[]) strings));
            assertArrayEquals(new Object[] { 1L, 5L }, fixture.bind(query, new Object[] { strings }));
            assertArrayEquals(new String[] { "1", "5" }, strings);

            // Neighbours: an Object[] and a List keep working.
            assertArrayEquals(new Object[] { 1L, 5L }, fixture.bind(query, "1", "5"));
            assertArrayEquals(new Object[] { 1L, 5L }, fixture.bind(query, List.of("1", "5")));
        }

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "nums" }, DataType.list(DataType.cint()))) {
            assertEquals(List.of(1), fixture.bind("UPDATE t SET nums = ?", (Object) new Integer[] { 1 })[0]);
        }
    }

    /**
     * Doc guard: a value already of a collection column's Java class is bound unchanged, its elements included, so a
     * {@code List<Long>} for a {@code list<int>} column reaches the driver, which has no codec for it.
     */
    @Test
    public void testAListOfAnotherElementTypeIsBoundUnchanged() {
        final List<Long> longs = List.of(1L, 2L);

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "nums", "id" }, DataType.list(DataType.cint()), DataType.cint())) {
            assertSame(longs, fixture.bind("UPDATE t SET nums = ? WHERE id = ?", longs, 1)[0]);
        }

        assertThrows(CodecNotFoundException.class, () -> new CodecRegistry().codecFor(DataType.list(DataType.cint()), longs));
    }

    /**
     * Driver-3 twin: a row whose definitions are not the result set's (other order, fewer or more columns) is read
     * by column name: a reordered row was read under the wrong names (bean target: conversion failure) and a narrower one failed
     * with {@code IndexOutOfBoundsException}. A row with the result set's definitions, or without any, is read by position.
     */
    @Test
    public void testExtractDataReadsARowWithOtherDefinitionsByName() {
        final ColumnDefinitions first = definitions("id", "name");
        final Row same = row(first, 1, "a");
        final Row reordered = row(definitions("name", "id"), "b", 2);
        final Row narrower = row(definitions("id"), 3);
        final Row wider = row(definitions("extra", "id", "name"), "x", 4, "d");
        final Row undefined = row(null, 5, "e");

        final Dataset raw = CassandraExecutor.extractData(resultSet(first, same, reordered, narrower, wider, undefined), null);
        assertEquals(List.of("id", "name"), raw.columnNames());
        assertEquals(Arrays.asList(1, 2, 3, 4, 5), raw.getColumn("id"));
        assertEquals(Arrays.asList("a", "b", null, "d", "e"), raw.getColumn("name"));

        final Dataset beans = CassandraExecutor.extractData(resultSet(first, same, reordered, narrower, wider, undefined), IdName.class);
        assertEquals(Arrays.asList(1, 2, 3, 4, 5), beans.getColumn("id"));
        assertEquals(Arrays.asList("a", "b", null, "d", "e"), beans.getColumn("name"));
    }

    /**
     * Driver-3 twin: the {@code (ColumnDefinitions, Row)} adapter passes each row's own definitions.
     */
    @Test
    public void testBiFunctionRowMapperGetsEachRowsOwnDefinitions() {
        final Row first = row(definitions("id", "name"), 1, "a");
        final Row second = row(definitions("name", "id"), "b", 2);

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] {}, new DataType[0])) {
            final Function<Row, ColumnDefinitions> mapper = fixture.executor.createRowMapper((definitions, row) -> definitions);

            assertSame(first.getColumnDefinitions(), mapper.apply(first));
            assertSame(second.getColumnDefinitions(), mapper.apply(second));
        }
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

    // A row whose every column holds the byte[] {65, 66} (a blob a registered codec decoded).
    private static Row bytesRow(final ColumnDefinitions definitions) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(definitions);
        when(row.getObject(anyInt())).thenAnswer(inv -> new byte[] { 65, 66 });
        return row;
    }

    private static ColumnDefinitions blobDefinitions(final String... names) {
        final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            when(definitions.getName(i)).thenReturn(names[i]);
            when(definitions.getType(i)).thenReturn(DataType.custom("x.Bytes"));
        }

        return definitions;
    }

    /**
     * Driver-3 twin: a {@code byte[]} read into a text target is its base64 text, as a {@code ByteBuffer} blob is;
     * before the fix it was {@code N.convert}'s array text {@code "[65, 66]"}. A byte[] property keeps the bytes, a ByteBuffer one
     * a buffer of them.
     */
    @Test
    public void testAByteArrayReadIntoTextIsItsBase64() {
        final ColumnDefinitions definitions = blobDefinitions("s", "o", "l", "b", "buffer");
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

        final ColumnDefinitions one = blobDefinitions("s");
        assertEquals("QUI=", CassandraExecutor.toList(resultSet(one, bytesRow(one)), String.class).get(0));
        assertEquals("QUI=", CassandraExecutor.toList(resultSet(one, bytesRow(one)), StringBuilder.class).get(0).toString());
        assertArrayEquals(new byte[] { 65, 66 }, CassandraExecutor.toList(resultSet(one, bytesRow(one)), byte[].class).get(0));
    }

    /**
     * Guard: a byte[] BOUND to a text column keeps N.convert's text, which a text column read into a byte[] parses back.
     */
    @Test
    public void testAByteArrayBoundToATextColumnKeepsItsArrayText() {
        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "s", "id" }, DataType.varchar(), DataType.cint())) {
            assertEquals("[65, 66]", fixture.bind("UPDATE t SET s = ? WHERE id = ?", new byte[] { 65, 66 }, 1)[0]);
        }
    }

    private static Object toMapStruct(final Object value) throws Exception {
        final Method method = CassandraExecutor.class.getDeclaredMethod("toStructValue", com.landawn.abacus.type.Type.class, Object.class);
        method.setAccessible(true);
        return method.invoke(null, com.landawn.abacus.type.TypeFactory.getType("Map<String, Object>"), value);
    }

    /**
     * A registered {@code UDTCodec<Map>} reads a UDT as a {@code Map<String, Object>} property of it holds it: a time
     * field (and the times of a {@code list<time>} field) as {@code LocalTime}s, a nested UDT (also one in a collection field) as
     * its field map; before the fix it kept the raw driver values ({@code Long} nanoseconds, {@code UDTValue}). Its serialize
     * writes those forms back as the same driver values.
     */
    @Test
    @SuppressWarnings("rawtypes")
    public void testUdtCodecMapReadsLikeTheUnregisteredPathAndWritesItBack() throws Throwable {
        final UserType inner = userType("inner", "a", DataType.cint());
        final UserType outer = userType("outer", "n", DataType.cint(), "t", DataType.time(), "in", inner, "tl", DataType.list(DataType.time()), "items",
                DataType.list(inner, true));
        final long nanos = LocalTime.of(1, 2, 3).toNanoOfDay();
        final UDTValue value = outer.newValue()
                .setInt(0, 1)
                .setTime(1, nanos)
                .setUDTValue(2, inner.newValue().setInt(0, 9))
                .setList(3, List.of(nanos))
                .setList(4, List.of(inner.newValue().setInt(0, 7)));

        final CassandraExecutor.UDTCodec<Map> codec = CassandraExecutor.UDTCodec.create(outer, Map.class);
        final Map<?, ?> map = codec.deserialize(value);

        assertEquals(1, map.get("n"));
        assertEquals(LocalTime.of(1, 2, 3), map.get("t"));
        assertInstanceOf(LinkedHashMap.class, map.get("in"));
        assertEquals(Map.of("a", 9), map.get("in"));
        assertEquals(List.of(LocalTime.of(1, 2, 3)), map.get("tl"));
        assertEquals(List.of(Map.of("a", 7)), map.get("items"));
        assertEquals(toMapStruct(value), map);

        final UDTValue written = codec.serialize(map);
        assertEquals(1, written.getInt(0));
        assertEquals(nanos, written.getTime(1));
        assertEquals(9, written.getUDTValue(2).getInt(0));
        assertEquals(List.of(nanos), written.getList(3, Long.class));
        assertEquals(7, written.getList(4, UDTValue.class).get(0).getInt(0));

        // Neighbours: the raw driver values keep being written as they are.
        final Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("t", nanos);
        raw.put("in", inner.newValue().setInt(0, 3));
        raw.put("tl", List.of(nanos));
        raw.put("items", List.of(inner.newValue().setInt(0, 4)));
        final UDTValue rawWritten = codec.serialize(raw);
        assertEquals(nanos, rawWritten.getTime(1));
        assertEquals(3, rawWritten.getUDTValue(2).getInt(0));
        assertEquals(List.of(nanos), rawWritten.getList(3, Long.class));
        assertEquals(4, rawWritten.getList(4, UDTValue.class).get(0).getInt(0));
        assertTrue(rawWritten.isNull(0));
    }

    /**
     * Driver-3 twin, guard: a container no codec accepts for a UDT field fails with {@code CodecNotFoundException}
     * (the driver 3 registry reports these as that exception already; the translation is a guard).
     */
    @Test
    public void testAContainerNoCodecAcceptsForAUdtFieldFailsWithCodecNotFound() throws Throwable {
        final UserType udt = userType("u", "t", DataType.text(), "ts", DataType.timestamp());
        // namePath false: as a UDTCodec sets a field (the driver's own exception propagates unchanged).
        final Method method = CassandraExecutor.class.getDeclaredMethod("setUdtField", UDTValue.class, int.class, DataType.class, Object.class, boolean.class);
        method.setAccessible(true);

        for (final Object value : new Object[] { Optional.of(List.of(1)), List.of(1), Map.of(1, 2) }) {
            final Throwable thrown = assertThrows(InvocationTargetException.class, () -> method.invoke(null, udt.newValue(), 0, DataType.text(), value, false));
            assertInstanceOf(CodecNotFoundException.class, thrown.getCause());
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
     * Driver-3 sync twins: findFirst, queryForSingleValue and queryForSingleNonNull map the row
     * outside the positional-SP scope, so a setter (converter, codec) that calls the executor with a parameter List while the row
     * is mapped gets that List unpacked into its two values; inside the scope it was bound as one value.
     */
    @Test
    public void testRowMappingOfConditionQueriesRunsOutsideThePositionalSpScope() {
        final Session session = mock(Session.class);
        final Cluster cluster = mock(Cluster.class);
        final Configuration configuration = mock(Configuration.class);
        final ProtocolOptions protocolOptions = mock(ProtocolOptions.class);
        when(session.init()).thenReturn(session);
        when(session.getCluster()).thenReturn(cluster);
        when(cluster.getConfiguration()).thenReturn(configuration);
        when(configuration.getCodecRegistry()).thenReturn(new CodecRegistry());
        when(configuration.getProtocolOptions()).thenReturn(protocolOptions);
        when(protocolOptions.getProtocolVersion()).thenReturn(ProtocolVersion.V4);
        when(session.prepare(anyString())).thenAnswer(inv -> {
            final String cql = inv.getArgument(0);
            final int markers = (int) cql.chars().filter(c -> c == '?').count();
            final PreparedStatement prepared = mock(PreparedStatement.class);
            final ColumnDefinitions variables = mock(ColumnDefinitions.class);
            when(prepared.getVariables()).thenReturn(variables);
            when(variables.size()).thenReturn(markers);

            for (int i = 0; i < markers; i++) {
                when(variables.getType(i)).thenReturn(DataType.cint());
                when(variables.getName(i)).thenReturn("v" + i);
            }

            when(prepared.bind(any(Object[].class))).thenAnswer(bindInv -> {
                if (cql.contains("other")) {
                    NESTED_BINDS.add(((Object[]) bindInv.getRawArguments()[0]).clone());
                }

                return mock(BoundStatement.class, Answers.RETURNS_SELF);
            });
            return prepared;
        });

        final ResultSet rows = mock(ResultSet.class);
        when(rows.one()).thenAnswer(inv -> row(definitions("id", "name"), 1, "x"));
        // A text column holding a ScopeProbe's JSON, which the value conversion reads through the setters.
        final ResultSet values = mock(ResultSet.class);
        when(values.one()).thenAnswer(inv -> row(definitions("name"), "{\"id\": 2, \"name\": \"y\"}"));
        final java.util.concurrent.atomic.AtomicReference<ResultSet> result = new java.util.concurrent.atomic.AtomicReference<>(rows);
        when(session.execute(any(com.datastax.driver.core.Statement.class))).thenAnswer(inv -> result.get());

        final CassandraExecutor executor = new CassandraExecutor(session, null);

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
    private static final class InnerMapCodec extends com.datastax.driver.core.TypeCodec<Map> {
        private final UserType inner;

        InnerMapCodec(final UserType inner) {
            super(inner, Map.class);
            this.inner = inner;
        }

        @Override
        public ByteBuffer serialize(final Map value, final ProtocolVersion protocolVersion) {
            return value == null ? null
                    : com.datastax.driver.core.TypeCodec.userType(inner)
                            .serialize(inner.newValue().setInt(0, ((Integer) value.get("A")) + 1000), protocolVersion);
        }

        @Override
        public Map deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
            final UDTValue value = com.datastax.driver.core.TypeCodec.userType(inner).deserialize(bytes, protocolVersion);
            return value == null ? null : new LinkedHashMap<>(Map.of("A", value.getInt(0)));
        }

        @Override
        public Map parse(final String value) {
            return null;
        }

        @Override
        public String format(final Map value) {
            return String.valueOf(value);
        }
    }

    /**
     * A codec registered for a UDT and a Map keeps encoding a Map element, key or value of a collection field of that UDT (the
     * driver 3 executor offers each such element to the UDT's registry before converting it); without such a codec the entries
     * named after the fields are written. A guard of the rule the 4.x executor now follows too.
     */
    @Test
    public void testARegisteredMapCodecEncodesUdtElementsOfCollectionFields() throws Throwable {
        final CodecRegistry registry = new CodecRegistry();
        final UserType inner = userType(registry, "inner", "a", DataType.cint());
        registry.register(new InnerMapCodec(inner));
        final UserType outer = userType(registry, "outer", "lst", DataType.list(inner, true), "mv", DataType.map(DataType.text(), inner, true), "st",
                DataType.set(inner, true));
        final Method method = CassandraExecutor.class.getDeclaredMethod("setUdtField", UDTValue.class, int.class, DataType.class, Object.class, boolean.class);
        method.setAccessible(true);

        final UDTValue value = outer.newValue();
        method.invoke(null, value, 0, outer.getFieldType("lst"), List.of(Map.of("A", 5)), false);
        method.invoke(null, value, 1, outer.getFieldType("mv"), Map.of("k", Map.of("A", 6)), false);
        method.invoke(null, value, 2, outer.getFieldType("st"), java.util.Set.of(Map.of("A", 7)), false);

        assertEquals(1005, value.getList(0, UDTValue.class).get(0).getInt(0));
        assertEquals(1006, value.getMap(1, String.class, UDTValue.class).get("k").getInt(0));
        assertEquals(1007, value.getSet(2, UDTValue.class).iterator().next().getInt(0));

        // Neighbour: without a registered codec the entries named after the fields are written.
        final UserType plainInner = userType("plain_inner", "a", DataType.cint());
        final UserType plainOuter = userType("plain_outer", "lst", DataType.list(plainInner, true));
        final UDTValue plain = plainOuter.newValue();
        method.invoke(null, plain, 0, plainOuter.getFieldType("lst"), List.of(Map.of("a", 5)), false);
        assertEquals(5, plain.getList(0, UDTValue.class).get(0).getInt(0));
    }
}
