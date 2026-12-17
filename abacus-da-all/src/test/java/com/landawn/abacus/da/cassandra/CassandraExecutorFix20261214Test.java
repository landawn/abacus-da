/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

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
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.data.TupleValue;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.MappingCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.u.Optional;

/**
 * Regression tests of the 2026-12-14 fixes in the driver 4 {@link CassandraExecutor}: a {@code vector} column read into a
 * collection, array, wrapper or text target and bound from a {@code List} or array; a UDT or tuple value read as a single value
 * or a typed array row of a map or bean class; a map read into a collection or array of text; a failure below the column's UDT
 * named by the field's path; a {@code Set} of field maps for a {@code list}, and map keys written as the same UDT; and the
 * decision that a UDT's field map has no codec, taken without the registry's lookup.
 */
public class CassandraExecutorFix20261214Test {

    private static final UserDefinedType ADDR = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("addr"))
            .withField(CqlIdentifier.fromInternal("street"), DataTypes.TEXT)
            .withField(CqlIdentifier.fromInternal("zip"), DataTypes.INT)
            .build();

    private static final UserDefinedType OUTER = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer"))
            .withField(CqlIdentifier.fromInternal("name"), DataTypes.TEXT)
            .withField(CqlIdentifier.fromInternal("inn"), ADDR)
            .withField(CqlIdentifier.fromInternal("items"), DataTypes.listOf(ADDR, true))
            .build();

    private static final UserDefinedType TOP = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("top"))
            .withField(CqlIdentifier.fromInternal("x"), OUTER)
            .build();

    private static final UserDefinedType DAY = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("day"))
            .withField(CqlIdentifier.fromInternal("d"), DataTypes.DATE)
            .withField(CqlIdentifier.fromInternal("b"), DataTypes.BLOB)
            .build();

    private static final UserDefinedType WRAP = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("wrap"))
            .withField(CqlIdentifier.fromInternal("w"), DAY)
            .withField(CqlIdentifier.fromInternal("keys"), DataTypes.mapOf(ADDR, DataTypes.INT, true))
            .build();

    // A UDT of several field types, read as a single value.
    private static final UserDefinedType REC = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("rec"))
            .withField(CqlIdentifier.fromInternal("street"), DataTypes.TEXT)
            .withField(CqlIdentifier.fromInternal("zip"), DataTypes.INT)
            .withField(CqlIdentifier.fromInternal("b"), DataTypes.BLOB)
            .withField(CqlIdentifier.fromInternal("ts"), DataTypes.TIMESTAMP)
            .build();

    private static final byte[] AB = { 0x41, 0x42 };
    private static final Instant INSTANT = Instant.parse("2020-01-02T03:04:05.678Z");

    private static ColumnDefinitions definitions(final DataType type, final String... names) {
        final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(definitions.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(type);
        }

        return definitions;
    }

    private static Row row(final ColumnDefinitions definitions, final Object... values) {
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(definitions);

        for (int i = 0; i < values.length; i++) {
            when(row.getObject(i)).thenReturn(values[i]);
        }

        return row;
    }

    private static ResultSet resultSet(final ColumnDefinitions definitions, final Row... rows) {
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getColumnDefinitions()).thenReturn(definitions);
        when(resultSet.iterator()).thenAnswer(inv -> Arrays.asList(rows).iterator());
        when(resultSet.getAvailableWithoutFetching()).thenReturn(rows.length);
        return resultSet;
    }

    /** One property per column name of the read tests. */
    public static class Props {
        private List<Float> vl;
        private Float[] va;
        private Set<Float> vs;
        private List<Double> vld;
        private Optional<List<Float>> vol;
        private java.util.Optional<List<Float>> vjo;
        private List<String> ls;
        private Object[] oa;
        private String s;
        private Set<String> ss;
        private String[] sa;
        private Optional<List<String>> ols;
        private Map<String, List<String>> uml;
        private Map<String, String> ums;
        private List<LocalDateTime> ldt;
        private List<ByteBuffer> lbb;
        private int[] ia;
        private List<Map<String, String>> lm;
        private StringBuilder sb;

        public int[] getIa() {
            return ia;
        }

        public void setIa(final int[] ia) {
            this.ia = ia;
        }

        public List<Map<String, String>> getLm() {
            return lm;
        }

        public void setLm(final List<Map<String, String>> lm) {
            this.lm = lm;
        }

        public StringBuilder getSb() {
            return sb;
        }

        public void setSb(final StringBuilder sb) {
            this.sb = sb;
        }

        public List<Float> getVl() {
            return vl;
        }

        public void setVl(final List<Float> vl) {
            this.vl = vl;
        }

        public Float[] getVa() {
            return va;
        }

        public void setVa(final Float[] va) {
            this.va = va;
        }

        public Set<Float> getVs() {
            return vs;
        }

        public void setVs(final Set<Float> vs) {
            this.vs = vs;
        }

        public List<Double> getVld() {
            return vld;
        }

        public void setVld(final List<Double> vld) {
            this.vld = vld;
        }

        public Optional<List<Float>> getVol() {
            return vol;
        }

        public void setVol(final Optional<List<Float>> vol) {
            this.vol = vol;
        }

        public java.util.Optional<List<Float>> getVjo() {
            return vjo;
        }

        public void setVjo(final java.util.Optional<List<Float>> vjo) {
            this.vjo = vjo;
        }

        public List<String> getLs() {
            return ls;
        }

        public void setLs(final List<String> ls) {
            this.ls = ls;
        }

        public Object[] getOa() {
            return oa;
        }

        public void setOa(final Object[] oa) {
            this.oa = oa;
        }

        public String getS() {
            return s;
        }

        public void setS(final String s) {
            this.s = s;
        }

        public Set<String> getSs() {
            return ss;
        }

        public void setSs(final Set<String> ss) {
            this.ss = ss;
        }

        public String[] getSa() {
            return sa;
        }

        public void setSa(final String[] sa) {
            this.sa = sa;
        }

        public Optional<List<String>> getOls() {
            return ols;
        }

        public void setOls(final Optional<List<String>> ols) {
            this.ols = ols;
        }

        public Map<String, List<String>> getUml() {
            return uml;
        }

        public void setUml(final Map<String, List<String>> uml) {
            this.uml = uml;
        }

        public Map<String, String> getUms() {
            return ums;
        }

        public void setUms(final Map<String, String> ums) {
            this.ums = ums;
        }

        public List<LocalDateTime> getLdt() {
            return ldt;
        }

        public void setLdt(final List<LocalDateTime> ldt) {
            this.ldt = ldt;
        }

        public List<ByteBuffer> getLbb() {
            return lbb;
        }

        public void setLbb(final List<ByteBuffer> lbb) {
            this.lbb = lbb;
        }
    }

    // The value of the property name read from one column of CQL type type holding value, by toEntity, by extractData and by
    // toList, which must agree.
    private static Object read(final DataType type, final Object value, final String name) {
        final ColumnDefinitions definitions = definitions(type, name);
        final Object fromEntity = ParserUtil.getBeanInfo(Props.class).getPropValue(CassandraExecutor.toEntity(row(definitions, value), Props.class), name);
        final Dataset dataset = CassandraExecutor.extractData(resultSet(definitions, row(definitions, value)), Props.class);
        final Object fromList = ParserUtil.getBeanInfo(Props.class)
                .getPropValue(CassandraExecutor.toList(resultSet(definitions, row(definitions, value)), Props.class).get(0), name);

        assertEquals(describe(fromEntity), describe(dataset.getColumn(name).get(0)), "toEntity and extractData differ for " + name);
        assertEquals(describe(fromEntity), describe(fromList), "toEntity and toList differ for " + name);

        return fromEntity;
    }

    private static String describe(final Object value) {
        if (value instanceof final Object[] array) {
            return "Array" + describe(Arrays.asList(array));
        } else if (value != null && value.getClass().isArray()) {
            final List<Object> elements = new ArrayList<>();

            for (int i = 0, length = java.lang.reflect.Array.getLength(value); i < length; i++) {
                elements.add(java.lang.reflect.Array.get(value, i));
            }

            return value.getClass().getSimpleName() + describe(elements);
        } else if (value instanceof final ByteBuffer buffer) {
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return "ByteBuffer" + Arrays.toString(bytes);
        } else if (value instanceof final List<?> list) {
            final List<String> elements = new ArrayList<>();
            list.forEach(element -> elements.add(describe(element)));
            return elements.toString();
        }

        return value == null ? "null" : value.getClass().getSimpleName() + ":" + value;
    }

    // ---- vector columns ------------------------------------------------------------------------------------------------

    /**
     * A {@code vector<float, 3>} column (decoded as a {@code CqlVector}, an {@code Iterable} that is no {@code Collection}) read into
     * a {@code List<Float>}, {@code Float[]}, {@code Set<Float>}, {@code List<Double>}, an {@code Optional} of a list or a
     * {@code List<String>} holds its elements, as earlier versions read it; it was taken for the one element (NumberFormatException,
     * or a {@code List<String>} holding the vector's text). An {@code Object[]} holds the elements too, as for an array.
     */
    @Test
    public void testAVectorIsReadAsTheListOfItsElements() {
        final DataType type = DataTypes.vectorOf(DataTypes.FLOAT, 3);
        final CqlVector<Float> vector = CqlVector.newInstance(1.5f, 2.0f, 3.25f);

        assertEquals(List.of(1.5f, 2.0f, 3.25f), read(type, vector, "vl"));
        assertArrayEquals(new Float[] { 1.5f, 2.0f, 3.25f }, (Float[]) read(type, vector, "va"));
        assertEquals(new LinkedHashSet<>(List.of(1.5f, 2.0f, 3.25f)), read(type, vector, "vs"));
        assertEquals(List.of(1.5d, 2.0d, 3.25d), read(type, vector, "vld"));
        assertEquals(Optional.of(List.of(1.5f, 2.0f, 3.25f)), read(type, vector, "vol"));
        assertEquals(java.util.Optional.of(List.of(1.5f, 2.0f, 3.25f)), read(type, vector, "vjo"));
        assertEquals(List.of("1.5", "2.0", "3.25"), read(type, vector, "ls"));
        assertArrayEquals(new Object[] { 1.5f, 2.0f, 3.25f }, (Object[]) read(type, vector, "oa"));
        // A text target keeps the vector's text.
        assertEquals("[1.5, 2.0, 3.25]", read(type, vector, "s"));

        // vector<text, 2>, vector<timestamp, 1>: the elements by the rules of a list's elements.
        final DataType textType = DataTypes.vectorOf(DataTypes.TEXT, 2);
        assertEquals(List.of("a", "b"), read(textType, CqlVector.newInstance("a", "b"), "ls"));
        assertEquals("[a, b]", read(textType, CqlVector.newInstance("a", "b"), "s"));
        assertEquals(List.of(LocalDateTime.ofInstant(INSTANT, ZoneId.systemDefault())),
                read(DataTypes.vectorOf(DataTypes.TIMESTAMP, 1), CqlVector.newInstance(INSTANT), "ldt"));
    }

    /**
     * A {@code vector<blob, 2>} read into text is the vector's text with each blob's base64 text (it was each buffer's
     * {@code toString()}), and into a {@code List<String>} each blob's base64 text (it failed with IllegalArgumentException).
     */
    @Test
    public void testAVectorOfBlobsReadIntoTextIsTheTextOfEachBlob() {
        final DataType type = DataTypes.vectorOf(DataTypes.BLOB, 2);
        final CqlVector<ByteBuffer> vector = CqlVector.newInstance(ByteBuffer.wrap(AB), ByteBuffer.wrap(new byte[] { 0x43 }));

        assertEquals("[QUI=, Qw==]", read(type, vector, "s"));
        assertEquals(List.of("QUI=", "Qw=="), read(type, vector, "ls"));
        assertEquals("[ByteBuffer[65, 66], ByteBuffer[67]]", describe(read(type, vector, "lbb")));

        // A single-value text target of a one-column row.
        final ColumnDefinitions one = definitions(type, "c");
        assertEquals(List.of("[QUI=, Qw==]"), CassandraExecutor.toList(resultSet(one, row(one, vector)), String.class));
    }

    private static final class Fixture implements AutoCloseable {
        final List<Object[]> binds = new ArrayList<>();
        final CassandraExecutor executor;

        // The prepared statement's bind looks each value's codec up and encodes it, as the driver does.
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
                final Object[] values = ((Object[]) inv.getRawArguments()[0]).clone();

                for (int i = 0; i < values.length; i++) {
                    if (values[i] != null) {
                        registry.codecFor(types[i], values[i]).encode(values[i], ProtocolVersion.DEFAULT);
                    }
                }

                binds.add(values);
                return mock(BoundStatement.class);
            });
            when(session.prepare(anyString())).thenReturn(prepared);
            when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            executor = new CassandraExecutor(session);
        }

        static Fixture of(final DataType type) {
            return new Fixture(CodecRegistry.DEFAULT, new String[] { "c", "id" }, type, DataTypes.INT);
        }

        Object bind(final Object... parameters) {
            binds.clear();
            executor.prepareStatement(POSITIONAL, parameters);
            assertEquals(1, binds.size());
            return binds.get(0)[0];
        }

        @Override
        public void close() {
            executor.close();
        }
    }

    private static final String POSITIONAL = "UPDATE t SET c = ? WHERE id = ?";

    /**
     * A {@code List}, {@code Set}, {@code Float[]} or {@code float[]} (also in an {@code Optional}) bound to a {@code vector}
     * column is the {@code CqlVector} of its elements, each converted to the element type (a {@code Double} to a {@code Float}, base64
     * text to a blob); it was rejected (CodecNotFoundException), so an entity read with a {@code List<Float>} property could not be
     * written back. A lossy element is rejected as for a column of the element type; a codec registered for the value keeps its
     * precedence.
     */
    @Test
    public void testAListOrArrayBoundToAVectorColumnIsTheVectorOfItsElements() {
        final CqlVector<Float> expected = CqlVector.newInstance(1.0f, 2.0f, 3.5f);

        try (Fixture fixture = Fixture.of(DataTypes.vectorOf(DataTypes.FLOAT, 3))) {
            assertEquals(expected, fixture.bind(List.of(1.0f, 2.0f, 3.5f), 1));
            assertEquals(expected, fixture.bind(new Float[] { 1.0f, 2.0f, 3.5f }, 1));
            assertEquals(expected, fixture.bind(new float[] { 1.0f, 2.0f, 3.5f }, 1));
            assertEquals(expected, fixture.bind(List.of(1.0d, 2.0d, 3.5d), 1));
            assertEquals(expected, fixture.bind(java.util.Optional.of(List.of(1.0f, 2.0f, 3.5f)), 1));
            assertSame(expected, fixture.bind(expected, 1));

            final IllegalArgumentException lossy = assertThrows(IllegalArgumentException.class, () -> fixture.bind(List.of(1.0d, 2.0d, 1e300), 1));
            assertTrue(lossy.getMessage().contains("parameter 'c'"), lossy.getMessage());

            // An element with no form for the element type: the value is bound unchanged, and the driver rejects it.
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(List.of("1", "x", "y"), 1));
        }

        try (Fixture fixture = Fixture.of(DataTypes.vectorOf(DataTypes.BLOB, 2))) {
            assertEquals(CqlVector.newInstance(ByteBuffer.wrap(AB), ByteBuffer.wrap(new byte[] { 0x43 })), fixture.bind(List.of("QUI=", "Qw=="), 1));
        }

        // A codec registered for the vector type and float[] keeps its precedence: the array is bound as it is.
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix-20261214-vector");
        registry.register(ExtraTypeCodecs.floatVectorToArray(3));
        final float[] array = { 1.0f, 2.0f, 3.5f };

        try (Fixture fixture = new Fixture(registry, new String[] { "c", "id" }, DataTypes.vectorOf(DataTypes.FLOAT, 3), DataTypes.INT)) {
            assertSame(array, fixture.bind(array, 1));
        }
    }

    // ---- a UDT or tuple read as a single value or into a typed array row ---------------------------------------------------

    public static class Rec {
        private String street;
        private int zip;
        private String b;
        private LocalDateTime ts;

        public String getStreet() {
            return street;
        }

        public void setStreet(final String street) {
            this.street = street;
        }

        public int getZip() {
            return zip;
        }

        public void setZip(final int zip) {
            this.zip = zip;
        }

        public String getB() {
            return b;
        }

        public void setB(final String b) {
            this.b = b;
        }

        public LocalDateTime getTs() {
            return ts;
        }

        public void setTs(final LocalDateTime ts) {
            this.ts = ts;
        }
    }

    /**
     * A UDT read as the single value of a map or bean class ({@code queryForSingleValue(Map.class)}, {@code Rec.class}) or into
     * a typed {@code Map[]} or {@code Rec[]} row is the UDT's field map or the bean, as a property of that class holds it; it
     * was the map {@code {type=UDT(...)}} or an EMPTY bean. A tuple is rejected for a map (it has no field names), as for a
     * property; it was the map {@code {type=Tuple(...)}}.
     */
    @Test
    @SuppressWarnings("rawtypes")
    public void testAUdtOrTupleReadAsASingleValueOfAMapOrBeanClass() {
        final UdtValue rec = REC.newValue().setString(0, "s1").setInt(1, 7).setByteBuffer(2, ByteBuffer.wrap(AB)).setInstant(3, INSTANT);
        final ColumnDefinitions one = definitions(REC, "c");

        try (Fixture fixture = Fixture.of(DataTypes.INT)) {
            final Rec bean = fixture.executor.readFirstColumn(row(one, rec), Rec.class);
            assertEquals("s1", bean.getStreet());
            assertEquals(7, bean.getZip());
            assertEquals("QUI=", bean.getB());
            assertEquals(LocalDateTime.ofInstant(INSTANT, ZoneId.systemDefault()), bean.getTs());

            for (final Class<? extends Map> mapClass : List.of(Map.class, LinkedHashMap.class)) {
                final Map<?, ?> map = fixture.executor.readFirstColumn(row(one, rec), mapClass);
                assertInstanceOf(mapClass, map);
                assertEquals(List.of("street", "zip", "b", "ts"), new ArrayList<>(map.keySet()));
                assertEquals("s1", map.get("street"));
                assertEquals(7, map.get("zip"));
                assertEquals(ByteBuffer.wrap(AB), map.get("b"));
                assertEquals(INSTANT, map.get("ts"));
            }

            // Text keeps the CQL text.
            assertEquals(rec.getFormattedContents(), fixture.executor.readFirstColumn(row(one, rec), String.class));

            final TupleValue tuple = DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT).newValue(5, "x");
            final ParsingException e = assertThrows(ParsingException.class, () -> fixture.executor.readFirstColumn(row(one, tuple), Map.class));
            assertTrue(e.getMessage().contains("a tuple has no field names"), e.getMessage());
        }

        final Rec[] beans = CassandraExecutor.toList(resultSet(one, row(one, rec)), Rec[].class).get(0);
        assertEquals("s1", beans[0].getStreet());
        assertEquals("QUI=", beans[0].getB());

        final Map[] maps = CassandraExecutor.toList(resultSet(one, row(one, rec)), Map[].class).get(0);
        assertEquals("s1", maps[0].get("street"));
        assertEquals(INSTANT, maps[0].get("ts"));
    }

    // ---- a map read into a collection or array of text ------------------------------------------------------------------

    /**
     * A {@code map} read into a {@code List<String>}, {@code Set<String>}, {@code String[]} or an {@code Optional} of a list of
     * text is that container of one element, the map's text as a {@code String} target holds it (a blob value's base64 text, a
     * timestamp's ISO text, an inet's address text, a UDT value's CQL literal); it held the map's JSON text without those rules
     * (a blob as "", a timestamp as epoch milliseconds) or failed the row (an inet, a UDT). So does a map field of a UDT read into a
     * {@code Map<String, List<String>>}.
     */
    @Test
    public void testAMapReadIntoACollectionOfTextIsTheOneElementOfItsText() throws Exception {
        final Map<String, Object> blobs = new LinkedHashMap<>(Map.of("k", ByteBuffer.wrap(AB)));
        final Map<String, Object> times = new LinkedHashMap<>(Map.of("k", INSTANT));
        final Map<String, Object> inets = new LinkedHashMap<>(Map.of("k", InetAddress.getByName("127.0.0.1")));
        final Map<String, Object> udts = new LinkedHashMap<>(Map.of("k", ADDR.newValue().setString(0, "s").setInt(1, 1)));

        assertEquals("{\"k\": \"QUI=\"}", read(DataTypes.mapOf(DataTypes.TEXT, DataTypes.BLOB), blobs, "s"));
        assertEquals("{\"k\": \"2020-01-02T03:04:05.678Z\"}", read(DataTypes.mapOf(DataTypes.TEXT, DataTypes.TIMESTAMP), times, "s"));

        for (final Map<String, Object> map : List.of(blobs, times, inets, udts)) {
            final String text = (String) read(DataTypes.TEXT, map, "s");

            assertEquals(List.of(text), read(DataTypes.TEXT, map, "ls"), text);
            assertEquals(Set.of(text), read(DataTypes.TEXT, map, "ss"), text);
            assertArrayEquals(new String[] { text }, (String[]) read(DataTypes.TEXT, map, "sa"), text);
            assertEquals(Optional.of(List.of(text)), read(DataTypes.TEXT, map, "ols"), text);
        }

        assertEquals("{'k':{street:'s',zip:1}}", read(DataTypes.TEXT, udts, "s"));
        assertEquals("{\"k\": \"127.0.0.1\"}", read(DataTypes.TEXT, inets, "s"));

        // A map field of a UDT read into a field map of lists of text, and of text.
        final UserDefinedType holder = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("mh"))
                .withField(CqlIdentifier.fromInternal("mb"), DataTypes.mapOf(DataTypes.TEXT, DataTypes.BLOB))
                .withField(CqlIdentifier.fromInternal("mts"), DataTypes.mapOf(DataTypes.TEXT, DataTypes.TIMESTAMP))
                .build();
        final UdtValue udt = holder.newValue()
                .setMap(0, Map.of("k", ByteBuffer.wrap(AB)), String.class, ByteBuffer.class)
                .setMap(1, Map.of("k", INSTANT), String.class, Instant.class);
        final Map<?, ?> uml = (Map<?, ?>) read(holder, udt, "uml");
        final Map<?, ?> ums = (Map<?, ?>) read(holder, udt, "ums");
        assertEquals(List.of(ums.get("mb")), uml.get("mb"));
        assertEquals(List.of(ums.get("mts")), uml.get("mts"));
        assertEquals("{\"k\": \"2020-01-02T03:04:05.678Z\"}", ums.get("mts"));

        // A single-value String[] row class.
        final ColumnDefinitions one = definitions(DataTypes.mapOf(DataTypes.TEXT, DataTypes.TIMESTAMP), "c");

        try (Fixture fixture = Fixture.of(DataTypes.INT)) {
            assertArrayEquals(new String[] { "{\"k\": \"2020-01-02T03:04:05.678Z\"}" }, fixture.executor.readFirstColumn(row(one, times), String[].class));
        }
    }

    // ---- failures below the column's UDT name the field's path -----------------------------------------------------------

    private static Map<String, Object> mapOf(final Object... keysAndValues) {
        final Map<String, Object> map = new LinkedHashMap<>();

        for (int i = 0; i < keysAndValues.length; i += 2) {
            map.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }

        return map;
    }

    private static void assertNames(final RuntimeException e, final String fieldPath) {
        assertTrue(e.getMessage().contains("UDT field '" + fieldPath + "'") && e.getMessage().contains("parameter 'c'"), e.getMessage());
    }

    /**
     * A value of the wrong type for a field BELOW the column's UDT is reported with the field's path from the column's UDT and
     * the parameter ({@code inn.street}, {@code x.inn.zip}, a list element's {@code inn.zip}); it named the outermost field only.
     * A value a field rejects (a day outside the CQL date range, text that is not base64) names the path and the parameter too; it
     * named neither.
     */
    @Test
    public void testAFailureBelowTheColumnUdtNamesTheFieldPathAndTheParameter() {
        try (Fixture fixture = Fixture.of(OUTER)) {
            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(mapOf("name", "n", "inn", mapOf("street", 5)), 1));
            assertNames(e, "inn.street");
            assertEquals(DataTypes.TEXT, e.getCqlType());
            assertEquals(GenericType.of(Integer.class), e.getJavaType());

            assertNames(assertThrows(CodecNotFoundException.class, () -> fixture.bind(mapOf("items", List.of(mapOf("zip", 5L))), 1)), "items.zip");
            // The column UDT's own field keeps its name.
            assertNames(assertThrows(CodecNotFoundException.class, () -> fixture.bind(mapOf("name", 5), 1)), "name");
        }

        try (Fixture fixture = Fixture.of(TOP)) {
            assertNames(assertThrows(CodecNotFoundException.class, () -> fixture.bind(mapOf("x", mapOf("inn", mapOf("zip", 5L))), 1)), "x.inn.zip");
        }

        try (Fixture fixture = Fixture.of(DataTypes.listOf(OUTER, true))) {
            assertNames(assertThrows(CodecNotFoundException.class, () -> fixture.bind(List.of(mapOf("inn", mapOf("zip", 5L))), 1)), "inn.zip");
        }

        try (Fixture fixture = Fixture.of(WRAP)) {
            final IllegalArgumentException day = assertThrows(IllegalArgumentException.class, () -> fixture.bind(mapOf("w", mapOf("d", LocalDate.MAX)), 1));
            assertNames(day, "w.d");
            assertTrue(day.getMessage().contains("outside the range of a CQL date"), day.getMessage());

            final IllegalArgumentException base64 = assertThrows(IllegalArgumentException.class, () -> fixture.bind(mapOf("w", mapOf("b", "!!")), 1));
            assertNames(base64, "w.b");
            assertTrue(base64.getMessage().contains("not valid base64"), base64.getMessage());
        }

        // A UDTCodec reports the driver's own exception (unchanged), but a rejected field value by its path.
        @SuppressWarnings({ "rawtypes", "unchecked" })
        final CassandraExecutor.UDTCodec<Map> codec = (CassandraExecutor.UDTCodec) CassandraExecutor.UDTCodec.create(WRAP, Map.class);
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> codec.encode(mapOf("w", mapOf("b", "!!")), ProtocolVersion.DEFAULT));
        assertTrue(e.getMessage().contains("UDT field 'w.b'"), e.getMessage());
    }

    // ---- a Set for a list; map keys written as the same UDT ---------------------------------------------------------------

    // Two field maps that write the same UDT: they differ only in an entry that names no field.
    private static Set<Object> twoMapsWritingOneUdt() {
        final Set<Object> set = new LinkedHashSet<>();
        set.add(mapOf("street", "s", "note", 1));
        set.add(mapOf("street", "s", "note", 2));
        return set;
    }

    /**
     * A {@code Set} of field maps bound to a {@code list} column, or for a {@code list} field of a UDT (through the column or a
     * {@code UDTCodec<Map>}), is written as a list of as many UDTs; two maps writing equal UDTs were merged and the list lost an
     * element (a list field failed with CodecNotFoundException). A {@code set} column merges them (set semantics). Two map keys
     * written as the same UDT are rejected, naming the parameter; one entry was silently lost.
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testASetOfFieldMapsForAListKeepsEveryElementAndCollidingMapKeysAreRejected() {
        final UdtValue one = ADDR.newValue().setString(0, "s");

        try (Fixture fixture = Fixture.of(DataTypes.listOf(ADDR, true))) {
            assertEquals(List.of(one, one), fixture.bind(twoMapsWritingOneUdt(), 1));
            assertEquals(List.of(one, one), fixture.bind(java.util.Optional.of(twoMapsWritingOneUdt()), 1));
        }

        try (Fixture fixture = Fixture.of(DataTypes.setOf(ADDR, true))) {
            assertEquals(Set.of(one), fixture.bind(twoMapsWritingOneUdt(), 1));
        }

        try (Fixture fixture = Fixture.of(OUTER)) {
            assertEquals(List.of(one, one), ((UdtValue) fixture.bind(mapOf("items", twoMapsWritingOneUdt()), 1)).getList(2, UdtValue.class));
        }

        final CassandraExecutor.UDTCodec<Map> codec = (CassandraExecutor.UDTCodec) CassandraExecutor.UDTCodec.create(OUTER, Map.class);
        final Map decoded = codec.decode(codec.encode(mapOf("items", twoMapsWritingOneUdt()), ProtocolVersion.DEFAULT), ProtocolVersion.DEFAULT);
        assertEquals(2, ((List<?>) decoded.get("items")).size());

        final Map<Object, Object> keys = new LinkedHashMap<>();
        keys.put(mapOf("street", "s", "x", 1), 1);
        keys.put(mapOf("street", "s", "x", 2), 2);

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(ADDR, DataTypes.INT, true))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(keys, 1));
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("both written as the key"), e.getMessage());

            // Keys writing different UDTs are written.
            final Map<Object, Object> distinct = new LinkedHashMap<>();
            distinct.put(mapOf("street", "s"), 1);
            distinct.put(mapOf("street", "t"), 2);
            assertEquals(Map.of(one, 1, ADDR.newValue().setString(0, "t"), 2), fixture.bind(distinct, 1));
        }

        try (Fixture fixture = Fixture.of(WRAP)) {
            assertNames(assertThrows(IllegalArgumentException.class, () -> fixture.bind(mapOf("keys", keys), 1)), "keys");
        }
    }

    // ---- no registry lookup for a field map no codec is registered for --------------------------------------------------

    private static boolean hasNoCodec(final CodecRegistry registry, final DataType type, final Object value) throws Exception {
        final Method method = CassandraExecutor.class.getDeclaredMethod("hasNoCodec", CodecRegistry.class, DataType.class, Object.class);
        method.setAccessible(true);

        try {
            return (Boolean) method.invoke(null, registry, type, value);
        } catch (final InvocationTargetException e) {
            throw (Exception) e.getCause();
        }
    }

    private static final class AddrMapCodec extends MappingCodec<UdtValue, Map> {
        AddrMapCodec(final UserDefinedType udt) {
            super(TypeCodecs.udtOf(udt), GenericType.of(Map.class));
        }

        @Override
        protected Map innerToOuter(final UdtValue value) {
            return value == null ? null : new LinkedHashMap<>(Map.of("street", value.getString(0)));
        }

        @Override
        protected UdtValue outerToInner(final Map value) {
            return value == null ? null : ((UserDefinedType) getCqlType()).newValue().setString(0, "codec:" + value.get("street"));
        }
    }

    /**
     * Whether a UDT's field map (or a list or set of them) has no codec is decided without the registry's lookup, which built and
     * caught an exception for every such value, exactly as the lookup decides it: a codec registered for the UDT and the value
     * (or a registry of another class, whose codecs are not known) leaves the decision to the registry, and only these values are
     * decided so (a driver UdtValue, an empty collection or one whose first element is no field map, any other type).
     */
    @Test
    public void testAFieldMapWithoutARegisteredCodecIsDecidedWithoutTheRegistryLookup() throws Exception {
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

        // A codec registered for the UDT and a Map is found, as by the registry's lookup (and used: see below).
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix-20261214-has-no-codec");
        registry.register(new AddrMapCodec(ADDR));
        assertFalse(hasNoCodec(registry, ADDR, map));
        assertTrue(hasNoCodec(registry, DataTypes.listOf(ADDR, true), List.of(map)));

        // Registered-codec precedence holds on the bind paths: the Map of a list column's element is encoded by that codec.
        final UserDefinedType attached = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("addr"))
                .withField(CqlIdentifier.fromInternal("street"), DataTypes.TEXT)
                .withField(CqlIdentifier.fromInternal("zip"), DataTypes.INT)
                .withAttachmentPoint(new com.datastax.oss.driver.api.core.detach.AttachmentPoint() {
                    @Override
                    public ProtocolVersion getProtocolVersion() {
                        return ProtocolVersion.V4;
                    }

                    @Override
                    public CodecRegistry getCodecRegistry() {
                        return registry;
                    }
                })
                .build();

        try (Fixture fixture = new Fixture(registry, new String[] { "c", "id" }, DataTypes.listOf(attached, true), DataTypes.INT)) {
            final List<?> bound = (List<?>) fixture.bind(List.of(map), 1);
            assertEquals("codec:s", ((UdtValue) bound.get(0)).getString(0));
            assertNull(((UdtValue) bound.get(0)).getObject(1));
        }

        // A batch row too.
        try (Fixture fixture = Fixture.of(OUTER)) {
            fixture.binds.clear();
            fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(mapOf("inn", map), 1)), BatchType.UNLOGGED);
            assertEquals(ADDR.newValue().setString(0, "s"), ((UdtValue) fixture.binds.get(0)[0]).getUdtValue(1));
        }
    }

    // ---- vectors in collections and UDTs; maps of maps; arrays of UDTs ---------------------------------------------------

    /**
     * A vector that is an element, key or value of a {@code list}, {@code set} or {@code map} read into text is the vector's text
     * in the collection's text, as a {@code List<String>} target holds each; the row failed ({@code ParsingException}: N.convert
     * cannot write a {@code CqlVector} inside a collection). A UDT or tuple in a vector read into text is its CQL text (it was the
     * driver value's {@code toString()}, its identity).
     */
    @Test
    public void testAVectorInACollectionAndAUdtInAVectorReadIntoText() {
        final DataType listType = DataTypes.listOf(DataTypes.vectorOf(DataTypes.FLOAT, 2));
        final List<CqlVector<Float>> vectors = new ArrayList<>(List.of(CqlVector.newInstance(1.5f, 2.5f), CqlVector.newInstance(3.5f, 4.5f)));
        final String listText = com.landawn.abacus.util.N.convert(List.of("[1.5, 2.5]", "[3.5, 4.5]"), String.class);

        assertTrue(listText.contains("[1.5, 2.5]"), listText);
        assertEquals(listText, read(listType, vectors, "s"));
        assertEquals(listText, read(listType, vectors, "sb").toString());
        assertEquals(List.of("[1.5, 2.5]", "[3.5, 4.5]"), read(listType, vectors, "ls"));
        assertEquals(listText, read(DataTypes.setOf(DataTypes.vectorOf(DataTypes.FLOAT, 2)), new LinkedHashSet<>(vectors), "s"));

        final Map<String, CqlVector<Double>> map = new LinkedHashMap<>(Map.of("k", CqlVector.newInstance(1.5d, 2.5d)));
        assertEquals(com.landawn.abacus.util.N.convert(Map.of("k", "[1.5, 2.5]"), String.class),
                read(DataTypes.mapOf(DataTypes.TEXT, DataTypes.vectorOf(DataTypes.DOUBLE, 2)), map, "s"));

        // A single-value String target and a String[] row.
        final ColumnDefinitions one = definitions(listType, "c");
        assertEquals(List.of(listText), CassandraExecutor.toList(resultSet(one, row(one, vectors)), String.class));
        assertEquals(listText, CassandraExecutor.toList(resultSet(one, row(one, vectors)), String[].class).get(0)[0]);

        // A UDT or tuple in a vector.
        final CqlVector<UdtValue> udts = CqlVector.newInstance(ADDR.newValue().setString(0, "x").setInt(1, 9), ADDR.newValue().setString(0, "y").setInt(1, 8));
        assertEquals("[{street:'x',zip:9}, {street:'y',zip:8}]", read(DataTypes.vectorOf(ADDR, 2), udts, "s"));
        final CqlVector<TupleValue> tuples = CqlVector.newInstance(DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT).newValue(1, "a"));
        assertEquals("[(1,'a')]", read(DataTypes.vectorOf(DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT), 1), tuples, "s"));
    }

    /**
     * A {@code vector<float, 3>} read into an {@code int[]} is converted as a {@code list<float>} is (its elements, each truncated
     * by {@code N.convert}); it failed with {@code NumberFormatException} ("1.5" as an int).
     */
    @Test
    public void testAVectorReadIntoAPrimitiveArrayIsConvertedAsAList() {
        final int[] fromList = (int[]) read(DataTypes.listOf(DataTypes.FLOAT), new ArrayList<>(List.of(1.5f, 2.0f, 3.25f)), "ia");

        assertArrayEquals(fromList, (int[]) read(DataTypes.vectorOf(DataTypes.FLOAT, 3), CqlVector.newInstance(1.5f, 2.0f, 3.25f), "ia"));
        assertEquals(3, fromList.length);
    }

    /**
     * A UDT read as the single value of an array of maps or beans ({@code queryForSingleValue(Map[].class)}) is the array of its
     * field map or bean; it failed ({@code ParsingException}).
     */
    @Test
    @SuppressWarnings("rawtypes")
    public void testAUdtReadAsASingleValueOfAnArrayOfMapsOrBeans() {
        final UdtValue rec = REC.newValue().setString(0, "s1").setInt(1, 7).setByteBuffer(2, ByteBuffer.wrap(AB)).setInstant(3, INSTANT);
        final ColumnDefinitions one = definitions(REC, "c");

        try (Fixture fixture = Fixture.of(DataTypes.INT)) {
            final Map[] maps = fixture.executor.readFirstColumn(row(one, rec), Map[].class);
            assertEquals(1, maps.length);
            assertEquals("s1", maps[0].get("street"));
            assertEquals(INSTANT, maps[0].get("ts"));

            final Rec[] beans = fixture.executor.readFirstColumn(row(one, rec), Rec[].class);
            assertEquals("QUI=", beans[0].getB());
        }
    }

    /**
     * A {@code map} read into a collection of maps ({@code List<Map<String, String>>}) is its one element, the map converted as
     * a {@code Map<String, String>} property holds it (a blob value's base64 text, a timestamp's ISO text); the blob was "".
     */
    @Test
    public void testAMapReadIntoACollectionOfMapsIsTheOneElementConverted() {
        assertEquals(List.of(Map.of("k", "QUI=")),
                read(DataTypes.mapOf(DataTypes.TEXT, DataTypes.BLOB), new LinkedHashMap<>(Map.of("k", ByteBuffer.wrap(AB))), "lm"));
        assertEquals(List.of(Map.of("k", "2020-01-02T03:04:05.678Z")),
                read(DataTypes.mapOf(DataTypes.TEXT, DataTypes.TIMESTAMP), new LinkedHashMap<>(Map.of("k", INSTANT)), "lm"));
    }

    private static final UserDefinedType VEC = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("vec"))
            .withField(CqlIdentifier.fromInternal("v"), DataTypes.vectorOf(DataTypes.FLOAT, 3))
            .withField(CqlIdentifier.fromInternal("lv"), DataTypes.listOf(DataTypes.vectorOf(DataTypes.FLOAT, 3)))
            .withField(CqlIdentifier.fromInternal("mv"), DataTypes.mapOf(DataTypes.TEXT, DataTypes.vectorOf(DataTypes.FLOAT, 3)))
            .build();

    public static class VecBean {
        private List<Float> v;

        public List<Float> getV() {
            return v;
        }

        public void setV(final List<Float> v) {
            this.v = v;
        }
    }

    /**
     * A {@code List}, {@code Set} or array given for a {@code vector} field of a UDT (by a field {@code Map}, a bean of a
     * {@code UDTCodec}), or for a {@code vector} element, key or value of a {@code list} or {@code map} column or field, is written as
     * the {@code CqlVector} of its converted elements; it failed with {@code CodecNotFoundException}, so an entity read with the
     * vector read rules could not be written back. A lossy element is rejected naming the field and the parameter; two map keys
     * written as the same vector are rejected.
     */
    @Test
    public void testVectorsInUdtsAndCollectionsAreBoundFromListsAndArrays() {
        final CqlVector<Float> expected = CqlVector.newInstance(1.0f, 2.0f, 3.5f);

        try (Fixture fixture = Fixture.of(VEC)) {
            final UdtValue bound = (UdtValue) fixture.bind(
                    mapOf("v", List.of(1.0f, 2.0f, 3.5f), "lv", List.of(List.of(1.0d, 2.0d, 3.5d)), "mv", Map.of("k", new float[] { 1.0f, 2.0f, 3.5f })), 1);
            assertEquals(expected, bound.getObject(0));
            assertEquals(List.of(expected), bound.getObject(1));
            assertEquals(Map.of("k", expected), bound.getObject(2));

            // A native first value can hide a later element that still needs conversion from the codec lookup.
            final UdtValue mixed = (UdtValue) fixture.bind(mapOf("lv", List.of(expected, new float[] { 1.0f, 2.0f, 3.5f })), 1);
            assertEquals(List.of(expected, expected), mixed.getObject(1));

            final IllegalArgumentException lossy = assertThrows(IllegalArgumentException.class, () -> fixture.bind(mapOf("v", List.of(1.0d, 2.0d, 1e300)), 1));
            assertNames(lossy, "v");
        }

        final CassandraExecutor.UDTCodec<VecBean> codec = CassandraExecutor.UDTCodec.create(VEC, VecBean.class);
        final VecBean bean = new VecBean();
        bean.setV(List.of(1.0f, 2.0f, 3.5f));
        assertEquals(List.of(1.0f, 2.0f, 3.5f), codec.decode(codec.encode(bean, ProtocolVersion.DEFAULT), ProtocolVersion.DEFAULT).getV());

        try (Fixture fixture = Fixture.of(DataTypes.listOf(DataTypes.vectorOf(DataTypes.FLOAT, 3)))) {
            assertEquals(List.of(expected, expected), fixture.bind(List.of(List.of(1.0f, 2.0f, 3.5f), new Float[] { 1.0f, 2.0f, 3.5f }), 1));
        }

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(DataTypes.TEXT, DataTypes.vectorOf(DataTypes.FLOAT, 3)))) {
            assertEquals(Map.of("k", expected), fixture.bind(Map.of("k", List.of(1.0f, 2.0f, 3.5f)), 1));
        }

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(DataTypes.vectorOf(DataTypes.FLOAT, 1), DataTypes.INT))) {
            final Map<Object, Object> keys = new LinkedHashMap<>();
            keys.put(List.of(1.0f), 1);
            keys.put(new Float[] { 1.0f }, 2);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(keys, 1));
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("both written as the key"), e.getMessage());
        }
    }

    /**
     * A {@code Set} of driver UDT values given for a {@code list} field of a UDT (or a {@code List} for a {@code set} field) is
     * copied into the field's kind; it failed with {@code CodecNotFoundException} unless an element was a field map. Two map keys
     * written as the same UDT are rejected with the parameter and the index of the duplicate entry.
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testACollectionOfTheOtherKindOfUdtValuesForAUdtFieldAndTheKeysOfARejectedMap() {
        final Set<UdtValue> set = new LinkedHashSet<>(List.of(ADDR.newValue().setString(0, "a"), ADDR.newValue().setString(0, "b")));
        final CassandraExecutor.UDTCodec<Map> codec = (CassandraExecutor.UDTCodec) CassandraExecutor.UDTCodec.create(OUTER, Map.class);
        final Map decoded = codec.decode(codec.encode(mapOf("items", set), ProtocolVersion.DEFAULT), ProtocolVersion.DEFAULT);
        assertEquals(List.of(mapOf("street", "a", "zip", null), mapOf("street", "b", "zip", null)), decoded.get("items"));

        try (Fixture fixture = Fixture.of(OUTER)) {
            assertEquals(new ArrayList<>(set), ((UdtValue) fixture.bind(mapOf("items", set), 1)).getList(2, UdtValue.class));
        }

        final Map<Object, Object> keys = new LinkedHashMap<>();
        keys.put(ADDR.newValue().setString(0, "other"), 0);
        keys.put(ADDR.newValue().setString(0, "s"), 1);
        keys.put(mapOf("street", "s"), 2);

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(ADDR, DataTypes.INT, true))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(keys, 1));
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("key of entry 2"), e.getMessage());
        }
    }

    /**
     * The decision without the registry's lookup covers a {@code map} whose first key or value is a field map where the map type
     * has a UDT, and a registry built with other built-in codecs than the driver's own leaves every decision to the registry.
     */
    @Test
    public void testTheDecisionWithoutTheRegistryLookupForMapsAndOtherBuiltInCodecs() throws Exception {
        final Map<String, Object> map = mapOf("street", "s");

        assertTrue(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.mapOf(DataTypes.TEXT, ADDR), Map.of("k", map)));
        assertTrue(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.mapOf(ADDR, DataTypes.INT), Map.of(map, 1)));
        assertFalse(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.mapOf(DataTypes.TEXT, ADDR), Map.of("k", ADDR.newValue())));
        assertFalse(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.mapOf(DataTypes.TEXT, ADDR), Map.of("k", new LinkedHashMap<>())));
        assertFalse(hasNoCodec(CodecRegistry.DEFAULT, DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT), Map.of("k", 1)));

        assertTrue(hasNoCodec(new DefaultCodecRegistry("fix-20261214-stock"), ADDR, map));
        assertFalse(hasNoCodec(new DefaultCodecRegistry("fix-20261214-own-builtins", TypeCodecs.INT, TypeCodecs.TEXT), ADDR, map));
    }

    private static final UserDefinedType INT_VEC = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("ivec"))
            .withField(CqlIdentifier.fromInternal("vi"), DataTypes.vectorOf(DataTypes.INT, 2))
            .withField(CqlIdentifier.fromInternal("lvi"), DataTypes.listOf(DataTypes.vectorOf(DataTypes.INT, 2)))
            .build();

    private static final UserDefinedType INT_VEC_HOLDER = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("ivech"))
            .withField(CqlIdentifier.fromInternal("w"), INT_VEC)
            .build();

    /**
     * A vector element out of the range of its integer element type fails with {@code ArithmeticException}, as for an integer
     * column, now naming the parameter (and, in a UDT, the field by its path), as a lossy element's
     * {@code IllegalArgumentException} does. For colliding vector keys, report the entry index without printing the input array.
     */
    @Test
    public void vectorErrorsIdentifyTheParameterAndTheDuplicateKeyIndex() {
        try (Fixture fixture = Fixture.of(DataTypes.vectorOf(DataTypes.INT, 2))) {
            final ArithmeticException e = assertThrows(ArithmeticException.class, () -> fixture.bind(List.of(Long.MAX_VALUE, 1L), 1));
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("vector<int, 2>"), e.getMessage());
            assertInstanceOf(ArithmeticException.class, e.getCause());
        }

        try (Fixture fixture = Fixture.of(DataTypes.listOf(DataTypes.vectorOf(DataTypes.INT, 2)))) {
            final ArithmeticException e = assertThrows(ArithmeticException.class, () -> fixture.bind(List.of(List.of(Long.MAX_VALUE, 1L)), 1));
            assertTrue(e.getMessage().contains("parameter 'c'"), e.getMessage());
        }

        try (Fixture fixture = Fixture.of(INT_VEC)) {
            assertNames(assertThrows(ArithmeticException.class, () -> fixture.bind(mapOf("vi", List.of(Long.MAX_VALUE, 1L)), 1)), "vi");
            assertNames(assertThrows(ArithmeticException.class, () -> fixture.bind(mapOf("lvi", List.of(List.of(Long.MAX_VALUE, 1L))), 1)), "lvi");
        }

        try (Fixture fixture = Fixture.of(INT_VEC_HOLDER)) {
            assertNames(assertThrows(ArithmeticException.class, () -> fixture.bind(mapOf("w", mapOf("vi", List.of(Long.MAX_VALUE, 1L))), 1)), "w.vi");
        }

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(DataTypes.vectorOf(DataTypes.FLOAT, 2), DataTypes.INT))) {
            final Map<Object, Object> keys = new LinkedHashMap<>();
            keys.put(List.of(1.0f, 2.0f), 1);
            keys.put(new Float[] { 1.0f, 2.0f }, 2);
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(keys, 1));
            assertTrue(e.getMessage().contains("key of entry 1") && e.getMessage().contains("vector<float, 2>"), e.getMessage());
            assertFalse(e.getMessage().contains("[1.0, 2.0]") || e.getMessage().contains("[Ljava"), e.getMessage());
        }
    }

    // ---- vector<date>: day range; mixed vector representations in a collection -------------------------------------------

    private static final UserDefinedType DATE_VEC = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("dvec"))
            .withField(CqlIdentifier.fromInternal("d"), DataTypes.vectorOf(DataTypes.DATE, 1))
            .build();

    /**
     * A day outside the range of a CQL {@code date} bound in a {@code vector<date, n>} (a {@code CqlVector}, a {@code List}, in a
     * {@code list} of vectors and as a UDT field) is rejected as in a {@code list<date>}: the driver's date codec stored epoch day
     * 2147483648 as -2147483648, silently. A day in range binds.
     */
    @Test
    public void testAnOutOfRangeDayInAVectorOfDatesIsRejected() {
        final LocalDate tooLate = LocalDate.ofEpochDay(2147483648L);
        final LocalDate day = LocalDate.of(2024, 6, 21);

        try (Fixture fixture = Fixture.of(DataTypes.vectorOf(DataTypes.DATE, 2))) {
            for (final Object vector : List.of(CqlVector.newInstance(day, tooLate), List.of(day, tooLate))) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(vector, 1));
                assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("outside the range of a CQL date"), e.getMessage());
            }

            assertEquals(CqlVector.newInstance(day, day), fixture.bind(List.of(day, day), 1));
        }

        try (Fixture fixture = Fixture.of(DataTypes.listOf(DataTypes.vectorOf(DataTypes.DATE, 1)))) {
            assertThrows(IllegalArgumentException.class, () -> fixture.bind(List.of(CqlVector.newInstance(tooLate)), 1));
            assertThrows(IllegalArgumentException.class, () -> fixture.bind(List.of(List.of(tooLate)), 1));
        }

        try (Fixture fixture = Fixture.of(DATE_VEC)) {
            assertNames(assertThrows(IllegalArgumentException.class, () -> fixture.bind(mapOf("d", List.of(tooLate)), 1)), "d");
            assertEquals(CqlVector.newInstance(day), ((UdtValue) fixture.bind(mapOf("d", List.of(day)), 1)).getObject(0));
        }
    }

    /**
     * A {@code list} of vectors holding a driver {@code CqlVector} before a {@code List} (or an array) binds each as a
     * {@code CqlVector}: the list codec, which looks at the first element only, accepted the value, so the {@code List} was left
     * and the driver failed to encode it ({@code IllegalArgumentException}). The same holds for a {@code map} value.
     */
    @Test
    public void testACollectionMixingDriverVectorsAndListsBindsEachAsAVector() {
        final CqlVector<Float> first = CqlVector.newInstance(1.0f, 2.0f);
        final CqlVector<Float> second = CqlVector.newInstance(3.0f, 4.0f);

        try (Fixture fixture = Fixture.of(DataTypes.listOf(DataTypes.vectorOf(DataTypes.FLOAT, 2)))) {
            assertEquals(List.of(first, second), fixture.bind(List.of(first, List.of(3.0f, 4.0f)), 1));
            assertEquals(List.of(first, second), fixture.bind(List.of(first, new float[] { 3.0f, 4.0f }), 1));
            assertEquals(List.of(first, second), fixture.bind(List.of(first, second), 1));
        }

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(DataTypes.TEXT, DataTypes.vectorOf(DataTypes.FLOAT, 2)))) {
            final Map<String, Object> values = new LinkedHashMap<>();
            values.put("a", first);
            values.put("b", List.of(3.0f, 4.0f));
            assertEquals(Map.of("a", first, "b", second), fixture.bind(values, 1));
        }
    }
}
