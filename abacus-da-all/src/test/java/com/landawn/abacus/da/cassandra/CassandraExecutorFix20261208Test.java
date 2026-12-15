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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.Serializable;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.data.TupleValue;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.TupleType;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.MappingCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Optional;

/**
 * Regression tests of the 2026-12-08 fixes in the driver 4 {@link CassandraExecutor}: a collection of UDT or tuple values read
 * into a text target (also with an empty first element), the text rules of a UDT field map for a wrapper of text, a map row
 * class that cannot be created and an empty result, base64 text read into a {@code ByteBuffer} (alone, in a set or as a map key),
 * a collection of blobs read into text, an {@code inet} read into a text target other than a {@code String}, a UDT's field map
 * bound to a UDT column (and a {@code Map} naming no field, which is not), field maps in a collection of another kind, an array
 * or a wrapper, a container of another kind than its column, and the parameter a codec's {@code ClassCastException} is
 * reported for.
 */
public class CassandraExecutorFix20261208Test {

    private static final UserDefinedType ADDR = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("addr"))
            .withField(CqlIdentifier.fromInternal("street"), DataTypes.TEXT)
            .withField(CqlIdentifier.fromInternal("zip"), DataTypes.INT)
            .build();

    private static final UserDefinedType INNER = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("inner"))
            .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
            .build();

    private static final UserDefinedType HOLDER = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("holder"))
            .withField(CqlIdentifier.fromInternal("lst"), DataTypes.listOf(INNER, true))
            .withField(CqlIdentifier.fromInternal("n"), DataTypes.INT)
            .build();

    private static final TupleType INT_TEXT = DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT);

    private static UdtValue addr(final String street, final int zip) {
        return ADDR.newValue().setString(0, street).setInt(1, zip);
    }

    private static ColumnDefinitions definitions(final String... names) {
        final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(definitions.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(DataTypes.TEXT);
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

    /** One property per column name; each test reads one driver value into one or more of them. */
    public static class Texts {
        private String s;
        private Optional<String> os;
        private StringBuilder sb;
        private StringBuffer sbuf;
        private CharSequence cs;
        private Holder<String> hs;
        private List<String> ls;
        private Comparable<String> cmp;
        private Serializable ser;
        private Object obj;
        private Map<String, Optional<String>> mo;
        private Map<String, Holder<String>> mh;
        private Map<String, String> ms;
        private ByteBuffer bb;
        private List<ByteBuffer> lbb;
        private Optional<ByteBuffer> obb;
        private ByteBuffer[] abb;
        private Set<ByteBuffer> sbb;
        private Map<ByteBuffer, String> mbb;
        private List<Set<ByteBuffer>> lsbb;

        public Set<ByteBuffer> getSbb() {
            return sbb;
        }

        public void setSbb(final Set<ByteBuffer> sbb) {
            this.sbb = sbb;
        }

        public Map<ByteBuffer, String> getMbb() {
            return mbb;
        }

        public void setMbb(final Map<ByteBuffer, String> mbb) {
            this.mbb = mbb;
        }

        public List<Set<ByteBuffer>> getLsbb() {
            return lsbb;
        }

        public void setLsbb(final List<Set<ByteBuffer>> lsbb) {
            this.lsbb = lsbb;
        }

        public String getS() {
            return s;
        }

        public void setS(final String s) {
            this.s = s;
        }

        public Optional<String> getOs() {
            return os;
        }

        public void setOs(final Optional<String> os) {
            this.os = os;
        }

        public StringBuilder getSb() {
            return sb;
        }

        public void setSb(final StringBuilder sb) {
            this.sb = sb;
        }

        public StringBuffer getSbuf() {
            return sbuf;
        }

        public void setSbuf(final StringBuffer sbuf) {
            this.sbuf = sbuf;
        }

        public CharSequence getCs() {
            return cs;
        }

        public void setCs(final CharSequence cs) {
            this.cs = cs;
        }

        public Holder<String> getHs() {
            return hs;
        }

        public void setHs(final Holder<String> hs) {
            this.hs = hs;
        }

        public List<String> getLs() {
            return ls;
        }

        public void setLs(final List<String> ls) {
            this.ls = ls;
        }

        public Comparable<String> getCmp() {
            return cmp;
        }

        public void setCmp(final Comparable<String> cmp) {
            this.cmp = cmp;
        }

        public Serializable getSer() {
            return ser;
        }

        public void setSer(final Serializable ser) {
            this.ser = ser;
        }

        public Object getObj() {
            return obj;
        }

        public void setObj(final Object obj) {
            this.obj = obj;
        }

        public Map<String, Optional<String>> getMo() {
            return mo;
        }

        public void setMo(final Map<String, Optional<String>> mo) {
            this.mo = mo;
        }

        public Map<String, Holder<String>> getMh() {
            return mh;
        }

        public void setMh(final Map<String, Holder<String>> mh) {
            this.mh = mh;
        }

        public Map<String, String> getMs() {
            return ms;
        }

        public void setMs(final Map<String, String> ms) {
            this.ms = ms;
        }

        public ByteBuffer getBb() {
            return bb;
        }

        public void setBb(final ByteBuffer bb) {
            this.bb = bb;
        }

        public List<ByteBuffer> getLbb() {
            return lbb;
        }

        public void setLbb(final List<ByteBuffer> lbb) {
            this.lbb = lbb;
        }

        public Optional<ByteBuffer> getObb() {
            return obb;
        }

        public void setObb(final Optional<ByteBuffer> obb) {
            this.obb = obb;
        }

        public ByteBuffer[] getAbb() {
            return abb;
        }

        public void setAbb(final ByteBuffer[] abb) {
            this.abb = abb;
        }
    }

    // The value of every column of names read from one row holding value in each of them, by toEntity and by extractData (which
    // must agree), keyed by column name.
    private static Map<String, Object> read(final Object value, final String... names) {
        final ColumnDefinitions definitions = definitions(names);
        final Object[] values = new Object[names.length];
        Arrays.fill(values, value);

        final Texts entity = CassandraExecutor.toEntity(row(definitions, values), Texts.class);
        final Dataset dataset = CassandraExecutor.extractData(resultSet(definitions, row(definitions, values)), Texts.class);
        final Map<String, Object> result = new LinkedHashMap<>();

        for (final String name : names) {
            final Object fromEntity = com.landawn.abacus.parser.ParserUtil.getBeanInfo(Texts.class).getPropValue(entity, name);
            final Object fromDataset = dataset.getColumn(name).get(0);
            assertEquals(describe(fromEntity), describe(fromDataset), "toEntity and extractData differ for " + name);
            result.put(name, fromEntity);
        }

        return result;
    }

    // A comparable rendering of a read value: the class and content of text, buffers by position and remaining bytes.
    private static String describe(final Object value) {
        if (value instanceof final Optional<?> optional) {
            return "Optional[" + (optional.isPresent() ? describe(optional.get()) : "") + "]";
        } else if (value instanceof final Holder<?> holder) {
            return "Holder[" + describe(holder.value()) + "]";
        } else if (value instanceof final ByteBuffer buffer) {
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return "ByteBuffer(pos=" + buffer.position() + ", " + Arrays.toString(bytes) + ")";
        } else if (value instanceof final Object[] array) {
            return "Array" + describe(Arrays.asList(array));
        } else if (value instanceof final List<?> list) {
            final List<String> elements = new ArrayList<>();
            list.forEach(element -> elements.add(describe(element)));
            return elements.toString();
        } else if (value instanceof final Set<?> set) {
            final List<String> elements = new ArrayList<>();
            set.forEach(element -> elements.add(describe(element)));
            elements.sort(null);
            return "Set" + elements;
        } else if (value instanceof final Map<?, ?> map) {
            final Map<String, String> entries = new java.util.TreeMap<>();
            map.forEach((key, entryValue) -> entries.put(key instanceof ByteBuffer ? describe(key) : String.valueOf(key), describe(entryValue)));
            return entries.toString();
        }

        return value == null ? "null" : value.getClass().getSimpleName() + ":" + value;
    }

    private static void assertTextTargets(final String expected, final Object driverValue) {
        final Map<String, Object> values = read(driverValue, "s", "os", "sb", "cs", "hs");

        assertEquals(expected, values.get("s"));
        assertEquals(Optional.of(expected), values.get("os"));
        assertInstanceOf(StringBuilder.class, values.get("sb"));
        assertEquals(expected, values.get("sb").toString());
        assertEquals(expected, values.get("cs"));
        assertEquals(expected, ((Holder<?>) values.get("hs")).value());

        // A single-value text target of a one-column row (no declared type).
        final ColumnDefinitions one = definitions("c");
        assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, driverValue)), String.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, driverValue)), StringBuilder.class).get(0).toString());
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, driverValue)), CharSequence.class).get(0));
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, driverValue)), StringBuffer.class).get(0).toString());
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, driverValue)), String[].class).get(0)[0]);
    }

    /**
     * A {@code list}, {@code set} or {@code map} whose elements are driver UDT or tuple values, read into a text property (a
     * {@code String}, {@code Optional<String>}, {@code StringBuilder}, {@code CharSequence} or {@code Holder<String>}) or a
     * single-value text target, is its CQL literal; it failed the row with {@code ParsingException}. A {@code List<String>}
     * property keeps holding each element's text.
     */
    @Test
    public void testCollectionOfUdtOrTupleValuesReadIntoTextIsItsCqlLiteral() {
        assertTextTargets("[{street:'x',zip:9},{street:'y',zip:8}]", new ArrayList<>(List.of(addr("x", 9), addr("y", 8))));
        assertTextTargets("{{street:'y',zip:8}}", new LinkedHashSet<>(List.of(addr("y", 8))));
        assertTextTargets("{'k':{street:'z',zip:7}}", new LinkedHashMap<>(Map.of("k", addr("z", 7))));
        assertTextTargets("[(1,'a')]", new ArrayList<>(List.of(INT_TEXT.newValue(1, "a"))));
        assertTextTargets("[[{street:'x',zip:9}]]", new ArrayList<>(List.of(List.of(addr("x", 9)))));

        // An empty first element tells nothing about the element type (the registry's inference took it for a list of booleans
        // and failed with ClassCastException).
        assertTextTargets("[[],[{street:'x',zip:9}]]", new ArrayList<>(List.of(List.of(), List.of(addr("x", 9)))));
        final Map<String, List<UdtValue>> emptyFirst = new LinkedHashMap<>();
        emptyFirst.put("a", List.of());
        emptyFirst.put("b", List.of(addr("z", 7)));
        assertTextTargets("{'a':[],'b':[{street:'z',zip:7}]}", emptyFirst);
        assertTextTargets("[{},{{street:'y',zip:8}}]", new ArrayList<>(List.of(Set.of(), Set.of(addr("y", 8)))));
        assertEquals(List.of("[]", "[{street:'x',zip:9}]"), read(new ArrayList<>(List.of(List.of(), List.of(addr("x", 9)))), "ls").get("ls"));
        assertEquals(Map.of("a", "[]", "b", "[{street:'z',zip:7}]"), read(emptyFirst, "ms").get("ms"));
        // Scalars beside the UDTs are written as their own CQL literals.
        final Map<Integer, List<UdtValue>> intKeys = new LinkedHashMap<>();
        intKeys.put(1, List.of(addr("x", 9)));
        assertTextTargets("{1:[{street:'x',zip:9}]}", intKeys);

        assertEquals(List.of("{street:'x',zip:9}", "{street:'y',zip:8}"), read(new ArrayList<>(List.of(addr("x", 9), addr("y", 8))), "ls").get("ls"));

        // A collection without driver UDT or tuple values keeps the ordinary text conversion.
        assertEquals("[1, 2]", read(new ArrayList<>(List.of(1, 2)), "s").get("s"));
    }

    /**
     * A bare UDT or tuple value read into a single-value text target ({@code toList(resultSet, String.class)}) is its CQL text,
     * as a {@code String} property of that column holds it; it failed with {@code ParsingException}.
     */
    @Test
    public void testUdtOrTupleValueReadIntoASingleValueTextTargetIsItsCqlText() {
        final TupleValue tuple = INT_TEXT.newValue(1, "a");

        assertTextTargets("{street:'s1',zip:9}", addr("s1", 9));
        assertTextTargets("(1,'a')", tuple);

        // A raw target keeps the driver value.
        final ColumnDefinitions one = definitions("c");
        assertSame(tuple, CassandraExecutor.toList(resultSet(one, row(one, tuple)), TupleValue.class).get(0));
    }

    /**
     * A UDT read into a field map whose value type wraps text ({@code Map<String, Optional<String>>},
     * {@code Map<String, Holder<String>>}) holds a collection field of UDTs as its CQL literal, as a
     * {@code Map<String, String>} does; the row failed with {@code ParsingException}.
     */
    @Test
    public void testUdtFieldMapOfWrappedTextHoldsACollectionOfUdtsAsItsCqlLiteral() {
        final UdtValue holder = HOLDER.newValue()
                .setList(0, List.of(INNER.newValue().setInt(0, 1), INNER.newValue().setInt(0, 2)), UdtValue.class)
                .setInt(1, 5);
        final Map<String, Object> values = read(holder, "ms", "mo", "mh");

        assertEquals(Map.of("lst", "[{a:1},{a:2}]", "n", "5"), values.get("ms"));
        assertEquals(Map.of("lst", Optional.of("[{a:1},{a:2}]"), "n", Optional.of("5")), values.get("mo"));

        final Map<?, ?> holders = (Map<?, ?>) values.get("mh");
        assertEquals("[{a:1},{a:2}]", ((Holder<?>) holders.get("lst")).value());
        assertEquals("5", ((Holder<?>) holders.get("n")).value());
    }

    public abstract static class AbstractRowMap extends java.util.AbstractMap<String, Object> {
    }

    /**
     * A map row class that cannot be created ({@code SequencedMap}, an abstract {@code AbstractMap} subclass) and an EMPTY
     * result is an empty list, as in earlier versions: the map factory is resolved at the first row. A row still fails.
     */
    @Test
    public void testAnEmptyResultOfAnUncreatableMapRowClassIsAnEmptyList() {
        final ColumnDefinitions definitions = definitions("id");

        for (final Class<?> rowClass : new Class<?>[] { SequencedMap.class, AbstractRowMap.class }) {
            assertEquals(List.of(), CassandraExecutor.toList(resultSet(definitions), rowClass), rowClass.getName());
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(resultSet(definitions, row(definitions, 1)), rowClass),
                    rowClass.getName());
        }

        // A map row class that can be created is filled as before, each row a new map.
        final List<LinkedHashMap> rows = CassandraExecutor.toList(resultSet(definitions, row(definitions, 1), row(definitions, 2)), LinkedHashMap.class);
        assertEquals(List.of(Map.of("id", 1), Map.of("id", 2)), rows);
    }

    /**
     * Text of a {@code text} column (the base64 text a {@code ByteBuffer} bound to it is stored as) read into a
     * {@code ByteBuffer} target or property, alone, in an {@code Optional}, or as an element of a list or array, is a buffer of
     * the decoded bytes positioned at 0; it came back positioned at its limit, with nothing remaining.
     */
    @Test
    public void testBase64TextReadIntoAByteBufferIsPositionedAtZero() {
        final String readable = "ByteBuffer(pos=0, [65, 66])";
        final Map<String, Object> values = read("QUI=", "bb", "obb");

        assertEquals(readable, describe(values.get("bb")));
        assertEquals("Optional[" + readable + "]", describe(values.get("obb")));

        // The container's text form: a JSON array of base64 texts.
        final Map<String, Object> containers = read("[\"QUI=\", \"QUM=\"]", "lbb", "abb");
        assertEquals("[" + readable + ", ByteBuffer(pos=0, [65, 67])]", describe(containers.get("lbb")));
        assertEquals("Array[" + readable + ", ByteBuffer(pos=0, [65, 67])]", describe(containers.get("abb")));

        final ColumnDefinitions one = definitions("c");
        assertEquals(readable, describe(CassandraExecutor.toList(resultSet(one, row(one, "QUI=")), ByteBuffer.class).get(0)));
        assertEquals(readable, describe(CassandraExecutor.toList(resultSet(one, row(one, new StringBuilder("QUI="))), ByteBuffer.class).get(0)));

        // Empty text is an empty buffer, and text that is not base64 is rejected, as before.
        assertEquals("ByteBuffer(pos=0, [])", describe(read("", "bb").get("bb")));
        assertThrows(IllegalArgumentException.class, () -> read("not base64!", "bb"));
    }

    /**
     * An {@code inet} value read into a text target other than a {@code String} ({@code CharSequence}, {@code StringBuilder},
     * {@code StringBuffer}, {@code Comparable}) is the address text, as a {@code String} target receives it; such a target
     * received {@code "/127.0.0.1"}. A target the address already is an instance of keeps it.
     */
    @Test
    public void testInetReadIntoAnyTextTargetIsTheAddressText() throws Exception {
        final InetAddress address = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final Map<String, Object> values = read(address, "s", "os", "sb", "sbuf", "cs", "cmp", "ls", "ser", "obj");

        assertEquals("127.0.0.1", values.get("s"));
        assertEquals(Optional.of("127.0.0.1"), values.get("os"));
        assertInstanceOf(StringBuilder.class, values.get("sb"));
        assertEquals("127.0.0.1", values.get("sb").toString());
        assertInstanceOf(StringBuffer.class, values.get("sbuf"));
        assertEquals("127.0.0.1", values.get("sbuf").toString());
        assertEquals("127.0.0.1", values.get("cs"));
        assertEquals("127.0.0.1", values.get("cmp"));
        assertEquals(List.of("127.0.0.1"), values.get("ls"));
        assertSame(address, values.get("ser"));
        assertSame(address, values.get("obj"));

        final ColumnDefinitions one = definitions("c");
        assertEquals("127.0.0.1", CassandraExecutor.toList(resultSet(one, row(one, address)), CharSequence.class).get(0));
        assertEquals("127.0.0.1", CassandraExecutor.toList(resultSet(one, row(one, address)), StringBuffer.class).get(0).toString());
        assertEquals("127.0.0.1", CassandraExecutor.toList(resultSet(one, row(one, address)), Comparable.class).get(0));
        assertSame(address, CassandraExecutor.toList(resultSet(one, row(one, address)), Serializable.class).get(0));
    }

    // ---- binding ----------------------------------------------------------------------------------------------------------

    private static final class Fixture implements AutoCloseable {
        final List<Object[]> binds = new ArrayList<>();
        final CassandraExecutor executor;

        // driverLookup: the prepared statement's bind looks each value's codec up and encodes it, as the driver does
        // (codecFor(type, value).encode(value)).
        Fixture(final CodecRegistry registry, final boolean driverLookup, final String[] names, final DataType... types) {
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

                if (driverLookup) {
                    for (int i = 0; i < values.length; i++) {
                        // The driver encodes a token without a codec lookup.
                        if (values[i] != null && !(values[i] instanceof com.datastax.oss.driver.api.core.metadata.token.Token)) {
                            registry.codecFor(types[i], values[i]).encode(values[i], com.datastax.oss.driver.api.core.ProtocolVersion.DEFAULT);
                        }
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
            return new Fixture(CodecRegistry.DEFAULT, true, new String[] { "c", "id" }, type, DataTypes.INT);
        }

        static Fixture single(final DataType type) {
            return new Fixture(CodecRegistry.DEFAULT, true, new String[] { "c" }, type);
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

    private static final String POSITIONAL = "UPDATE t SET c = ? WHERE id = ?";
    private static final String NAMED = "UPDATE t SET c = :c WHERE id = :id";
    private static final String SINGLE_POSITIONAL = "UPDATE t SET c = ? WHERE id = 1";
    private static final String SINGLE_NAMED = "UPDATE t SET c = :c WHERE id = 1";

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

    private static Map<String, Object> fieldMap(final String street, final Integer zip) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("street", street);
        map.put("zip", zip);
        return map;
    }

    /**
     * A {@code Map} bound to a UDT column is written as that UDT, each field from the entry named after it, on every bind
     * path: positional and named values, a bean property, a wrapper's content, a batch row, and the single parameter of a
     * one-marker query. It failed with a bare {@code ClassCastException} (the single parameter with "Missing required
     * parameter"). A UDT column read into a {@code Map} property therefore binds back unchanged.
     */
    @Test
    public void testAMapBoundToAUdtColumnIsWrittenAsTheUdt() {
        final UdtValue expected = addr("x", 5);

        try (Fixture fixture = Fixture.of(ADDR)) {
            assertEquals(expected, fixture.bind(POSITIONAL, fieldMap("x", 5), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(fieldMap("x", 5), 1))[0]);
            assertEquals(expected, fixture.bind(NAMED, Map.of("c", fieldMap("x", 5), "id", 1))[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, java.util.Optional.of(fieldMap("x", 5)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Holder.of(fieldMap("x", 5)), 1)[0]);

            // A field without an entry is null, entries naming no field are ignored, and a UDT of null fields is written from a
            // Map with a field mapped to null.
            assertEquals(ADDR.newValue().setString(0, "x"), fixture.bind(POSITIONAL, Map.of("street", "x", "other", 1), 1)[0]);
            assertEquals(ADDR.newValue(), fixture.bind(POSITIONAL, fieldMap(null, null), 1)[0]);

            // The value read from the column into a Map<String, Object> property binds back as the same UDT.
            final ColumnDefinitions definitions = definitions("c", "id");
            final MapBean bean = CassandraExecutor.toEntity(row(definitions, expected, 7), MapBean.class);
            assertEquals(fieldMap("x", 5), bean.getC());
            final Object[] bound = fixture.bind(NAMED, bean);
            assertEquals(expected, bound[0]);
            assertEquals(7, bound[1]);

            // A batch row.
            fixture.binds.clear();
            fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(fieldMap("x", 5), 1), List.of(fieldMap("y", 6), 2)), BatchType.UNLOGGED);
            assertEquals(2, fixture.binds.size());
            assertEquals(expected, fixture.binds.get(0)[0]);
            assertEquals(addr("y", 6), fixture.binds.get(1)[0]);

            // A driver value is bound as it is.
            assertSame(expected, fixture.bind(POSITIONAL, expected, 1)[0]);

            // A value of the wrong type for its field is reported by the driver's exception type, with the field's CQL type and
            // the value's class, in a message that names the parameter and the field; the driver's own exception is the cause.
            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Map.of("street", "x", "zip", 5L), 1));
            assertEquals(DataTypes.INT, e.getCqlType());
            assertEquals(GenericType.of(Long.class), e.getJavaType());
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("'zip'"), e.getMessage());
            assertInstanceOf(CodecNotFoundException.class, e.getCause());
            assertTrue(assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", Map.of("street", 5), "id", 1))).getMessage()
                    .contains("'street'"));
        }
    }

    /**
     * The single parameter of a one-marker query for a UDT column: a {@code Map} with an entry named after one of the UDT's
     * fields is the column value (it failed with "Missing required parameter"); a {@code Map} keyed by the marker's name is
     * still the named-parameter container, and one naming neither still misses its parameter.
     */
    @Test
    public void testASingleMapParameterForAUdtColumn() {
        final UdtValue expected = addr("x", 5);

        try (Fixture fixture = Fixture.single(ADDR)) {
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, fieldMap("x", 5))[0]);
            assertEquals(expected, fixture.bind(SINGLE_NAMED, fieldMap("x", 5))[0]);
            assertEquals(ADDR.newValue().setInt(1, 5), fixture.bind(SINGLE_POSITIONAL, Map.of("zip", 5))[0]);

            // The named-parameter container, whose value is the field map.
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, Map.of("c", fieldMap("x", 5)))[0]);
            assertEquals(expected, fixture.bind(SINGLE_NAMED, Map.of("c", fieldMap("x", 5)))[0]);

            // A one-element positional container.
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, List.of(fieldMap("x", 5)))[0]);

            // Neither the marker's name nor a field name: a named-parameter container without its parameter.
            for (final Map<String, Object> map : List.<Map<String, Object>> of(Map.of("id", 7), new LinkedHashMap<>())) {
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_POSITIONAL, map)).getMessage().contains("Missing required"));
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_NAMED, map)).getMessage().contains("Missing required"));
            }
        }
    }

    /**
     * The {@code Map} elements, keys and values bound for the UDTs of a {@code list}, {@code set} or {@code map} column are
     * written as those UDTs: a {@code List} of field maps for a {@code list<frozen<udt>>} column (the form the column read
     * into a {@code List<Map<String, Object>>} property has) was bound unchanged and failed in the driver.
     */
    @Test
    public void testFieldMapsBoundForTheUdtsOfACollectionColumn() {
        final List<UdtValue> expected = List.of(addr("x", 5), addr("y", 6));
        final List<Map<String, Object>> maps = List.of(fieldMap("x", 5), fieldMap("y", 6));

        try (Fixture fixture = Fixture.of(DataTypes.listOf(ADDR, true))) {
            assertEquals(expected, fixture.bind(POSITIONAL, maps, 1)[0]);
            assertEquals(expected, fixture.bind(NAMED, Map.of("c", maps, "id", 1))[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, java.util.Optional.of(maps), 1)[0]);

            // Driver values are bound as they are (no copy).
            assertSame(expected, fixture.bind(POSITIONAL, expected, 1)[0]);
        }

        try (Fixture fixture = Fixture.single(DataTypes.listOf(ADDR, true))) {
            // The single parameter: the column value (two elements), and a one-element list, which is no UDT list's element.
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
            // The single Map parameter that is not keyed by the marker's name is the column value.
            assertEquals(Map.of("k", addr("x", 5)), fixture.bind(SINGLE_POSITIONAL, Map.of("k", fieldMap("x", 5)))[0]);
            assertEquals(Map.of("k", addr("x", 5)), fixture.bind(SINGLE_NAMED, Map.of("k", fieldMap("x", 5)))[0]);
        }
    }

    // A codec for a UDT (street text, zip int) <-> a Map; its use is visible in the street it writes ("codec:" + street).
    @SuppressWarnings("rawtypes")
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
     * A codec registered for the UDT and a {@code Map} keeps its precedence: for a UDT column the {@code Map} is bound as it
     * is, for the codec to encode; among the elements of a list, where the driver cannot select that codec by the value, each
     * {@code Map} is encoded by it (not written field by field).
     */
    @Test
    public void testARegisteredMapCodecForTheUdtStillEncodesTheMap() {
        // As a prepared statement's variable types are, the UDT is attached to the session's registry.
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix-20261208-map-codec");
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("addr"))
                .withField(CqlIdentifier.fromInternal("street"), DataTypes.TEXT)
                .withField(CqlIdentifier.fromInternal("zip"), DataTypes.INT)
                .withAttachmentPoint(new com.datastax.oss.driver.api.core.detach.AttachmentPoint() {
                    @Override
                    public com.datastax.oss.driver.api.core.ProtocolVersion getProtocolVersion() {
                        return com.datastax.oss.driver.api.core.ProtocolVersion.V4;
                    }

                    @Override
                    public CodecRegistry getCodecRegistry() {
                        return registry;
                    }
                })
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

    /**
     * A collection or map of another kind than its column (a {@code List} for a tuple or UDT column, a {@code Map} for an
     * {@code int} column) fails with the driver's {@code CodecNotFoundException}, as documented, naming the column type and the
     * value's class; the driver's codec inference failed with a bare {@code ClassCastException}, which is kept as the cause. A
     * UDT's field map for a {@code list} or {@code set} column of that UDT fails the same way on every path, also wrapped.
     */
    @Test
    public void testAContainerOfAnotherKindThanItsColumnFailsWithCodecNotFound() {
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
                // A Map for a list or set column holding UDTs is no field map of anything, bare or wrapped (it was converted to a
                // one-element list and written as a list of one UDT).
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, fieldMap("x", 5), 1));
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, java.util.Optional.of(fieldMap("x", 5)), 1));
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", fieldMap("x", 5), "id", 1)));
                assertEquals(0, fixture.binds.size());
            }

            try (Fixture fixture = Fixture.single(collectionType)) {
                // The positional SP path with one marker.
                assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.update(MapBean.class, Map.of("c", fieldMap("x", 5)), com.landawn.abacus.query.Filters.expr("id = 1")));
                assertEquals(0, fixture.binds.size());
            }
        }
    }

    // The driver's list codec rejects an element of the list bound as the first parameter of POSITIONAL.
    private static void assertInvalidElement(final Fixture fixture, final Object list) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, list, 1), describe(list));
        assertTrue(e.getMessage().contains("Invalid type for element"), e.getMessage());
    }

    /**
     * A {@code Map} that names no field of the UDT is not written as a UDT of {@code null} fields, on any bind path: an empty
     * {@code Map}, a field name in another case, a typo, or a {@code Map} that cannot hold {@code String} keys is bound
     * unchanged and rejected as before, also among the elements of a collection column; a silent all-null UDT would overwrite the
     * stored one. An empty {@code Map} fails as any other such {@code Map} does, with a {@code CodecNotFoundException} (it failed
     * with the bare {@code ClassCastException} of the UDT codec the driver infers for an empty value).
     */
    @Test
    public void testAMapNamingNoFieldOfTheUdtIsNotWrittenAsAUdt() {
        final java.util.TreeMap<Integer, String> intKeys = new java.util.TreeMap<>(Map.of(1, "x"));

        try (Fixture fixture = Fixture.of(ADDR)) {
            for (final Map<?, ?> map : List.of(new LinkedHashMap<>(), Map.of("Street", "s"), Map.of("bogus", 1), intKeys)) {
                final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, map, 1), map.toString());
                assertEquals(ADDR, e.getCqlType(), map.toString());
                assertEquals(GenericType.of(map.getClass()), e.getJavaType(), map.toString());
                assertInstanceOf(ClassCastException.class, e.getCause(), map.toString());
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", map, "id", 1)), map.toString());
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, java.util.Optional.of(map), 1), map.toString());
                assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(map, 1)), BatchType.UNLOGGED), map.toString());
            }

            // An empty List for the UDT column too: the column's codec the driver infers for it does not accept it.
            assertEquals(ADDR, assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, new ArrayList<>(), 1)).getCqlType());
            assertEquals(0, fixture.binds.size());
        }

        try (Fixture fixture = Fixture.single(ADDR)) {
            // The single parameter of a one-marker query: a named-parameter container without its parameter, as before (a TreeMap
            // of Integer keys failed its lookup with a bare ClassCastException).
            for (final Map<?, ?> map : List.of(new LinkedHashMap<>(), Map.of("Street", "s"), intKeys)) {
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_POSITIONAL, map), map.toString()).getMessage()
                        .contains("Missing required parameter: 'c'"), map.toString());
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_NAMED, map), map.toString()).getMessage()
                        .contains("Missing required parameter: 'c'"), map.toString());
            }

            // The positional SP path with one marker: update(Class, props, condition) with a condition without parameters.
            for (final Map<?, ?> map : List.of(new LinkedHashMap<>(), Map.of("Street", "s"), intKeys)) {
                assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.update(MapBean.class, Map.of("c", map), com.landawn.abacus.query.Filters.expr("id = 1")), map.toString());
            }

            assertEquals(0, fixture.binds.size());
        }

        try (Fixture fixture = Fixture.of(DataTypes.listOf(ADDR, true))) {
            for (final Map<?, ?> map : List.of(Map.of("Street", "s"), intKeys)) {
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(map), 1), map.toString());
            }

            // Beside a field map too (in a list or an array): the list is not bound with a UDT of null fields in it; the driver's
            // list codec, selected by the UDT the field map became, rejects the Map as an element of the wrong type. So it does an
            // empty Map alone, for whose list the driver infers the UDT's codec itself.
            for (final Map<?, ?> map : List.of(Map.of("Street", "s"), intKeys, new LinkedHashMap<>())) {
                assertInvalidElement(fixture, List.of(fieldMap("x", 5), map));
                assertInvalidElement(fixture, new Object[] { fieldMap("x", 5), map });
            }

            assertInvalidElement(fixture, List.of(new LinkedHashMap<>()));
            assertEquals(0, fixture.binds.size());
        }

        try (Fixture fixture = Fixture.of(DataTypes.mapOf(DataTypes.TEXT, ADDR, true))) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Map.of("k", Map.of("bogus", 1)), 1));
        }
    }

    // A UDT holding a nested UDT, a collection of UDTs and a text field; and one holding that UDT.
    private static final UserDefinedType OUTER = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer"))
            .withField(CqlIdentifier.fromInternal("home"), ADDR)
            .withField(CqlIdentifier.fromInternal("items"), DataTypes.listOf(ADDR, true))
            .withField(CqlIdentifier.fromInternal("tag"), DataTypes.TEXT)
            .build();

    private static final UserDefinedType TOP = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("top"))
            .withField(CqlIdentifier.fromInternal("o"), OUTER)
            .build();

    private static Map<String, Object> mapOf(final Object... keysAndValues) {
        final Map<String, Object> map = new LinkedHashMap<>();

        for (int i = 0; i < keysAndValues.length; i += 2) {
            map.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }

        return map;
    }

    private static void assertNamesNoField(final CodecNotFoundException e, final String fieldPath) {
        assertTrue(e.getMessage().contains("'" + fieldPath + "'") && e.getMessage().contains("names no field of ks.addr"), e.getMessage());
        assertEquals(ADDR, e.getCqlType(), e.getMessage());
    }

    /**
     * A {@code Map} for a NESTED UDT (a UDT field of a field map, at any depth, or a UDT element of a collection field) that
     * names none of its fields, an empty one included, is rejected with a {@code CodecNotFoundException} whose message names the
     * field by its path, on every bind path and by a {@code UDTCodec<Map>} (the value itself too); it was written as a UDT of
     * {@code null} fields, silently. What a UDT reads as (every field named, {@code null} ones too, a {@code null} nested UDT,
     * an empty collection field) is written back unchanged.
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testAMapNamingNoFieldOfANestedUdtIsRejectedAtEveryDepth() {
        final com.datastax.oss.driver.api.core.ProtocolVersion v4 = com.datastax.oss.driver.api.core.ProtocolVersion.V4;
        final CassandraExecutor.UDTCodec<Map> codec = CassandraExecutor.UDTCodec.create(OUTER, Map.class);

        for (final Map<?, ?> noField : List.of(new LinkedHashMap<>(), Map.of("Street", "x"), Map.of("bogus", 1))) {
            try (Fixture fixture = Fixture.of(OUTER)) {
                final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("home", noField), 1));
                assertNamesNoField(e, "home");
                assertTrue(e.getMessage().contains("parameter 'c'"), e.getMessage());

                assertNamesNoField(
                        assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("items", List.of(fieldMap("x", 5), noField)), 1)),
                        "items");
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", mapOf("home", noField), "id", 1))), "home");
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, java.util.Optional.of(mapOf("home", noField)), 1)),
                        "home");
                assertNamesNoField(assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(mapOf("home", noField), 1)), BatchType.UNLOGGED)),
                        "home");
                assertEquals(0, fixture.binds.size());
            }

            try (Fixture fixture = Fixture.single(OUTER)) {
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(SINGLE_POSITIONAL, mapOf("home", noField))), "home");
                assertNamesNoField(assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.update(MapBean.class, Map.of("c", mapOf("home", noField)), com.landawn.abacus.query.Filters.expr("id = 1"))),
                        "home");
                assertEquals(0, fixture.binds.size());
            }

            // Two levels down, the path to the field; and the nested UDT of a UDT element of a list column.
            try (Fixture fixture = Fixture.of(TOP)) {
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("o", mapOf("home", noField)), 1)), "o.home");
            }

            try (Fixture fixture = Fixture.of(DataTypes.listOf(OUTER, true))) {
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(mapOf("home", noField)), 1)), "home");
            }

            // A UDTCodec<Map>: a nested UDT's Map, and the value itself.
            assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> codec.encode(mapOf("home", noField), v4)), "home");
            final CodecNotFoundException root = assertThrows(CodecNotFoundException.class, () -> codec.encode(noField, v4));
            assertTrue(root.getMessage().contains("names no field of ks.outer"), root.getMessage());
            assertEquals(OUTER, root.getCqlType());
        }

        // A Map with a field mapped to null is a UDT of null fields; a null nested UDT is null.
        try (Fixture fixture = Fixture.of(OUTER)) {
            assertEquals(OUTER.newValue().setUdtValue(0, ADDR.newValue()), fixture.bind(POSITIONAL, mapOf("home", mapOf("street", null)), 1)[0]);
            assertEquals(OUTER.newValue().setString(2, "t"), fixture.bind(POSITIONAL, mapOf("home", null, "tag", "t"), 1)[0]);
        }

        // What a UDT reads as is written back: a nested UDT of null fields, an empty collection field, a null nested UDT or text.
        final List<UdtValue> stored = List.of(OUTER.newValue().setUdtValue(0, ADDR.newValue()).setList(1, List.of(), UdtValue.class),
                OUTER.newValue().setList(1, List.of(ADDR.newValue(), addr("x", 5)), UdtValue.class).setString(2, "t"), OUTER.newValue());

        try (Fixture fixture = Fixture.of(OUTER)) {
            for (final UdtValue value : stored) {
                final MapBean bean = CassandraExecutor.toEntity(row(definitions("c", "id"), value, 7), MapBean.class);
                assertEquals(value, fixture.bind(NAMED, bean)[0], value.getFormattedContents());

                final Map<?, ?> decoded = codec.decode(TypeCodecs.udtOf(OUTER).encode(value, v4), v4);
                assertEquals(value, TypeCodecs.udtOf(OUTER).decode(codec.encode(decoded, v4), v4), value.getFormattedContents());
            }
        }
    }

    /**
     * A collection of field maps of another kind than its column, or in an array or a wrapper, still becomes the column's
     * collection with its maps written as UDTs: a {@code Set} of maps for a {@code list} column on the single-marker SP path
     * (an entity update with a condition without parameters) and in an {@code Optional} failed with
     * {@code CodecNotFoundException}; an {@code Object[]} of maps was bound as a list of maps; and a list of a driver UDT value
     * followed by a field map was bound as it is.
     */
    @Test
    public void testFieldMapsInACollectionOfAnotherKindAnArrayAWrapperOrBesideDriverValues() {
        final List<UdtValue> expected = List.of(addr("x", 5), addr("y", 6));
        final Set<Map<String, Object>> set = new LinkedHashSet<>(List.of(fieldMap("x", 5), fieldMap("y", 6)));

        try (Fixture fixture = Fixture.of(DataTypes.listOf(ADDR, true))) {
            assertEquals(expected, fixture.bind(POSITIONAL, set, 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, java.util.Optional.of(set), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Holder.of(java.util.Optional.of(set)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, new Object[] { fieldMap("x", 5), fieldMap("y", 6) }, 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, new Map[] { fieldMap("x", 5), fieldMap("y", 6) }, 1)[0]);

            // A driver value first, a field map after it (the registry infers the list's codec from the first element only).
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(addr("x", 5), fieldMap("y", 6)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(fieldMap("x", 5), addr("y", 6)), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(DataTypes.setOf(ADDR, true))) {
            assertEquals(Set.copyOf(expected), fixture.bind(POSITIONAL, List.of(fieldMap("x", 5), fieldMap("y", 6)), 1)[0]);
        }

        try (Fixture fixture = Fixture.single(DataTypes.listOf(ADDR, true))) {
            // The positional SP path with one marker: update(Class, props, condition) with a condition without parameters.
            fixture.binds.clear();
            fixture.executor.update(MapBean.class, Map.of("c", set), com.landawn.abacus.query.Filters.expr("id = 1"));
            assertEquals(1, fixture.binds.size());
            assertEquals(expected, fixture.binds.get(0)[0]);

            // The single parameter of a one-marker query: a mixed list is the column value.
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, List.of(addr("x", 5), fieldMap("y", 6)))[0]);
        }
    }

    // A value class of the application, and a codec for it whose encode fails with a ClassCastException of its own.
    public static final class Box {
    }

    private static final class FailingBoxCodec extends MappingCodec<String, Box> {
        FailingBoxCodec() {
            super(TypeCodecs.TEXT, GenericType.of(Box.class));
        }

        @Override
        protected Box innerToOuter(final String value) {
            return null;
        }

        @Override
        protected String outerToInner(final Box value) {
            throw new ClassCastException("the codec's own failure");
        }
    }

    /**
     * Only a {@code ClassCastException} of the codec LOOKUP of a collection or map value becomes a
     * {@code CodecNotFoundException}: one that a registered codec throws while encoding an earlier value is rethrown as it is,
     * not reported as a missing codec of a later {@code Map} parameter. A token parameter, which the driver encodes without a
     * lookup by the value, does not end the search.
     */
    @Test
    public void testAClassCastExceptionOfACodecIsNotReportedAsAMissingCodecOfAnotherParameter() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix-20261208-failing-codec");
        registry.register(new FailingBoxCodec());

        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            final ClassCastException e = assertThrows(ClassCastException.class, () -> fixture.bind(POSITIONAL, new Box(), Map.of("a", 1)));
            assertEquals("the codec's own failure", e.getMessage());

            // Without the failing value the Map is what the driver cannot look a codec up for.
            final CodecNotFoundException notFound = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, "x", Map.of("a", 1)));
            assertEquals(DataTypes.INT, notFound.getCqlType());
            assertInstanceOf(ClassCastException.class, notFound.getCause());
        }

        // A token before the Map is encoded by the driver without a lookup by the value, so the Map is still the one reported.
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, true, new String[] { "t", "id" }, DataTypes.BIGINT, DataTypes.INT)) {
            final Object token = new com.datastax.oss.driver.internal.core.metadata.token.Murmur3Token(7L);
            final CodecNotFoundException notFound = assertThrows(CodecNotFoundException.class,
                    () -> fixture.bind("SELECT * FROM t WHERE token(k) > ? AND id = ?", token, Map.of("a", 1)));
            assertEquals(DataTypes.INT, notFound.getCqlType());
        }
    }

    /**
     * Text read into a {@code Set<ByteBuffer>} property, or into a map keyed by {@code ByteBuffer}s, holds one readable buffer
     * per base64 text, found by its content (a set's in the order of the text): the buffers decoded at their limit were all
     * equal, so they collapsed into one element, and repositioning a buffer inside a hash set changes its hash.
     */
    @Test
    public void testBase64TextReadIntoASetOrMapOfByteBuffers() {
        final ByteBuffer ab = ByteBuffer.wrap(new byte[] { 65, 66 });
        final ByteBuffer c = ByteBuffer.wrap(new byte[] { 67 });
        final Map<String, Object> values = read("[\"QUI=\", \"Qw==\"]", "sbb");
        final Set<?> set = (Set<?>) values.get("sbb");

        assertEquals(2, set.size());
        assertTrue(set.contains(ab) && set.contains(c), set.toString());
        set.forEach(buffer -> assertEquals(0, ((ByteBuffer) buffer).position()));
        assertEquals(Set.of(ab), read("QUI=", "sbb").get("sbb"));

        final Map<?, ?> map = (Map<?, ?>) read("{\"QUI=\": \"x\", \"Qw==\": \"y\"}", "mbb").get("mbb");
        assertEquals(2, map.size());
        assertEquals("x", map.get(ab));
        assertEquals("y", map.get(c));

        final List<?> nested = (List<?>) read("[[\"QUI=\", \"Qw==\"], [\"Qw==\"]]", "lsbb").get("lsbb");
        assertEquals(List.of(Set.of(ab, c), Set.of(c)), nested);

        // The order is that of the text for a set, and the same on every read for a map (a set's elements and a map's keys
        // were held in an order that changed from one read to the next).
        final ByteBuffer b = ByteBuffer.wrap(new byte[] { 66 });
        final ByteBuffer d = ByteBuffer.wrap(new byte[] { 68 });
        final String fourTexts = "[\"QUI=\", \"Qw==\", \"Qg==\", \"RA==\"]";
        final String fourKeys = "{\"QUI=\": \"x\", \"Qw==\": \"y\", \"Qg==\": \"z\", \"RA==\": \"w\"}";
        final List<?> firstKeys = new ArrayList<>(((Map<?, ?>) read(fourKeys, "mbb").get("mbb")).keySet());

        for (int i = 0; i < 4; i++) {
            assertEquals(List.of(ab, c, b, d), new ArrayList<>((Set<?>) read(fourTexts, "sbb").get("sbb")));
            assertEquals(firstKeys, new ArrayList<>(((Map<?, ?>) read(fourKeys, "mbb").get("mbb")).keySet()));
        }
    }

    /**
     * Text that cannot be read into a container of {@code ByteBuffer}s fails as the conversion to the declared type fails: a
     * message naming that type (it named the container of text the text is read into first, "List<StringBuilder>"), and an
     * {@code IllegalArgumentException} for a JSON array read into a {@code Map<ByteBuffer, V>} or text that is not base64 (the
     * former failed with a {@code ParsingException} at the end of the text).
     */
    @Test
    public void testTextThatIsNoContainerOfByteBuffersFailsNamingTheDeclaredType() {
        final IllegalArgumentException array = assertThrows(IllegalArgumentException.class, () -> read("[\"QUI=\"]", "mbb"));
        assertTrue(array.getMessage().contains("Map<ByteBuffer, String>") && array.getMessage().contains("base64"), array.getMessage());

        final RuntimeException object = assertThrows(RuntimeException.class, () -> read("[{\"a\": \"QUI=\"}]", "lsbb"));
        assertTrue(object.getMessage().contains("Set<ByteBuffer>") && !object.getMessage().contains("StringBuilder"), object.getMessage());

        final IllegalArgumentException notBase64 = assertThrows(IllegalArgumentException.class, () -> read("[\"not base64!\"]", "sbb"));
        assertTrue(notBase64.getMessage().contains("Set<ByteBuffer>") && !notBase64.getMessage().contains("StringBuilder"), notBase64.getMessage());
    }

    /**
     * A {@code list}, {@code set} or {@code map} of {@code inet}, {@code duration}, {@code timestamp}, {@code date} or
     * {@code uuid} values read into a text target is the text of the collection of each element's text, as a
     * {@code List<String>} or {@code Map<String, String>} target of the same column holds it: a collection of addresses or
     * durations failed the row ({@code ParsingException}) and one of timestamps held epoch milliseconds. Numbers stay numbers.
     * The texts are the driver 3 executor's for the same values.
     */
    @Test
    public void testCollectionOfOtherValuesReadIntoTextIsTheTextOfEachElement() throws Exception {
        final InetAddress a = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final InetAddress b = InetAddress.getByAddress(new byte[] { 10, 1, 2, 3 });
        final java.util.UUID uuid = java.util.UUID.fromString("3f2504e0-4f89-11d3-9a0c-0305e82c3301");

        assertTextOfElements(new ArrayList<>(List.of(a, b)), List.of("127.0.0.1", "10.1.2.3"));
        assertTextOfElements(new LinkedHashSet<>(List.of(a, b)), List.of("127.0.0.1", "10.1.2.3"));
        assertTextOfElements(new ArrayList<>(List.of(com.datastax.oss.driver.api.core.data.CqlDuration.from("1h30m"))), List.of("1h30m"));
        assertTextOfElements(new ArrayList<>(List.of(java.time.Instant.ofEpochMilli(1577934245678L))), List.of("2020-01-02T03:04:05.678Z"));
        assertTextOfElements(new ArrayList<>(List.of(java.time.LocalDate.of(2020, 1, 2))), List.of("2020-01-02"));
        assertTextOfElements(new ArrayList<>(List.of(uuid)), List.of(uuid.toString()));

        // Map keys and values, nested collections.
        final Map<String, Object> byName = new LinkedHashMap<>();
        byName.put("k", java.time.Instant.ofEpochMilli(1577934245678L));
        assertEquals(com.landawn.abacus.util.N.convert(Map.of("k", "2020-01-02T03:04:05.678Z"), String.class), read(byName, "s").get("s"));
        assertEquals(Map.of("k", "2020-01-02T03:04:05.678Z"), read(byName, "ms").get("ms"));
        final Map<InetAddress, String> byAddress = new LinkedHashMap<>(Map.of(a, "x"));
        assertEquals(com.landawn.abacus.util.N.convert(Map.of("127.0.0.1", "x"), String.class), read(byAddress, "s").get("s"));
        assertEquals(com.landawn.abacus.util.N.convert(List.of(List.of("127.0.0.1"), List.of("10.1.2.3")), String.class),
                read(new ArrayList<>(List.of(List.of(a), List.of(b))), "s").get("s"));

        // Numbers and booleans are written as such.
        assertEquals("[1, 2]", read(new ArrayList<>(List.of(1, 2)), "s").get("s"));
        assertEquals("[true]", read(new ArrayList<>(List.of(true)), "s").get("s"));

        // A list<timestamp> field of a UDT read into a Map<String, String>.
        final UserDefinedType stamped = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("stamped"))
                .withField(CqlIdentifier.fromInternal("ts"), DataTypes.listOf(DataTypes.TIMESTAMP))
                .build();
        final UdtValue value = stamped.newValue().setList(0, List.of(java.time.Instant.ofEpochMilli(1577934245678L)), java.time.Instant.class);
        assertEquals(Map.of("ts", com.landawn.abacus.util.N.convert(List.of("2020-01-02T03:04:05.678Z"), String.class)), read(value, "ms").get("ms"));
    }

    /**
     * A collection column whose elements a registered codec decodes into arrays ({@code ExtraTypeCodecs.INT_LIST_TO_ARRAY},
     * {@code DOUBLE_LIST_TO_ARRAY}, {@code listToArrayOf}) read into a text target is the same text as without that codec: an
     * array is written as a list ({@code [[1, 2], [3]]}), its elements by the element rules; it was written as its quoted text
     * ({@code ["[1, 2]", "[3]"]}).
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testCollectionOfArraysOfARegisteredCodecReadIntoTextIsAsWithoutTheCodec() {
        final com.datastax.oss.driver.api.core.ProtocolVersion v4 = com.datastax.oss.driver.api.core.ProtocolVersion.V4;

        final List<List<Integer>> ints = List.of(List.of(1, 2), List.of(3));
        final Object intArrays = TypeCodecs.listOf(com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs.INT_LIST_TO_ARRAY)
                .decode(TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.INT)).encode(ints, v4), v4);
        assertInstanceOf(int[].class, ((List<?>) intArrays).get(0));
        assertSameText("[[1, 2], [3]]", new ArrayList<>(ints), intArrays);

        final List<List<Double>> doubles = List.of(List.of(1.5));
        final Object doubleArrays = TypeCodecs.listOf(com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs.DOUBLE_LIST_TO_ARRAY)
                .decode(TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.DOUBLE)).encode(doubles, v4), v4);
        assertInstanceOf(double[].class, ((List<?>) doubleArrays).get(0));
        assertSameText("[[1.5]]", new ArrayList<>(doubles), doubleArrays);

        final Map<String, List<String>> texts = new LinkedHashMap<>(Map.of("k", List.of("a", "b")));
        final Object textArrays = TypeCodecs.mapOf(TypeCodecs.TEXT, com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs.listToArrayOf(TypeCodecs.TEXT))
                .decode(TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.listOf(TypeCodecs.TEXT)).encode(texts, v4), v4);
        assertInstanceOf(String[].class, ((Map<?, ?>) textArrays).get("k"));
        assertSameText("{\"k\": [\"a\", \"b\"]}", texts, textArrays);

        // The elements of such an array take the element rules (a timestamp's text).
        final List<List<java.time.Instant>> instants = List.of(List.of(java.time.Instant.ofEpochMilli(1577934245678L)));
        final Object instantArrays = TypeCodecs.listOf(com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs.listToArrayOf(TypeCodecs.TIMESTAMP))
                .decode(TypeCodecs.listOf(TypeCodecs.listOf(TypeCodecs.TIMESTAMP)).encode(instants, v4), v4);
        assertInstanceOf(java.time.Instant[].class, ((List<?>) instantArrays).get(0));
        assertSameText("[[\"2020-01-02T03:04:05.678Z\"]]", new ArrayList<>(instants), instantArrays);
    }

    // The driver value withoutCodec and the value withCodec a registered codec decodes for the same column read into every text
    // target are both the text expected.
    private static void assertSameText(final String expected, final Object withoutCodec, final Object withCodec) {
        for (final Object value : new Object[] { withoutCodec, withCodec }) {
            final Map<String, Object> values = read(value, "s", "os", "sb", "cs");

            assertEquals(expected, values.get("s"));
            assertEquals(Optional.of(expected), values.get("os"));
            assertEquals(expected, values.get("sb").toString());
            assertEquals(expected, values.get("cs"));

            final ColumnDefinitions one = definitions("c");
            assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, value)), String.class));
        }
    }

    // A codec of the application that writes any List to a text column (as JSON text, say) and fails with a ClassCastException of
    // its own. (A codec of a collection type for a List, such as one for list<text>, collides with the driver's own and is
    // ignored by the registry.)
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

    /**
     * A registered codec that accepts a {@code Collection} parameter and fails with a {@code ClassCastException} of its own when
     * it encodes it: that exception is rethrown as it is, not reported as a missing codec of the parameter (as one of an EMPTY
     * collection or map that the codec the driver infers for it does not accept is).
     */
    @Test
    public void testAClassCastExceptionOfACodecAcceptingACollectionIsRethrownAsItIs() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix-20261208-failing-list-codec");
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

    // A collection value read into every text target is the text of the collection of elementTexts, which a List<String> (or
    // Set<String>: an element of List<String>) target holds.
    private static void assertTextOfElements(final Collection<?> value, final List<String> elementTexts) {
        final String expected = com.landawn.abacus.util.N.convert(value instanceof Set ? new LinkedHashSet<>(elementTexts) : elementTexts, String.class);
        final Map<String, Object> values = read(value, "s", "os", "sb", "cs", "ls");

        assertEquals(expected, values.get("s"));
        assertEquals(Optional.of(expected), values.get("os"));
        assertEquals(expected, values.get("sb").toString());
        assertEquals(expected, values.get("cs"));
        assertEquals(elementTexts, values.get("ls"));

        final ColumnDefinitions one = definitions("c");
        assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, value)), String.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, value)), String[].class).get(0)[0]);
    }

    /**
     * A {@code list}, {@code set} or {@code map} of blobs read into a text target is the text of the collection of each blob's
     * base64 text, as a {@code List<String>} target of the same column holds them; the buffers were rendered as empty text. The
     * driver's buffers are not consumed.
     */
    @Test
    public void testCollectionOfBlobsReadIntoTextIsTheTextOfEachBlobsBase64() {
        final List<ByteBuffer> blobs = new ArrayList<>(List.of(ByteBuffer.wrap(new byte[] { 1, 2 }), ByteBuffer.wrap(new byte[] { 3, 4 })));
        final List<String> texts = List.of("AQI=", "AwQ=");
        final String expected = com.landawn.abacus.util.N.convert(texts, String.class);
        final Map<String, Object> values = read(blobs, "s", "os", "sb", "cs", "ls");

        assertEquals(expected, values.get("s"));
        assertEquals(Optional.of(expected), values.get("os"));
        assertEquals(expected, values.get("sb").toString());
        assertEquals(expected, values.get("cs"));
        assertEquals(texts, values.get("ls"));

        final ColumnDefinitions one = definitions("c");
        assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, blobs)), String.class));

        final Map<String, ByteBuffer> byName = new LinkedHashMap<>(Map.of("k", ByteBuffer.wrap(new byte[] { 1, 2 })));
        assertEquals(com.landawn.abacus.util.N.convert(Map.of("k", "AQI="), String.class), read(byName, "s").get("s"));

        blobs.forEach(blob -> assertEquals(2, blob.remaining()));
    }
}
