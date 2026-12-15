/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra.v3;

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
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import java.util.Set;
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
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.TupleType;
import com.datastax.driver.core.TupleValue;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.datastax.driver.core.exceptions.InvalidTypeException;
import com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Optional;

/**
 * Regression tests of the 2026-12-08 fixes in the driver 3 {@link CassandraExecutor}: a collection of UDT or tuple values read
 * into a text target (also with an empty first element), the text rules of a UDT field map for a wrapper or container of text, a
 * map row class that cannot be created and an empty result, base64 text read into a {@code ByteBuffer} (alone, in a set or as a
 * map key), a {@code timestamp} or {@code time} read into text, a collection of blobs read into text, an {@code inet} read into a
 * text target other than a {@code String}, a UDT's field map bound to a UDT column (and a {@code Map} naming no field, which is
 * not), field maps in a collection of another kind, an array or a wrapper, and the codec a {@code UDTCodec} selects for an
 * {@code inet} field and for a collection field.
 */
public class CassandraV3Fix20261208Test {

    private static final CodecRegistry REGISTRY = new CodecRegistry();
    private static final UserType ADDR = userType(REGISTRY, "addr", "street", DataType.text(), "zip", DataType.cint());
    private static final UserType INNER = userType(REGISTRY, "inner", "a", DataType.cint());
    private static final TupleType INT_TEXT = TupleType.of(ProtocolVersion.V4, REGISTRY, DataType.cint(), DataType.text());

    private static UserType userType(final CodecRegistry registry, final String name, final Object... namesAndTypes) {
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

    private static UDTValue addr(final String street, final int zip) {
        return ADDR.newValue().setString("street", street).setInt("zip", zip);
    }

    private static UDTValue inner(final int a) {
        return INNER.newValue().setInt("a", a);
    }

    // Definitions of columns that all have the CQL type cqlType (null: a type the mock does not know).
    private static ColumnDefinitions definitions(final DataType cqlType, final String... names) {
        final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            when(definitions.getName(i)).thenReturn(names[i]);
            when(definitions.getType(i)).thenReturn(cqlType);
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
        private Map<String, String> ms;
        private Map<String, Optional<String>> mo;
        private Map<String, Holder<String>> mh;
        private Map<String, List<String>> ml;
        private Map<String, String[]> ma;
        private Map<String, Object> mobj;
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

        public Map<String, String> getMs() {
            return ms;
        }

        public void setMs(final Map<String, String> ms) {
            this.ms = ms;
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

        public Map<String, List<String>> getMl() {
            return ml;
        }

        public void setMl(final Map<String, List<String>> ml) {
            this.ml = ml;
        }

        public Map<String, String[]> getMa() {
            return ma;
        }

        public void setMa(final Map<String, String[]> ma) {
            this.ma = ma;
        }

        public Map<String, Object> getMobj() {
            return mobj;
        }

        public void setMobj(final Map<String, Object> mobj) {
            this.mobj = mobj;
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

    // The value of every column of names (all of CQL type cqlType) read from one row holding value in each of them, by toEntity
    // and by extractData (which must agree), keyed by column name.
    private static Map<String, Object> read(final Object value, final DataType cqlType, final String... names) {
        final ColumnDefinitions definitions = definitions(cqlType, names);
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
            final Map<String, String> entries = new LinkedHashMap<>();
            map.forEach((key, entryValue) -> entries.put(key instanceof ByteBuffer ? describe(key) : String.valueOf(key), describe(entryValue)));
            return entries.toString();
        }

        return value == null ? "null" : value.getClass().getSimpleName() + ":" + value;
    }

    private static void assertTextTargets(final String expected, final Object driverValue, final DataType cqlType) {
        final Map<String, Object> values = read(driverValue, cqlType, "s", "os", "sb", "cs", "hs");

        assertEquals(expected, values.get("s"));
        assertEquals(Optional.of(expected), values.get("os"));
        assertInstanceOf(StringBuilder.class, values.get("sb"));
        assertEquals(expected, values.get("sb").toString());
        assertEquals(expected, values.get("cs"));
        assertEquals(expected, ((Holder<?>) values.get("hs")).value());

        // A single-value text target of a one-column row (no declared type).
        final ColumnDefinitions one = definitions(cqlType, "c");
        assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, driverValue)), String.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, driverValue)), StringBuilder.class).get(0).toString());
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, driverValue)), CharSequence.class).get(0));
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, driverValue)), StringBuffer.class).get(0).toString());
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, driverValue)), String[].class).get(0)[0]);
    }

    /**
     * A {@code list}, {@code set} or {@code map} whose elements are driver UDT or tuple values, read into a text property (a
     * {@code String}, {@code Optional<String>}, {@code StringBuilder}, {@code CharSequence} or {@code Holder<String>}) or a
     * single-value text target, is its CQL literal, with the column's CQL type or (where that is unknown) written from the value
     * itself, also when its first element is empty; it failed the row with {@code ParsingException} (without the type and with an
     * empty first element, with {@code ClassCastException}). A {@code List<String>} property keeps holding each element's text.
     */
    @Test
    public void testCollectionOfUdtOrTupleValuesReadIntoTextIsItsCqlLiteral() {
        final List<UDTValue> list = new ArrayList<>(List.of(addr("x", 9), addr("y", 8)));
        final Set<UDTValue> set = new LinkedHashSet<>(List.of(addr("y", 8)));
        final Map<String, UDTValue> map = new LinkedHashMap<>(Map.of("k", addr("z", 7)));
        final List<TupleValue> tuples = new ArrayList<>(List.of(INT_TEXT.newValue(1, "a")));
        final Map<Long, UDTValue> timeKeyed = new LinkedHashMap<>(Map.of(LocalTime.of(7, 8, 9).toNanoOfDay(), inner(3)));

        assertTextTargets("[{street:'x',zip:9},{street:'y',zip:8}]", list, DataType.list(ADDR, true));
        assertTextTargets("{{street:'y',zip:8}}", set, DataType.set(ADDR, true));
        assertTextTargets("{'k':{street:'z',zip:7}}", map, DataType.map(DataType.text(), ADDR, true));
        assertTextTargets("[(1,'a')]", tuples, DataType.list(INT_TEXT, true));
        // The column's type formats a time key as a time, not as its nanosecond count.
        assertTextTargets("{'07:08:09.000000000':{a:3}}", timeKeyed, DataType.map(DataType.time(), INNER, true));

        // Without the CQL type the literal is written from the value.
        assertTextTargets("[{street:'x',zip:9},{street:'y',zip:8}]", list, null);
        assertTextTargets("{'k':{street:'z',zip:7}}", map, null);
        assertTextTargets("[(1,'a')]", tuples, null);

        // An empty first element, with the column's type and without it (the registry's inference from the value took the empty
        // list for a list of blobs and failed with ClassCastException).
        final List<List<UDTValue>> emptyFirst = new ArrayList<>(List.of(List.of(), List.of(inner(2))));
        final Map<String, List<UDTValue>> emptyFirstValue = new LinkedHashMap<>();
        emptyFirstValue.put("a", List.of());
        emptyFirstValue.put("b", List.of(inner(1)));

        for (final boolean typed : new boolean[] { true, false }) {
            assertTextTargets("[[],[{a:2}]]", emptyFirst, typed ? DataType.list(DataType.list(INNER, true)) : null);
            assertTextTargets("{'a':[],'b':[{a:1}]}", emptyFirstValue, typed ? DataType.map(DataType.text(), DataType.list(INNER, true)) : null);
            assertTextTargets("[{},{{a:3}}]", new ArrayList<>(List.of(Set.of(), Set.of(inner(3)))), typed ? DataType.list(DataType.set(INNER, true)) : null);
        }

        assertEquals(List.of("[]", "[{a:2}]"), read(emptyFirst, DataType.list(DataType.list(INNER, true)), "ls").get("ls"));
        assertEquals(Map.of("a", "[]", "b", "[{a:1}]"), read(emptyFirstValue, DataType.map(DataType.text(), DataType.list(INNER, true)), "ms").get("ms"));

        assertEquals(List.of("{street:'x',zip:9}", "{street:'y',zip:8}"), read(list, DataType.list(ADDR, true), "ls").get("ls"));

        // A collection without UDT or tuple values keeps the ordinary text conversion.
        assertEquals("[1, 2]", read(new ArrayList<>(List.of(1, 2)), DataType.list(DataType.cint()), "s").get("s"));
    }

    /**
     * A UDT read into a field map whose value type wraps text ({@code Map<String, Optional<String>>},
     * {@code Map<String, Holder<String>>}) gets the text rules a {@code Map<String, String>} gets: a collection field of UDTs is
     * its CQL literal (the row failed with {@code ParsingException}) and a {@code time} field, or the times of a collection
     * field, its {@code LocalTime} text (it was the nanosecond count); a value type holding the text in a list or array
     * ({@code Map<String, List<String>>}, {@code Map<String, String[]>}) holds the time's text too.
     */
    @Test
    public void testUdtFieldMapTextRulesReachWrappersAndContainersOfText() {
        final UserType outer = userType(REGISTRY, "outer", "tm", DataType.time(), "lst", DataType.list(INNER, true), "lt", DataType.list(DataType.time()), "n",
                DataType.cint());
        final UDTValue value = outer.newValue()
                .setTime("tm", LocalTime.of(1, 2, 3).toNanoOfDay())
                .setList("lst", List.of(inner(1), inner(2)))
                .setList("lt", List.of(LocalTime.of(4, 5, 6).toNanoOfDay()))
                .setInt("n", 5);
        final Map<String, Object> values = read(value, outer, "ms", "mo", "mh", "ml", "ma", "mobj");

        @SuppressWarnings("unchecked")
        final Map<String, String> texts = (Map<String, String>) values.get("ms");
        assertEquals("01:02:03", texts.get("tm"));
        assertEquals("[{a:1},{a:2}]", texts.get("lst"));
        assertEquals(N.convert(List.of(LocalTime.of(4, 5, 6)), String.class), texts.get("lt"));
        assertEquals("5", texts.get("n"));

        final Map<?, ?> optionals = (Map<?, ?>) values.get("mo");
        final Map<?, ?> holders = (Map<?, ?>) values.get("mh");

        for (final Map.Entry<String, String> entry : texts.entrySet()) {
            assertEquals(Optional.of(entry.getValue()), optionals.get(entry.getKey()), entry.getKey());
            assertEquals(entry.getValue(), ((Holder<?>) holders.get(entry.getKey())).value(), entry.getKey());
        }

        final Map<?, ?> lists = (Map<?, ?>) values.get("ml");
        assertEquals(List.of("01:02:03"), lists.get("tm"));
        assertEquals(List.of("{a:1}", "{a:2}"), lists.get("lst"));
        assertEquals(List.of("04:05:06"), lists.get("lt"));
        assertEquals(List.of("5"), lists.get("n"));

        final Map<?, ?> arrays = (Map<?, ?>) values.get("ma");
        assertArrayEquals(new String[] { "01:02:03" }, (String[]) arrays.get("tm"));
        assertArrayEquals(new String[] { "{a:1}", "{a:2}" }, (String[]) arrays.get("lst"));
        assertArrayEquals(new String[] { "04:05:06" }, (String[]) arrays.get("lt"));

        // An untyped value keeps its own rules: the time, field maps, the times.
        final Map<?, ?> objects = (Map<?, ?>) values.get("mobj");
        assertEquals(LocalTime.of(1, 2, 3), objects.get("tm"));
        assertEquals(List.of(Map.of("a", 1), Map.of("a", 2)), objects.get("lst"));
        assertEquals(List.of(LocalTime.of(4, 5, 6)), objects.get("lt"));
        assertEquals(5, objects.get("n"));
    }

    public abstract static class AbstractRowMap extends java.util.AbstractMap<String, Object> {
    }

    /**
     * A map row class that cannot be created ({@code SequencedMap}, an abstract {@code AbstractMap} subclass) and an EMPTY
     * result is an empty list, as in earlier versions: the map factory is resolved at the first row. A row still fails.
     */
    @Test
    public void testAnEmptyResultOfAnUncreatableMapRowClassIsAnEmptyList() {
        final ColumnDefinitions definitions = definitions(DataType.cint(), "id");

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
        final Map<String, Object> values = read("QUI=", DataType.text(), "bb", "obb");

        assertEquals(readable, describe(values.get("bb")));
        assertEquals("Optional[" + readable + "]", describe(values.get("obb")));

        // The container's text form: a JSON array of base64 texts.
        final Map<String, Object> containers = read("[\"QUI=\", \"QUM=\"]", DataType.text(), "lbb", "abb");
        assertEquals("[" + readable + ", ByteBuffer(pos=0, [65, 67])]", describe(containers.get("lbb")));
        assertEquals("Array[" + readable + ", ByteBuffer(pos=0, [65, 67])]", describe(containers.get("abb")));

        final ColumnDefinitions one = definitions(DataType.text(), "c");
        assertEquals(readable, describe(CassandraExecutor.toList(resultSet(one, row(one, "QUI=")), ByteBuffer.class).get(0)));

        // Empty text is an empty buffer, and text that is not base64 is rejected, as before.
        assertEquals("ByteBuffer(pos=0, [])", describe(read("", DataType.text(), "bb").get("bb")));
        assertThrows(IllegalArgumentException.class, () -> read("not base64!", DataType.text(), "bb"));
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
        final Set<?> set = (Set<?>) read("[\"QUI=\", \"Qw==\"]", DataType.text(), "sbb").get("sbb");

        assertEquals(2, set.size());
        assertTrue(set.contains(ab) && set.contains(c), set.toString());
        set.forEach(buffer -> assertEquals(0, ((ByteBuffer) buffer).position()));
        assertEquals(Set.of(ab), read("QUI=", DataType.text(), "sbb").get("sbb"));

        final Map<?, ?> map = (Map<?, ?>) read("{\"QUI=\": \"x\", \"Qw==\": \"y\"}", DataType.text(), "mbb").get("mbb");
        assertEquals(2, map.size());
        assertEquals("x", map.get(ab));
        assertEquals("y", map.get(c));

        final List<?> nested = (List<?>) read("[[\"QUI=\", \"Qw==\"], [\"Qw==\"]]", DataType.text(), "lsbb").get("lsbb");
        assertEquals(List.of(Set.of(ab, c), Set.of(c)), nested);

        // The order is that of the text for a set, and the same on every read for a map (a set's elements and a map's keys
        // were held in an order that changed from one read to the next).
        final ByteBuffer b = ByteBuffer.wrap(new byte[] { 66 });
        final ByteBuffer d = ByteBuffer.wrap(new byte[] { 68 });
        final String fourTexts = "[\"QUI=\", \"Qw==\", \"Qg==\", \"RA==\"]";
        final String fourKeys = "{\"QUI=\": \"x\", \"Qw==\": \"y\", \"Qg==\": \"z\", \"RA==\": \"w\"}";
        final List<?> firstKeys = new ArrayList<>(((Map<?, ?>) read(fourKeys, DataType.text(), "mbb").get("mbb")).keySet());

        for (int i = 0; i < 4; i++) {
            assertEquals(List.of(ab, c, b, d), new ArrayList<>((Set<?>) read(fourTexts, DataType.text(), "sbb").get("sbb")));
            assertEquals(firstKeys, new ArrayList<>(((Map<?, ?>) read(fourKeys, DataType.text(), "mbb").get("mbb")).keySet()));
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
        final IllegalArgumentException array = assertThrows(IllegalArgumentException.class, () -> read("[\"QUI=\"]", DataType.text(), "mbb"));
        assertTrue(array.getMessage().contains("Map<ByteBuffer, String>") && array.getMessage().contains("base64"), array.getMessage());

        final RuntimeException object = assertThrows(RuntimeException.class, () -> read("[{\"a\": \"QUI=\"}]", DataType.text(), "lsbb"));
        assertTrue(object.getMessage().contains("Set<ByteBuffer>") && !object.getMessage().contains("StringBuilder"), object.getMessage());

        final IllegalArgumentException notBase64 = assertThrows(IllegalArgumentException.class, () -> read("[\"not base64!\"]", DataType.text(), "sbb"));
        assertTrue(notBase64.getMessage().contains("Set<ByteBuffer>") && !notBase64.getMessage().contains("StringBuilder"), notBase64.getMessage());
    }

    /**
     * A {@code list}, {@code set} or {@code map} of {@code inet}, {@code duration}, {@code timestamp}, {@code date} or
     * {@code uuid} values read into a text target is the text of the collection of each element's text, as a
     * {@code List<String>} or {@code Map<String, String>} target of the same column holds it: a collection of addresses, dates
     * or durations failed the row ({@code ParsingException}) and one of timestamps held epoch milliseconds. Numbers stay
     * numbers. The texts are the 4.x executor's for the same values.
     */
    @Test
    public void testCollectionOfOtherValuesReadIntoTextIsTheTextOfEachElement() throws Exception {
        final InetAddress a = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final InetAddress b = InetAddress.getByAddress(new byte[] { 10, 1, 2, 3 });
        final java.util.UUID uuid = java.util.UUID.fromString("3f2504e0-4f89-11d3-9a0c-0305e82c3301");
        final Date timestamp = new Date(1577934245678L);

        assertTextOfElements(new ArrayList<>(List.of(a, b)), DataType.list(DataType.inet()), List.of("127.0.0.1", "10.1.2.3"));
        assertTextOfElements(new LinkedHashSet<>(List.of(a, b)), DataType.set(DataType.inet()), List.of("127.0.0.1", "10.1.2.3"));
        assertTextOfElements(new ArrayList<>(List.of(com.datastax.driver.core.Duration.from("1h30m"))), DataType.list(DataType.duration()), List.of("1h30m"));
        assertTextOfElements(new ArrayList<>(List.of(timestamp)), DataType.list(DataType.timestamp()), List.of("2020-01-02T03:04:05.678Z"));
        assertTextOfElements(new ArrayList<>(List.of(com.datastax.driver.core.LocalDate.fromYearMonthDay(2020, 1, 2))), DataType.list(DataType.date()),
                List.of("2020-01-02"));
        assertTextOfElements(new ArrayList<>(List.of(uuid)), DataType.list(DataType.uuid()), List.of(uuid.toString()));

        // Map keys and values, nested collections.
        final Map<String, Object> byName = new LinkedHashMap<>();
        byName.put("k", timestamp);
        assertEquals(N.convert(Map.of("k", "2020-01-02T03:04:05.678Z"), String.class),
                read(byName, DataType.map(DataType.text(), DataType.timestamp()), "s").get("s"));
        assertEquals(Map.of("k", "2020-01-02T03:04:05.678Z"), read(byName, DataType.map(DataType.text(), DataType.timestamp()), "ms").get("ms"));
        final Map<String, Object> dates = new LinkedHashMap<>();
        dates.put("k", com.datastax.driver.core.LocalDate.fromYearMonthDay(2020, 1, 2));
        assertEquals(Map.of("k", "2020-01-02"), read(dates, DataType.map(DataType.text(), DataType.date()), "ms").get("ms"));
        assertEquals(N.convert(Map.of("k", "2020-01-02"), String.class), read(dates, DataType.map(DataType.text(), DataType.date()), "s").get("s"));
        final Map<InetAddress, String> byAddress = new LinkedHashMap<>(Map.of(a, "x"));
        assertEquals(N.convert(Map.of("127.0.0.1", "x"), String.class), read(byAddress, DataType.map(DataType.inet(), DataType.text()), "s").get("s"));
        assertEquals(N.convert(List.of(List.of("127.0.0.1"), List.of("10.1.2.3")), String.class),
                read(new ArrayList<>(List.of(List.of(a), List.of(b))), DataType.list(DataType.list(DataType.inet(), true)), "s").get("s"));

        // Numbers and booleans are written as such.
        assertEquals("[1, 2]", read(new ArrayList<>(List.of(1, 2)), DataType.list(DataType.cint()), "s").get("s"));
        assertEquals("[true]", read(new ArrayList<>(List.of(true)), DataType.list(DataType.cboolean()), "s").get("s"));

        // A list<timestamp> field of a UDT read into a Map<String, String>.
        final UserType stamped = userType(REGISTRY, "stamped_l", "ts", DataType.list(DataType.timestamp()));
        final UDTValue value = stamped.newValue().setList("ts", List.of(timestamp));
        assertEquals(Map.of("ts", N.convert(List.of("2020-01-02T03:04:05.678Z"), String.class)), read(value, stamped, "ms").get("ms"));
    }

    /**
     * A collection column whose elements a registered codec decodes into arrays (an {@code int[]}, {@code double[]},
     * {@code String[]} or {@code Date[]} codec for a {@code list}) read into a text target is the same text as without that
     * codec: an array is written as a list ({@code [[1, 2], [3]]}), its elements by the element rules; it was written as its
     * quoted text ({@code ["[1, 2]", "[3]"]}).
     */
    @Test
    public void testCollectionOfArraysOfARegisteredCodecReadIntoTextIsAsWithoutTheCodec() {
        final List<List<Integer>> ints = List.of(List.of(1, 2), List.of(3));
        final List<int[]> intArrays = TypeCodec.list(intArrayCodec())
                .deserialize(TypeCodec.list(TypeCodec.list(TypeCodec.cint())).serialize(ints, ProtocolVersion.V4), ProtocolVersion.V4);
        assertSameText("[[1, 2], [3]]", DataType.list(DataType.list(DataType.cint(), true)), new ArrayList<>(ints), intArrays);

        final List<List<Double>> doubles = List.of(List.of(1.5));
        final TypeCodec<double[]> doubleArrayCodec = new MappedCodec<>(double[].class, TypeCodec.list(TypeCodec.cdouble()),
                array -> Arrays.stream(array).boxed().toList(), list -> list.stream().mapToDouble(Double::doubleValue).toArray());
        final List<double[]> doubleArrays = TypeCodec.list(doubleArrayCodec)
                .deserialize(TypeCodec.list(TypeCodec.list(TypeCodec.cdouble())).serialize(doubles, ProtocolVersion.V4), ProtocolVersion.V4);
        assertSameText("[[1.5]]", DataType.list(DataType.list(DataType.cdouble(), true)), new ArrayList<>(doubles), doubleArrays);

        final Map<String, List<String>> texts = new LinkedHashMap<>(Map.of("k", List.of("a", "b")));
        final TypeCodec<String[]> stringArrayCodec = new MappedCodec<>(String[].class, TypeCodec.list(TypeCodec.varchar()), Arrays::asList,
                list -> list.toArray(new String[0]));
        final Map<String, String[]> textArrays = TypeCodec.map(TypeCodec.varchar(), stringArrayCodec)
                .deserialize(TypeCodec.map(TypeCodec.varchar(), TypeCodec.list(TypeCodec.varchar())).serialize(texts, ProtocolVersion.V4), ProtocolVersion.V4);
        assertSameText("{\"k\": [\"a\", \"b\"]}", DataType.map(DataType.text(), DataType.list(DataType.text(), true)), texts, textArrays);

        // The elements of such an array take the element rules (a timestamp's text).
        final List<List<Date>> dates = List.of(List.of(new Date(1577934245678L)));
        final TypeCodec<Date[]> dateArrayCodec = new MappedCodec<>(Date[].class, TypeCodec.list(TypeCodec.timestamp()), Arrays::asList,
                list -> list.toArray(new Date[0]));
        final List<Date[]> dateArrays = TypeCodec.list(dateArrayCodec)
                .deserialize(TypeCodec.list(TypeCodec.list(TypeCodec.timestamp())).serialize(dates, ProtocolVersion.V4), ProtocolVersion.V4);
        assertSameText("[[\"2020-01-02T03:04:05.678Z\"]]", DataType.list(DataType.list(DataType.timestamp(), true)), new ArrayList<>(dates), dateArrays);
    }

    // The driver value withoutCodec and the value withCodec a registered codec decodes for the same column (of CQL type cqlType)
    // read into every text target are both the text expected.
    private static void assertSameText(final String expected, final DataType cqlType, final Object withoutCodec, final Object withCodec) {
        for (final Object value : new Object[] { withoutCodec, withCodec }) {
            final Map<String, Object> values = read(value, cqlType, "s", "os", "sb", "cs");

            assertEquals(expected, values.get("s"));
            assertEquals(Optional.of(expected), values.get("os"));
            assertEquals(expected, values.get("sb").toString());
            assertEquals(expected, values.get("cs"));

            final ColumnDefinitions one = definitions(cqlType, "c");
            assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, value)), String.class));
        }
    }

    // A collection value of CQL type cqlType read into every text target is the text of the collection of elementTexts, which a
    // List<String> (or Set<String>: an element of List<String>) target holds.
    private static void assertTextOfElements(final Collection<?> value, final DataType cqlType, final List<String> elementTexts) {
        final String expected = N.convert(value instanceof Set ? new LinkedHashSet<>(elementTexts) : elementTexts, String.class);
        final Map<String, Object> values = read(value, cqlType, "s", "os", "sb", "cs", "ls");

        assertEquals(expected, values.get("s"));
        assertEquals(Optional.of(expected), values.get("os"));
        assertEquals(expected, values.get("sb").toString());
        assertEquals(expected, values.get("cs"));
        assertEquals(elementTexts, values.get("ls"));

        final ColumnDefinitions one = definitions(cqlType, "c");
        assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, value)), String.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, value)), String[].class).get(0)[0]);
    }

    /**
     * A {@code list}, {@code set} or {@code map} of blobs read into a text target is the text of the collection of each blob's
     * base64 text, as a {@code List<String>} target of the same column holds them; it was the base64 text of the bytes of the
     * response frame each buffer is a view of. The driver's buffers are not consumed.
     */
    @Test
    public void testCollectionOfBlobsReadIntoTextIsTheTextOfEachBlobsBase64() {
        // As the driver decodes the elements of a list<blob>: each a view of the frame, the blob being the bytes it has remaining.
        final byte[] frame = { 9, 9, 1, 2, 3, 4 };
        final List<ByteBuffer> blobs = new ArrayList<>(List.of(ByteBuffer.wrap(frame, 2, 2), ByteBuffer.wrap(frame, 4, 2)));
        final List<String> texts = List.of("AQI=", "AwQ=");
        final String expected = N.convert(texts, String.class);
        final DataType listOfBlobs = DataType.list(DataType.blob());
        final Map<String, Object> values = read(blobs, listOfBlobs, "s", "os", "sb", "cs", "ls");

        assertEquals(expected, values.get("s"));
        assertEquals(Optional.of(expected), values.get("os"));
        assertEquals(expected, values.get("sb").toString());
        assertEquals(expected, values.get("cs"));
        assertEquals(texts, values.get("ls"));

        final ColumnDefinitions one = definitions(listOfBlobs, "c");
        assertEquals(List.of(expected), CassandraExecutor.toList(resultSet(one, row(one, blobs)), String.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(one, row(one, blobs)), String[].class).get(0)[0]);

        final Map<String, ByteBuffer> byName = new LinkedHashMap<>(Map.of("k", ByteBuffer.wrap(frame, 2, 2)));
        assertEquals(N.convert(Map.of("k", "AQI="), String.class), read(byName, DataType.map(DataType.text(), DataType.blob()), "s").get("s"));

        blobs.forEach(blob -> assertEquals(2, blob.remaining()));
    }

    /**
     * A {@code time} column (the driver's {@code Long} of nanoseconds since midnight) read into a text target is the time's ISO
     * text, as the 4.x executor reads it: a {@code String}, {@code Optional<String>}, {@code StringBuilder}, {@code StringBuffer},
     * {@code CharSequence} or {@code Holder<String>} property, an element of a {@code List<String>}, a single-value text target or
     * a {@code String[]} row, and each time of a {@code list} or {@code map} of times read into text; it was the text of the
     * nanosecond count. Numeric and untyped targets keep the count, a {@code bigint} keeps its number's text, and the text read
     * binds back to a {@code time} column as the same time.
     */
    @Test
    public void testTimeReadIntoTextIsItsTimeOfDayText() {
        final LocalTime time = LocalTime.of(1, 2, 3, 123_456_789);
        final long nanos = time.toNanoOfDay();
        final String text = "01:02:03.123456789";
        final Map<String, Object> values = read(nanos, DataType.time(), "s", "os", "sb", "sbuf", "cs", "hs", "ls", "obj", "ser");

        assertEquals(text, values.get("s"));
        assertEquals(Optional.of(text), values.get("os"));
        assertInstanceOf(StringBuilder.class, values.get("sb"));
        assertEquals(text, values.get("sb").toString());
        assertInstanceOf(StringBuffer.class, values.get("sbuf"));
        assertEquals(text, values.get("sbuf").toString());
        assertEquals(text, values.get("cs"));
        assertEquals(text, ((Holder<?>) values.get("hs")).value());
        assertEquals(List.of(text), values.get("ls"));
        assertEquals(nanos, values.get("obj"));
        assertEquals(nanos, values.get("ser"));

        final ColumnDefinitions one = definitions(DataType.time(), "c");
        assertEquals(List.of(text), CassandraExecutor.toList(resultSet(one, row(one, nanos)), String.class));
        assertEquals(text, CassandraExecutor.toList(resultSet(one, row(one, nanos)), String[].class).get(0)[0]);
        assertEquals(nanos, CassandraExecutor.toList(resultSet(one, row(one, nanos)), Long.class).get(0));

        // The times of a list or map of times.
        final List<Long> times = new ArrayList<>(List.of(LocalTime.of(1, 0).toNanoOfDay(), LocalTime.of(2, 0).toNanoOfDay()));
        final Map<String, Object> listValues = read(times, DataType.list(DataType.time()), "s", "ls", "os");
        final String listText = N.convert(List.of(LocalTime.of(1, 0), LocalTime.of(2, 0)), String.class);
        assertEquals(listText, listValues.get("s"));
        assertEquals(Optional.of(listText), listValues.get("os"));
        assertEquals(List.of("01:00", "02:00"), listValues.get("ls"));

        final Map<String, Long> byName = new LinkedHashMap<>(Map.of("k", LocalTime.of(7, 8, 9).toNanoOfDay()));
        final Map<String, Object> mapValues = read(byName, DataType.map(DataType.text(), DataType.time()), "s", "ms");
        assertEquals(N.convert(Map.of("k", LocalTime.of(7, 8, 9)), String.class), mapValues.get("s"));
        assertEquals(Map.of("k", "07:08:09"), mapValues.get("ms"));

        // The same Long of a bigint column keeps its number's text.
        assertEquals(String.valueOf(nanos), read(nanos, DataType.bigint(), "s").get("s"));

        // The text binds back to a time column as the same time; the text of a nanosecond count still binds as that count.
        try (Fixture fixture = Fixture.of(REGISTRY, DataType.time())) {
            assertEquals(nanos, fixture.bind(POSITIONAL, text, 1)[0]);
            assertEquals(nanos, fixture.bind(POSITIONAL, new StringBuilder(text), 1)[0]);
            assertEquals(nanos, fixture.bind(POSITIONAL, java.util.Optional.of(text), 1)[0]);
            assertEquals(LocalTime.of(1, 2, 3).toNanoOfDay(), fixture.bind(POSITIONAL, "01:02:03", 1)[0]);
            assertEquals(nanos, fixture.bind(POSITIONAL, String.valueOf(nanos), 1)[0]);

            // Other text is rejected by the driver, as before.
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, "noon", 1));
        }
    }

    /**
     * A {@code timestamp} (the driver's {@code java.util.Date}) read into a text target is the instant's ISO-8601 text with its
     * milliseconds, as the 4.x executor reads it; the milliseconds were dropped, so the text bound back stored another instant.
     * A target the {@code Date} already is an instance of keeps it, and a {@code Date} bound to a {@code text} column keeps the
     * text earlier versions stored.
     */
    @Test
    public void testTimestampReadIntoTextKeepsItsMilliseconds() throws Exception {
        final Date timestamp = new Date(1577934245678L); // 2020-01-02T03:04:05.678Z
        final String text = "2020-01-02T03:04:05.678Z";
        final Map<String, Object> values = read(timestamp, DataType.timestamp(), "s", "os", "sb", "sbuf", "cs", "hs", "ls", "cmp", "ser", "obj");

        assertEquals(text, values.get("s"));
        assertEquals(Optional.of(text), values.get("os"));
        assertInstanceOf(StringBuilder.class, values.get("sb"));
        assertEquals(text, values.get("sb").toString());
        assertInstanceOf(StringBuffer.class, values.get("sbuf"));
        assertEquals(text, values.get("sbuf").toString());
        assertEquals(text, values.get("cs"));
        assertEquals(text, ((Holder<?>) values.get("hs")).value());
        assertEquals(List.of(text), values.get("ls"));
        assertSame(timestamp, values.get("cmp"));
        assertSame(timestamp, values.get("ser"));
        assertSame(timestamp, values.get("obj"));

        final ColumnDefinitions one = definitions(DataType.timestamp(), "c");
        assertEquals(List.of(text), CassandraExecutor.toList(resultSet(one, row(one, timestamp)), String.class));
        assertEquals(text, CassandraExecutor.toList(resultSet(one, row(one, timestamp)), String[].class).get(0)[0]);

        // A whole second has no fraction, and the text parses back to the same instant.
        assertEquals("2020-01-02T03:04:05Z", read(new Date(1577934245000L), DataType.timestamp(), "s").get("s"));
        assertEquals(timestamp, N.convert(text, Date.class));

        // A text value of a UDT's field map.
        final UserType udt = userType(REGISTRY, "stamped", "ts", DataType.timestamp());
        assertEquals(Map.of("ts", text), read(udt.newValue().setTimestamp("ts", timestamp), udt, "ms").get("ms"));

        // Binding is unchanged: a Date bound to a text column is stored to the second, as before.
        try (Fixture fixture = Fixture.of(REGISTRY, DataType.text())) {
            assertEquals("2020-01-02T03:04:05Z", fixture.bind(POSITIONAL, timestamp, 1)[0]);
        }

        // And the text read from a timestamp column binds back to it as the same instant.
        try (Fixture fixture = Fixture.of(REGISTRY, DataType.timestamp())) {
            assertEquals(timestamp, fixture.bind(POSITIONAL, text, 1)[0]);
        }
    }

    /**
     * An {@code inet} value read into a text target other than a {@code String} ({@code CharSequence}, {@code StringBuilder},
     * {@code StringBuffer}, {@code Comparable}) is the address text, as a {@code String} target receives it; such a target
     * received {@code "/127.0.0.1"}. A target the address already is an instance of keeps it.
     */
    @Test
    public void testInetReadIntoAnyTextTargetIsTheAddressText() throws Exception {
        final InetAddress address = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });
        final Map<String, Object> values = read(address, DataType.inet(), "s", "os", "sb", "sbuf", "cs", "cmp", "ls", "ser", "obj");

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

        final ColumnDefinitions one = definitions(DataType.inet(), "c");
        assertEquals("127.0.0.1", CassandraExecutor.toList(resultSet(one, row(one, address)), CharSequence.class).get(0));
        assertEquals("127.0.0.1", CassandraExecutor.toList(resultSet(one, row(one, address)), StringBuffer.class).get(0).toString());
        assertEquals("127.0.0.1", CassandraExecutor.toList(resultSet(one, row(one, address)), Comparable.class).get(0));
        assertSame(address, CassandraExecutor.toList(resultSet(one, row(one, address)), Serializable.class).get(0));
    }

    // ---- binding ----------------------------------------------------------------------------------------------------------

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

            // As the driver's bind does, each value's codec is looked up by the column type and the value, and encodes it.
            when(prepared.bind(any(Object[].class))).thenAnswer(inv -> {
                final Object[] values = ((Object[]) inv.getRawArguments()[0]).clone();

                for (int i = 0; i < values.length; i++) {
                    if (values[i] != null) {
                        registry.codecFor(types[i], values[i]).serialize(values[i], ProtocolVersion.V4);
                    }
                }

                binds.add(values);
                return mock(BoundStatement.class, Answers.RETURNS_SELF);
            });
            executor = new CassandraExecutor(session, null);
        }

        static Fixture of(final CodecRegistry registry, final DataType type) {
            return new Fixture(registry, new String[] { "c", "id" }, type, DataType.cint());
        }

        static Fixture single(final CodecRegistry registry, final DataType type) {
            return new Fixture(registry, new String[] { "c" }, type);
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
     * path: positional and named values, a bean property, a wrapper's content, a batch row. It was bound unchanged and failed
     * in the driver. A UDT column read into a {@code Map} property therefore binds back unchanged.
     */
    @Test
    public void testAMapBoundToAUdtColumnIsWrittenAsTheUdt() {
        final UDTValue expected = addr("x", 5);

        try (Fixture fixture = Fixture.of(REGISTRY, ADDR)) {
            assertEquals(expected, fixture.bind(POSITIONAL, fieldMap("x", 5), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(fieldMap("x", 5), 1))[0]);
            assertEquals(expected, fixture.bind(NAMED, Map.of("c", fieldMap("x", 5), "id", 1))[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, java.util.Optional.of(fieldMap("x", 5)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Holder.of(fieldMap("x", 5)), 1)[0]);

            // A field without an entry is null, entries naming no field are ignored, and a UDT of null fields is written from a
            // Map with a field mapped to null (an empty Map names no field: see testAMapNamingNoFieldOfTheUdtIsNotWrittenAsAUdt).
            assertEquals(ADDR.newValue().setString("street", "x"), fixture.bind(POSITIONAL, Map.of("street", "x", "other", 1), 1)[0]);
            assertEquals(ADDR.newValue(), fixture.bind(POSITIONAL, fieldMap(null, null), 1)[0]);

            // The value read from the column into a Map<String, Object> property binds back as the same UDT.
            final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
            when(definitions.size()).thenReturn(2);
            when(definitions.getName(0)).thenReturn("c");
            when(definitions.getType(0)).thenReturn(ADDR);
            when(definitions.getName(1)).thenReturn("id");
            when(definitions.getType(1)).thenReturn(DataType.cint());
            final MapBean bean = CassandraExecutor.toEntity(row(definitions, expected, 7), MapBean.class);
            assertEquals(fieldMap("x", 5), bean.getC());
            final Object[] bound = fixture.bind(NAMED, bean);
            assertEquals(expected, bound[0]);
            assertEquals(7, bound[1]);

            // A batch row.
            fixture.binds.clear();
            fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(fieldMap("x", 5), 1), List.of(fieldMap("y", 6), 2)),
                    BatchStatement.Type.UNLOGGED);
            assertEquals(2, fixture.binds.size());
            assertEquals(expected, fixture.binds.get(0)[0]);
            assertEquals(addr("y", 6), fixture.binds.get(1)[0]);

            // A driver value is bound as it is.
            assertSame(expected, fixture.bind(POSITIONAL, expected, 1)[0]);

            // A value of the wrong type for its field is reported by the driver's exception type, with the field's CQL type and
            // the value's class, in a message that names the parameter and the field; the driver's own exception is the cause.
            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Map.of("street", 5), 1));
            assertEquals(DataType.text(), e.getCqlType());
            assertEquals(com.google.common.reflect.TypeToken.of(Integer.class), e.getJavaType());
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("'street'"), e.getMessage());
            assertInstanceOf(CodecNotFoundException.class, e.getCause());
            assertTrue(assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", Map.of("zip", 5L), "id", 1))).getMessage()
                    .contains("'zip'"));

            // A collection for the UDT column is no field map: the driver's own failure, as before.
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, new ArrayList<>(List.of("x", 5)), 1));
        }
    }

    /**
     * The single parameter of a one-marker query for a UDT column: a {@code Map} with an entry named after one of the UDT's
     * fields is the column value (it failed with "Missing required parameter"); a {@code Map} keyed by the marker's name is
     * still the named-parameter container, and one naming neither still misses its parameter.
     */
    @Test
    public void testASingleMapParameterForAUdtColumn() {
        final UDTValue expected = addr("x", 5);

        try (Fixture fixture = Fixture.single(REGISTRY, ADDR)) {
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, fieldMap("x", 5))[0]);
            assertEquals(expected, fixture.bind(SINGLE_NAMED, fieldMap("x", 5))[0]);
            assertEquals(ADDR.newValue().setInt("zip", 5), fixture.bind(SINGLE_POSITIONAL, Map.of("zip", 5))[0]);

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
        final List<UDTValue> expected = List.of(addr("x", 5), addr("y", 6));
        final List<Map<String, Object>> maps = List.of(fieldMap("x", 5), fieldMap("y", 6));

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(ADDR, true))) {
            assertEquals(expected, fixture.bind(POSITIONAL, maps, 1)[0]);
            assertEquals(expected, fixture.bind(NAMED, Map.of("c", maps, "id", 1))[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, java.util.Optional.of(maps), 1)[0]);

            // Driver values are bound as they are (no copy).
            assertSame(expected, fixture.bind(POSITIONAL, expected, 1)[0]);
        }

        try (Fixture fixture = Fixture.single(REGISTRY, DataType.list(ADDR, true))) {
            // The single parameter: the column value (two elements), and a one-element list, which is no UDT list's element.
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, maps)[0]);
            assertEquals(List.of(addr("x", 5)), fixture.bind(SINGLE_POSITIONAL, List.of(fieldMap("x", 5)))[0]);
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.set(ADDR, true))) {
            assertEquals(Set.of(addr("x", 5)), fixture.bind(POSITIONAL, new LinkedHashSet<>(List.of(fieldMap("x", 5))), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.map(DataType.text(), ADDR, true))) {
            assertEquals(Map.of("k", addr("x", 5)), fixture.bind(POSITIONAL, Map.of("k", fieldMap("x", 5)), 1)[0]);
        }

        try (Fixture fixture = Fixture.single(REGISTRY, DataType.map(DataType.text(), ADDR, true))) {
            // The single Map parameter that is not keyed by the marker's name is the column value.
            assertEquals(Map.of("k", addr("x", 5)), fixture.bind(SINGLE_POSITIONAL, Map.of("k", fieldMap("x", 5)))[0]);
            assertEquals(Map.of("k", addr("x", 5)), fixture.bind(SINGLE_NAMED, Map.of("k", fieldMap("x", 5)))[0]);
        }
    }

    /**
     * A codec registered for the UDT and a {@code Map} keeps its precedence: the {@code Map} is bound as it is, for the codec
     * to encode, alone and as an element of a list.
     */
    @Test
    @SuppressWarnings("rawtypes")
    public void testARegisteredMapCodecForTheUdtStillEncodesTheMap() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType udt = userType(registry, "addr", "street", DataType.text(), "zip", DataType.cint());
        registry.register(UDTCodec.create(udt, Map.class));
        final Map<String, Object> map = fieldMap("x", 5);

        try (Fixture fixture = Fixture.of(registry, udt)) {
            assertSame(map, fixture.bind(POSITIONAL, map, 1)[0]);
        }

        try (Fixture fixture = Fixture.single(registry, udt)) {
            assertSame(map, fixture.bind(SINGLE_POSITIONAL, map)[0]);
        }

        final List<Map<String, Object>> maps = List.of(map);

        try (Fixture fixture = Fixture.of(registry, DataType.list(udt, true))) {
            assertSame(maps, fixture.bind(POSITIONAL, maps, 1)[0]);
        }
    }

    /**
     * A {@code Map} that names no field of the UDT is not written as a UDT of {@code null} fields, on any bind path: an empty
     * {@code Map}, a field name in another case, a typo, or a {@code Map} that cannot hold {@code String} keys is bound
     * unchanged and rejected by the driver as before, also among the elements of a collection column; a silent all-null UDT
     * would overwrite the stored one. A nested UDT field keeps its rule: any {@code Map} is that UDT.
     */
    @Test
    public void testAMapNamingNoFieldOfTheUdtIsNotWrittenAsAUdt() {
        final java.util.TreeMap<Integer, String> intKeys = new java.util.TreeMap<>(Map.of(1, "x"));
        final List<Map<?, ?>> noFieldMaps = List.of(new LinkedHashMap<>(), Map.of("Street", "s"), Map.of("bogus", 1), intKeys);

        try (Fixture fixture = Fixture.of(REGISTRY, ADDR)) {
            for (final Map<?, ?> map : noFieldMaps) {
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, map, 1), map.toString());
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", map, "id", 1)), map.toString());
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, java.util.Optional.of(map), 1), map.toString());
                assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(map, 1)), BatchStatement.Type.UNLOGGED), map.toString());
            }

            assertEquals(0, fixture.binds.size());
        }

        try (Fixture fixture = Fixture.single(REGISTRY, ADDR)) {
            // The single parameter of a one-marker query: a named-parameter container without its parameter, as before (a TreeMap
            // of Integer keys failed its lookup with a bare ClassCastException).
            for (final Map<?, ?> map : noFieldMaps) {
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_POSITIONAL, map), map.toString()).getMessage()
                        .contains("Missing required parameter: 'c'"), map.toString());
                assertTrue(assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_NAMED, map), map.toString()).getMessage()
                        .contains("Missing required parameter: 'c'"), map.toString());
            }

            // The positional SP path with one marker: update(Class, props, condition) with a condition without parameters.
            for (final Map<?, ?> map : noFieldMaps) {
                assertThrows(CodecNotFoundException.class, () -> fixture.executor.update(MapBean.class, Map.of("c", map), Filters.expr("id = 1")),
                        map.toString());
            }

            assertEquals(0, fixture.binds.size());
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(ADDR, true))) {
            for (final Map<?, ?> map : noFieldMaps) {
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(map), 1), map.toString());
                // Beside a field map: the list is not bound with a UDT of null fields in it; the driver's list codec, selected by
                // the UDT the field map became, rejects the Map as an element of the wrong type.
                assertThrows(InvalidTypeException.class, () -> fixture.bind(POSITIONAL, List.of(fieldMap("x", 5), map), 1), map.toString());
            }

            assertEquals(0, fixture.binds.size());
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.map(DataType.text(), ADDR, true))) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Map.of("k", Map.of("bogus", 1)), 1));
        }

    }

    // A UDT holding a nested UDT, a collection of UDTs and a text field; and one holding that UDT.
    private static final UserType OUTER = userType(REGISTRY, "outer_n", "home", ADDR, "items", DataType.list(ADDR, true), "tag", DataType.text());
    private static final UserType TOP = userType(REGISTRY, "top_n", "o", OUTER);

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
        final UDTCodec<Map> codec = UDTCodec.create(OUTER, Map.class);

        for (final Map<?, ?> noField : List.of(new LinkedHashMap<>(), Map.of("Street", "x"), Map.of("bogus", 1))) {
            try (Fixture fixture = Fixture.of(REGISTRY, OUTER)) {
                final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("home", noField), 1));
                assertNamesNoField(e, "home");
                assertTrue(e.getMessage().contains("parameter 'c'"), e.getMessage());

                assertNamesNoField(
                        assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("items", List.of(fieldMap("x", 5), noField)), 1)),
                        "items");
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", mapOf("home", noField), "id", 1))), "home");
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, java.util.Optional.of(mapOf("home", noField)), 1)),
                        "home");
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.executor.prepareBatchUpdateStatement(POSITIONAL,
                        List.of(List.of(mapOf("home", noField), 1)), BatchStatement.Type.UNLOGGED)), "home");
                assertEquals(0, fixture.binds.size());
            }

            try (Fixture fixture = Fixture.single(REGISTRY, OUTER)) {
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(SINGLE_POSITIONAL, mapOf("home", noField))), "home");
                assertNamesNoField(assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.update(MapBean.class, Map.of("c", mapOf("home", noField)), Filters.expr("id = 1"))), "home");
                assertEquals(0, fixture.binds.size());
            }

            // Two levels down, the path to the field; and the nested UDT of a UDT element of a list column.
            try (Fixture fixture = Fixture.of(REGISTRY, TOP)) {
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("o", mapOf("home", noField)), 1)), "o.home");
            }

            try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(OUTER, true))) {
                assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, List.of(mapOf("home", noField)), 1)), "home");
            }

            // A UDTCodec<Map>: a nested UDT's Map, and the value itself.
            assertNamesNoField(assertThrows(CodecNotFoundException.class, () -> codec.serialize(mapOf("home", noField), ProtocolVersion.V4)), "home");
            final CodecNotFoundException root = assertThrows(CodecNotFoundException.class, () -> codec.serialize(noField, ProtocolVersion.V4));
            assertTrue(root.getMessage().contains("names no field of ks.outer_n"), root.getMessage());
            assertEquals(OUTER, root.getCqlType());
        }

        // A Map with a field mapped to null is a UDT of null fields; a null nested UDT is null.
        try (Fixture fixture = Fixture.of(REGISTRY, OUTER)) {
            assertEquals(OUTER.newValue().setUDTValue("home", ADDR.newValue()), fixture.bind(POSITIONAL, mapOf("home", mapOf("street", null)), 1)[0]);
            assertEquals(OUTER.newValue().setString("tag", "t"), fixture.bind(POSITIONAL, mapOf("home", null, "tag", "t"), 1)[0]);
        }

        // What a UDT reads as is written back: a nested UDT of null fields, an empty collection field, a null nested UDT or text.
        final List<UDTValue> stored = List.of(OUTER.newValue().setUDTValue("home", ADDR.newValue()).setList("items", List.of()),
                OUTER.newValue().setList("items", List.of(ADDR.newValue(), addr("x", 5))).setString("tag", "t"), OUTER.newValue());

        try (Fixture fixture = Fixture.of(REGISTRY, OUTER)) {
            for (final UDTValue value : stored) {
                final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
                when(definitions.size()).thenReturn(2);
                when(definitions.getName(0)).thenReturn("c");
                when(definitions.getType(0)).thenReturn(OUTER);
                when(definitions.getName(1)).thenReturn("id");
                when(definitions.getType(1)).thenReturn(DataType.cint());
                final MapBean bean = CassandraExecutor.toEntity(row(definitions, value, 7), MapBean.class);
                assertEquals(value, fixture.bind(NAMED, bean)[0], value.toString());

                final Map<?, ?> decoded = codec.deserialize(TypeCodec.userType(OUTER).serialize(value, ProtocolVersion.V4), ProtocolVersion.V4);
                assertEquals(value, decode(OUTER, codec.serialize(decoded, ProtocolVersion.V4)), value.toString());
            }
        }
    }

    /**
     * A collection of field maps of another kind than its column, or in an array or a wrapper, still becomes the column's
     * collection with its maps written as UDTs: a {@code Set} of maps for a {@code list} column on the single-marker SP path
     * (an entity update with a condition without parameters) and in an {@code Optional} failed with
     * {@code CodecNotFoundException}; an {@code Object[]} of maps was bound as a list of maps; and a list of a driver UDT value
     * followed by a field map was bound as it is. A UDT's field map for a {@code list} or {@code set} column is no collection
     * of field maps: it is rejected on every path, also wrapped.
     */
    @Test
    @SuppressWarnings("rawtypes")
    public void testFieldMapsInACollectionOfAnotherKindAnArrayAWrapperOrBesideDriverValues() {
        final List<UDTValue> expected = List.of(addr("x", 5), addr("y", 6));
        final Set<Map<String, Object>> set = new LinkedHashSet<>(List.of(fieldMap("x", 5), fieldMap("y", 6)));

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(ADDR, true))) {
            assertEquals(expected, fixture.bind(POSITIONAL, set, 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, java.util.Optional.of(set), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Holder.of(java.util.Optional.of(set)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, new Object[] { fieldMap("x", 5), fieldMap("y", 6) }, 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, new Map[] { fieldMap("x", 5), fieldMap("y", 6) }, 1)[0]);

            // A driver value first, a field map after it (the registry infers the list's codec from the first element only).
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(addr("x", 5), fieldMap("y", 6)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(fieldMap("x", 5), addr("y", 6)), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.set(ADDR, true))) {
            assertEquals(Set.copyOf(expected), fixture.bind(POSITIONAL, List.of(fieldMap("x", 5), fieldMap("y", 6)), 1)[0]);
        }

        try (Fixture fixture = Fixture.single(REGISTRY, DataType.list(ADDR, true))) {
            // The positional SP path with one marker: update(Class, props, condition) with a condition without parameters.
            fixture.binds.clear();
            fixture.executor.update(MapBean.class, Map.of("c", set), Filters.expr("id = 1"));
            assertEquals(1, fixture.binds.size());
            assertEquals(expected, fixture.binds.get(0)[0]);

            // The single parameter of a one-marker query: a mixed list is the column value.
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, List.of(addr("x", 5), fieldMap("y", 6)))[0]);
        }

        for (final DataType collectionType : List.of(DataType.list(ADDR, true), DataType.set(ADDR, true))) {
            try (Fixture fixture = Fixture.of(REGISTRY, collectionType)) {
                // A Map for a list or set column holding UDTs is no field map of anything, bare or wrapped (it was converted to a
                // one-element list and written as a list of one UDT).
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, fieldMap("x", 5), 1));
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, java.util.Optional.of(fieldMap("x", 5)), 1));
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", fieldMap("x", 5), "id", 1)));
                assertEquals(0, fixture.binds.size());
            }

            try (Fixture fixture = Fixture.single(REGISTRY, collectionType)) {
                assertThrows(CodecNotFoundException.class, () -> fixture.executor.update(MapBean.class, Map.of("c", fieldMap("x", 5)), Filters.expr("id = 1")));
                assertEquals(0, fixture.binds.size());
            }
        }
    }

    // ---- UDT fields -------------------------------------------------------------------------------------------------------

    public static class Host {
        private String name;
        private InetAddress ip;
        private Optional<InetAddress> alt;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public InetAddress getIp() {
            return ip;
        }

        public void setIp(final InetAddress ip) {
            this.ip = ip;
        }

        public Optional<InetAddress> getAlt() {
            return alt;
        }

        public void setAlt(final Optional<InetAddress> alt) {
            this.alt = alt;
        }
    }

    /**
     * An {@code inet} field of a UDT is written by a {@code UDTCodec} for a {@code Map} or a bean (every address is an
     * {@code Inet4Address} or {@code Inet6Address}, which the exact-class codec lookup missed: {@code CodecNotFoundException}),
     * so a UDT holding an address that was read is written back.
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testAUdtCodecWritesAnInetField() throws Exception {
        final CodecRegistry registry = new CodecRegistry();
        final UserType udt = userType(registry, "host", "name", DataType.text(), "ip", DataType.inet(), "alt", DataType.inet());
        final InetAddress v4 = InetAddress.getByAddress(new byte[] { 10, 1, 2, 3 });
        final InetAddress v6 = InetAddress.getByName("::1");

        final UDTCodec<Map> mapCodec = UDTCodec.create(udt, Map.class);
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("name", "a");
        map.put("ip", v4);
        map.put("alt", v6);
        final Map decoded = mapCodec.deserialize(mapCodec.serialize(map, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals(map, new LinkedHashMap<>(decoded));
        // What was read is written back.
        assertEquals(map, new LinkedHashMap<>(mapCodec.deserialize(mapCodec.serialize(decoded, ProtocolVersion.V4), ProtocolVersion.V4)));

        final UDTCodec<Host> beanCodec = UDTCodec.create(udt, Host.class);
        final Host host = new Host();
        host.setName("b");
        host.setIp(v4);
        host.setAlt(Optional.of(v6));
        final Host read = beanCodec.deserialize(beanCodec.serialize(host, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals("b", read.getName());
        assertEquals(v4, read.getIp());
        assertEquals(Optional.of(v6), read.getAlt());
    }

    // A codec for values of javaClass stored as the CQL type of the inner codec.
    private static final class MappedCodec<T, I> extends TypeCodec<T> {
        private final TypeCodec<I> inner;
        private final Function<T, I> toInner;
        private final Function<I, T> fromInner;

        MappedCodec(final Class<T> javaClass, final TypeCodec<I> inner, final Function<T, I> toInner, final Function<I, T> fromInner) {
            super(inner.getCqlType(), javaClass);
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

    // An int[] codec for list<int>, as the driver extras' IntArrayCodec.
    private static TypeCodec<int[]> intArrayCodec() {
        return new MappedCodec<>(int[].class, TypeCodec.list(TypeCodec.cint()), array -> {
            final List<Integer> list = new ArrayList<>();

            for (final int i : array) {
                list.add(i);
            }

            return list;
        }, list -> list.stream().mapToInt(Integer::intValue).toArray());
    }

    public static class Nums {
        private List<Integer> nums;

        public List<Integer> getNums() {
            return nums;
        }

        public void setNums(final List<Integer> nums) {
            this.nums = nums;
        }
    }

    private static UDTValue decode(final UserType udt, final ByteBuffer bytes) {
        return TypeCodec.userType(udt).deserialize(bytes, ProtocolVersion.V4);
    }

    /**
     * A {@code List}, {@code Set} or {@code Map} value of a {@code list}, {@code set} or {@code map} UDT field is written with
     * the codec the registry selects for the field type and the value, whichever other codecs are registered for that CQL type:
     * with an {@code int[]} codec registered for {@code list<int>}, every {@code List} value failed with
     * {@code ClassCastException} (the first registered codec was used).
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testACollectionUdtFieldIsWrittenWithTheCodecSelectedByValue() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(intArrayCodec());
        final UserType udt = userType(registry, "nums_holder", "nums", DataType.list(DataType.cint()));
        final UDTCodec<Map> mapCodec = UDTCodec.create(udt, Map.class);
        final TypeCodec<List<Integer>> listCodec = TypeCodec.list(TypeCodec.cint());

        // A List, and a Set (copied into the field's kind), are written as the list; the registered codec still writes an int[].
        for (final Object value : new Object[] { new ArrayList<>(List.of(1, 2)), new LinkedHashSet<>(List.of(1, 2)), new int[] { 1, 2 } }) {
            final UDTValue written = decode(udt, mapCodec.serialize(Map.of("nums", value), ProtocolVersion.V4));
            assertEquals(List.of(1, 2), written.get("nums", listCodec), value.getClass().getName());
        }

        // A bean's List<Integer> property, which reads the field (decoded as an int[] by the registered codec).
        final UDTCodec<Nums> beanCodec = UDTCodec.create(udt, Nums.class);
        final Nums nums = new Nums();
        nums.setNums(new ArrayList<>(List.of(3, 4)));
        final ByteBuffer bytes = beanCodec.serialize(nums, ProtocolVersion.V4);
        assertEquals(List.of(3, 4), decode(udt, bytes).get("nums", listCodec));
        assertEquals(List.of(3, 4), beanCodec.deserialize(bytes, ProtocolVersion.V4).getNums());

        // A map<text, text> field with another codec registered for that CQL type.
        final CodecRegistry mapRegistry = new CodecRegistry();
        final TypeCodec<Map<String, String>> textMapCodec = TypeCodec.map(TypeCodec.varchar(), TypeCodec.varchar());
        mapRegistry.register(new MappedCodec<>(StringBuilder.class, textMapCodec, sb -> Map.of("sb", sb.toString()), m -> new StringBuilder(m.toString())));
        final UserType mapUdt = userType(mapRegistry, "map_holder", "m", DataType.map(DataType.text(), DataType.text()));
        final UDTCodec<Map> mapUdtCodec = UDTCodec.create(mapUdt, Map.class);
        final UDTValue written = decode(mapUdt, mapUdtCodec.serialize(Map.of("m", new LinkedHashMap<>(Map.of("a", "b"))), ProtocolVersion.V4));
        assertEquals(Map.of("a", "b"), written.get("m", textMapCodec));
    }

    /**
     * A codec registered for the value as given comes first: a {@code Set} codec registered for a {@code list<int>} field
     * encodes a {@code Set} value (it was copied into a list and written with the field's own codec).
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testACodecRegisteredForTheGivenCollectionValueWins() {
        final CodecRegistry registry = new CodecRegistry();
        final TypeCodec<List<Integer>> listCodec = TypeCodec.list(TypeCodec.cint());
        // Recognizable: it writes every element plus 100.
        registry.register(new MappedCodec<Set, List<Integer>>(Set.class, listCodec, set -> {
            final List<Integer> list = new ArrayList<>();

            for (final Object element : set) {
                list.add((Integer) element + 100);
            }

            return list;
        }, LinkedHashSet::new));
        final UserType udt = userType(registry, "set_holder", "nums", DataType.list(DataType.cint()));
        final UDTCodec<Map> mapCodec = UDTCodec.create(udt, Map.class);

        final UDTValue fromSet = decode(udt, mapCodec.serialize(Map.of("nums", new LinkedHashSet<>(List.of(1, 2))), ProtocolVersion.V4));
        assertEquals(List.of(101, 102), fromSet.get("nums", listCodec));

        // A List is no Set: the list codec the registry builds for it writes it unchanged.
        final UDTValue fromList = decode(udt, mapCodec.serialize(Map.of("nums", new ArrayList<>(List.of(1, 2))), ProtocolVersion.V4));
        assertEquals(List.of(1, 2), fromList.get("nums", listCodec));
    }
}
