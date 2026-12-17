/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.ADDR;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.HOLDER;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.INNER;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.NAMED;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.SINGLE_NAMED;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.addr;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.definitions;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.fieldMap;
import static com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.mappedCodec;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.Serializable;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.data.CqlVector;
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
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.AddrMapCodec;
import com.landawn.abacus.da.cassandra.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.u.Nullable;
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

    @Test
    public void distinctFieldNamesMustNotMergeWhenDecodedAsMapKeys() {
        // Both names decode to the same byte. The first value is deliberately null.
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("encoded"))
                .withField(CqlIdentifier.fromInternal("QQ=="), DataTypes.TEXT)
                .withField(CqlIdentifier.fromInternal("QR=="), DataTypes.TEXT)
                .build();
        final Row value = row(definitions("mbb"), udt.newValue().setString(1, "other"));
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(value, Texts.class));
        assertTrue(failure.getMessage().contains("distinct keys"), failure.getMessage());
    }

    private static final TupleType INT_TEXT = DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT);

    public record SwappedAddress(@Column(name = "zip") int street, @Column(name = "street") String zip) {
    }

    @Test
    public void udtFieldsUseExactNamesEvenWhenTheInputMapDoesNot() {
        final UserDefinedType type = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("case_sensitive"))
                .withField(CqlIdentifier.fromInternal("upc"), DataTypes.TEXT)
                .withField(CqlIdentifier.fromInternal("UPC"), DataTypes.TEXT)
                .build();
        final UserDefinedType outer = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("outer_case"))
                .withField(CqlIdentifier.fromInternal("payload"), type)
                .build();
        final var codec = CassandraExecutor.UDTCodec.create(type, Map.class);
        final var nested = CassandraExecutor.UDTCodec.create(outer, Map.class);
        final Map<String, String> folded = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        folded.put("upc", "lower");
        final var expected = type.newValue().setString(0, "lower");
        assertEquals(expected, codec.serialize(folded));
        assertEquals(expected, nested.serialize(Map.of("payload", folded)).getUdtValue(0));
        folded.clear();
        folded.put("UpC", "neither");
        assertThrows(CodecNotFoundException.class, () -> codec.serialize(folded));
        assertThrows(CodecNotFoundException.class, () -> nested.serialize(Map.of("payload", folded)));

        final Map<String, String> identity = new IdentityHashMap<>();
        identity.put(new String("upc"), "lower");
        assertEquals(expected, codec.serialize(identity));
        identity.put(new String("upc"), "other");
        assertThrows(IllegalArgumentException.class, () -> codec.serialize(identity));
    }

    @Test
    public void udtAndPositionalColumnsUsePhysicalNamesWhileExplicitMarkersUsePropertyNames() {
        final SwappedAddress source = new SwappedAddress(7, "Oak");
        final var codec = CassandraExecutor.UDTCodec.create(ADDR, SwappedAddress.class);
        assertEquals(source, codec.deserialize(addr("Oak", 7)));
        assertEquals(addr("Oak", 7), codec.serialize(source));

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, true, new String[] { "street", "zip" }, DataTypes.TEXT, DataTypes.INT)) {
            final Object[] expected = { "Oak", 7 };
            assertArrayEquals(expected, fixture.bind("INSERT INTO t(street,zip) VALUES (?,?)", source));
            assertArrayEquals(expected, fixture.bind("INSERT INTO t(street,zip) VALUES (:zip,:street)", source));
        }
    }

    public record QuotedAddress(@Column(name = "\"firstName\"") String code, String firstName) {
    }

    @Test
    public void preparedColumnsAndNamedMarkersResolveQuotedSiblingsIndependently() {
        final QuotedAddress source = new QuotedAddress("key", "display");
        final String insert = "INSERT INTO items (\"firstName\", first_name) VALUES ";
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, true, new String[] { "firstName", "first_name" }, DataTypes.TEXT, DataTypes.TEXT)) {
            final Object[] expected = { "key", "display" };
            assertArrayEquals(expected, fixture.bind(insert + "(?, ?)", source));
            assertArrayEquals(expected, fixture.bind(insert + "(:code, :firstName)", source));
            assertArrayEquals(expected, fixture.bind(insert + "(?, ?)", Map.of("firstName", "key", "first_name", "display")));
        }
    }

    public record TypedAddress<T>(T street, int zip) {
    }

    public record AddressViews(TypedAddress<Number> amount, TypedAddress<ByteBuffer> encoded, TypedAddress<String> label) {
    }

    @Test
    public void udtFieldsUseTheGenericBindingOfEachProperty() {
        final BigDecimal exact = new BigDecimal("9007199254740993.12345678901234567890");
        final ColumnDefinitions columns = definitions("amount", "encoded", "label");
        final Row row = row(columns, addr(exact.toString(), 1), addr("AQI=", 2), addr("Oak", 3));
        final AddressViews expected = new AddressViews(new TypedAddress<>(exact, 1), new TypedAddress<>(ByteBuffer.wrap(new byte[] { 1, 2 }), 2),
                new TypedAddress<>("Oak", 3));

        // Three fields have the same raw bean class and UDT definition. A cache must keep their bindings distinct.
        assertEquals(expected, CassandraExecutor.toEntity(row, AddressViews.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(columns, row), AddressViews.class).getFirst());
        final Dataset data = CassandraExecutor.extractData(resultSet(columns, row), AddressViews.class);
        assertEquals(expected.amount(), data.getColumn("amount").getFirst());
        assertEquals(expected.encoded(), data.getColumn("encoded").getFirst());
        assertEquals(expected.label(), data.getColumn("label").getFirst());
    }

    public record NestedAddresses(Set<TypedAddress<List<List<Number>>>> addresses) {
    }

    @Test
    public void nestedSingletonUdtFieldsPreserveEveryLevelOfKeyIdentity() {
        final var columns = definitions("addresses");
        final var first = new TypedAddress<List<List<Number>>>(List.of(List.of(new BigDecimal("1.00"))), 3);
        final var second = new TypedAddress<List<List<Number>>>(List.of(List.of(new BigDecimal("1.000"))), 3);
        for (int depth = 0; depth <= 2; depth++) {
            final String open = "[".repeat(depth);
            final String close = "]".repeat(depth);
            final var pair = List.of(addr(open + "1.00" + close, 3), addr(open + "1.000" + close, 3));
            assertEquals(Set.of(first, second), CassandraExecutor.toEntity(row(columns, pair), NestedAddresses.class).addresses());
        }
    }

    public record AddressMembers(Set<TypedAddress<Number>> beans, Set<TypedAddress<java.util.Optional<Number>>> wrapped, Set<Map<String, Number>> maps,
            Set<TypedAddress<List<Number>>> amounts, List<TypedAddress<Number>> ordinary) {
    }

    @Test
    public void udtMembersPreserveDecimalScaleAcrossBeanWrapperMapAndJsonFields() {
        final var columns = definitions("beans", "wrapped", "maps", "amounts", "ordinary");
        final var pair = List.of(addr("1.00", 3), addr("1.000", 3));
        final var arrays = List.of(addr("[1.00]", 3), addr("[1.000]", 3));
        final var input = row(columns, pair, pair, pair, arrays, pair);
        final var first = new BigDecimal("1.00");
        final var second = new BigDecimal("1.000");
        final var expected = new AddressMembers(Set.of(new TypedAddress<>(first, 3), new TypedAddress<>(second, 3)),
                Set.of(new TypedAddress<>(java.util.Optional.of(first), 3), new TypedAddress<>(java.util.Optional.of(second), 3)),
                Set.of(Map.of("street", first, "zip", 3), Map.of("street", second, "zip", 3)),
                Set.of(new TypedAddress<>(List.of(first), 3), new TypedAddress<>(List.of(second), 3)),
                List.of(new TypedAddress<>(1.0d, 3), new TypedAddress<>(1.0d, 3)));

        // The same field type is also an ordinary list value. Only members need to preserve scale.
        assertEquals(expected, CassandraExecutor.toEntity(input, AddressMembers.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(columns, input), AddressMembers.class).getFirst());
        assertEquals(expected.beans(), CassandraExecutor.extractData(resultSet(columns, input), AddressMembers.class).getColumn("beans").getFirst());
    }

    public record AddressIndexes(Map<TypedAddress<Number>, TypedAddress<Number>> indexes) {
    }

    @Test
    public void udtMapKeysKeepTheirScaleIndependentlyOfOrdinaryValues() {
        final var columns = definitions("indexes");
        final var first = addr("1.00", 7);
        final var second = addr("1.000", 7);
        final var indexes = CassandraExecutor.toEntity(row(columns, Map.of(first, second, second, first)), AddressIndexes.class).indexes();
        assertEquals(2, indexes.size());
        for (final var amount : List.of("1.00", "1.000")) {
            assertEquals(new TypedAddress<>(1.0d, 7), indexes.get(new TypedAddress<Number>(new BigDecimal(amount), 7)));
        }
    }

    public record AddressMember(Set<TypedAddress<Number>> single) {
    }

    @Test
    public void singleUdtUsesTheSameNumericPolicyAsASetOfUdts() {
        final var member = CassandraExecutor.toEntity(row(definitions("single"), addr("1.000", 3)), AddressMember.class);
        assertEquals(Set.of(new TypedAddress<>(new BigDecimal("1.000"), 3)), member.single());
    }

    public record AddressProjection(String street) {
        public int getZip() {
            return 42;
        }

        public District getDistrict() {
            return new District();
        }
    }

    public static class District {
        public String name;
    }

    @Test
    public void computedRecordGettersNeverDecodeUnassignableColumns() {
        final ColumnDefinitions columns = definitions("street", "zip", "district.name");
        final Row row = row(columns, "Oak");
        when(row.getObject(1)).thenThrow(new IllegalStateException("computed property"));
        when(row.getObject(2)).thenThrow(new IllegalStateException("computed intermediate"));

        final AddressProjection expected = new AddressProjection("Oak");
        assertEquals(expected, CassandraExecutor.toEntity(row, AddressProjection.class));
        assertEquals(expected, CassandraExecutor.toList(resultSet(columns, row), AddressProjection.class).getFirst());

        final UdtValue value = mock(UdtValue.class);
        when(value.getObject(0)).thenReturn("Oak");
        when(value.getObject(1)).thenThrow(new IllegalStateException("computed field"));
        assertEquals(expected, CassandraExecutor.UDTCodec.create(ADDR, AddressProjection.class).deserialize(value));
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

    @Test
    public void ignoredColumnsNeverInvokeTheirCodecs() {
        final ColumnDefinitions defs = definitions("s", "other", "other.value");
        final Row row = row(defs, "kept");
        when(row.getObject(1)).thenThrow(new IllegalStateException("unmapped"));
        when(row.getObject(2)).thenThrow(new IllegalStateException("unmapped path"));

        assertEquals("kept", CassandraExecutor.toEntity(row, Texts.class).getS());
        assertEquals("kept", CassandraExecutor.toList(resultSet(defs, row), Texts.class).getFirst().getS());
    }

    @Test
    public void excessivePageSizeIsOnlyAnAllocationHint() {
        final ColumnDefinitions defs = definitions("s");
        final ResultSet rows = resultSet(defs, row(defs, "kept"));
        when(rows.getAvailableWithoutFetching()).thenReturn(Integer.MAX_VALUE);

        assertEquals("kept", CassandraExecutor.extractData(rows, Texts.class).getColumn("s").getFirst());
        assertEquals("kept", CassandraExecutor.toList(rows, Texts.class).getFirst().getS());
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

    @Test
    public void abstractMapFactoryIsDeferredUntilTheFirstRow() {
        final ColumnDefinitions columns = definitions("id");
        assertEquals(List.of(), CassandraExecutor.toList(resultSet(columns), AbstractRowMap.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(resultSet(columns, row(columns, "1")), AbstractRowMap.class));

        final ResultSet rows = resultSet(columns, row(columns, "1"), row(columns, "2"));
        assertEquals(List.of(Map.of("id", "1"), Map.of("id", "2")), CassandraExecutor.toList(rows, LinkedHashMap.class));
    }

    @Test
    public void sequencedAndImmutableRowsRetainColumnOrderAndRejectDuplicateInverseKeys() {
        final ColumnDefinitions columns = definitions("z", "a", "m");
        final Row row = row(columns, "third", "first", "third");
        final Map<?, ?> ordered = CassandraExecutor.toList(resultSet(columns, row), SequencedMap.class).getFirst();
        assertEquals(List.of("z", "a", "m"), List.copyOf(ordered.keySet()));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(resultSet(columns, row), ImmutableBiMap.class));

        for (final Class<?> rowClass : List.of(SequencedCollection.class, SequencedSet.class, ImmutableCollection.class, CopyOnWriteArrayList.class,
                CopyOnWriteArraySet.class)) {
            final Object result = CassandraExecutor.toList(resultSet(columns, row), rowClass).getFirst();
            assertInstanceOf(rowClass, result);
            final Collection<?> values = (Collection<?>) result;
            assertEquals(Set.class.isAssignableFrom(rowClass) ? List.of("third", "first") : List.of("third", "first", "third"), List.copyOf(values));

            if (rowClass == ImmutableCollection.class) {
                assertThrows(UnsupportedOperationException.class, values::clear);
            }
        }
    }

    public record NamedAddress(ImmutableBiMap<String, Object> address) {
    }

    public static class SizedUdtList extends ArrayList<Object> {
        private static final long serialVersionUID = 1L;
        final int sizeHint;

        public SizedUdtList() {
            sizeHint = -1;
        }

        public SizedUdtList(final int size) {
            sizeHint = size;
        }
    }

    @Test
    public void udtAndRowConstructionKeepTheirOriginalCapacityContracts() {
        final SizedUdtList fields = CassandraExecutor.UDTCodec.create(ADDR, SizedUdtList.class).deserialize(addr("Main", 7));
        assertEquals(2, fields.sizeHint);
        final ColumnDefinitions columns = definitions("street", "zip");
        final SizedUdtList row = CassandraExecutor.toList(resultSet(columns, row(columns, "Main", 7)), SizedUdtList.class).getFirst();
        assertEquals(-1, row.sizeHint);
        assertEquals(fields, row);
    }

    @Test
    public void udtCodecsReturnTheRequestedMapAndCollectionClasses() {
        final UdtValue address = addr("Main", 7);
        final Map<?, ?> ordered = CassandraExecutor.UDTCodec.create(ADDR, SequencedMap.class).deserialize(address);
        assertEquals(List.of("street", "zip"), List.copyOf(ordered.keySet()));
        final Map<?, ?> immutable = CassandraExecutor.UDTCodec.create(ADDR, ImmutableBiMap.class).deserialize(address);
        assertInstanceOf(ImmutableBiMap.class, immutable);
        assertEquals(Map.of("street", "Main", "zip", 7), immutable);
        assertThrows(UnsupportedOperationException.class, immutable::clear);
        final NamedAddress projection = CassandraExecutor.toEntity(row(definitions("address"), address), NamedAddress.class);
        assertEquals(immutable, projection.address());

        for (final Class<?> rowClass : List.of(SequencedCollection.class, SequencedSet.class, ImmutableCollection.class, CopyOnWriteArrayList.class,
                CopyOnWriteArraySet.class)) {
            final Object result = CassandraExecutor.UDTCodec.create(ADDR, rowClass).deserialize(address);
            assertInstanceOf(rowClass, result);
            assertEquals(List.of("Main", 7), List.copyOf((Collection<?>) result));
        }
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

    @Test
    public void oversizedBatchFailsBeforePreparingOrGeneratingAnyStatements() {
        try (Fixture fixture = Fixture.of(ADDR)) {
            // Deliberately invalid rows. Exceeding the protocol limit must fail before any statement is built.
            final List<Object> rows = java.util.Collections.nCopies(65_536, new Object());
            assertThrows(IllegalStateException.class, () -> fixture.executor.prepareBatchUpdateStatement(POSITIONAL, rows, null));
            assertThrows(IllegalStateException.class, () -> fixture.executor.prepareBatchInsertStatement(rows, null));
            org.mockito.Mockito.verify(fixture.executor.session(), org.mockito.Mockito.never()).prepare(anyString());
        }
    }

    @Test
    public void codecRejectsValueClassesWithBeanLikeAccessors() {
        final var codec = CassandraExecutor.UDTCodec.create(ADDR, java.util.GregorianCalendar.class);
        assertThrows(IllegalArgumentException.class,
                () -> codec.encode(new java.util.GregorianCalendar(), com.datastax.oss.driver.api.core.ProtocolVersion.DEFAULT));
    }

    public record Amount(Number amount) {
    }

    public record FormattedAmount(@JsonXmlField(numberFormat = "#,##0.00") Number amount) {
    }

    public record JsonNumbers(List<Number> amounts, List<java.util.Optional<Number>> wrapped, Number[] array, Map<String, Number> byKey, Amount nested) {
    }

    public record JsonKeys(Map<Long, String> data) {
    }

    public record JsonBinary(Map<Number, ByteBuffer> data) {
    }

    public record Blob(ByteBuffer bytes) {
    }

    public record BinaryCollections(List<ByteBuffer> ordered, Set<ByteBuffer> unique, Set<Blob> nested) {
    }

    @Test
    public void jsonCodecDoesNotSilentlyMergeDifferentWrittenBuffers() {
        final var codec = new CassandraExecutor.StringCodec<>(BinaryCollections.class);
        final var distinct = assertThrows(IllegalArgumentException.class, () -> codec.parse("'{\"unique\":[\"QQ==\",\"Qg==\"]}'"));
        assertTrue(distinct.getMessage().contains("ByteBuffer"));
        assertThrows(IllegalArgumentException.class, () -> codec.parse("'{\"nested\":[{\"bytes\":\"QQ==\"},{\"bytes\":\"Qg==\"}]}'"));

        // The JSON codec leaves the position after the written bytes. Lists can hold two such
        // buffers and an exact repeated set element is a legitimate duplicate.
        final var decoded = codec.parse("'{\"ordered\":[\"QQ==\",\"Qg==\"],\"unique\":[\"QQ==\",\"QQ==\"]}'");
        assertEquals(1, decoded.unique().size());
        assertEquals(1, decoded.unique().iterator().next().position());
        assertEquals(2, decoded.ordered().size());
        final var roundTrip = codec.parse(codec.format(decoded));
        assertEquals(ByteBuffer.wrap(new byte[] { 65 }), roundTrip.ordered().getFirst().duplicate().flip());
        assertEquals(ByteBuffer.wrap(new byte[] { 66 }), roundTrip.ordered().getLast().duplicate().flip());
    }

    public record BinaryWrappers(List<Optional<ByteBuffer>> optional, List<Nullable<ByteBuffer>> nullable, List<Holder<ByteBuffer>> held) {
    }

    @Test
    public void wrappedJsonBuffersRemainReadableInEntitiesAndDatasets() {
        final ColumnDefinitions columns = definitions("optional", "nullable", "held");
        final String array = "[\"AQI=\",\"AwQ=\"]";
        final Row row = row(columns, array, array, array);
        final BinaryWrappers entity = CassandraExecutor.toEntity(row, BinaryWrappers.class);
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 3, 4 });
        assertEquals(List.of(Optional.of(first), Optional.of(second)), entity.optional());
        assertEquals(second, entity.nullable().getLast().orElseNull());
        assertEquals(first, entity.held().getFirst().value());

        final Dataset data = CassandraExecutor.extractData(resultSet(columns, row), BinaryWrappers.class);
        assertEquals(entity.optional(), data.getColumn("optional").getFirst());
        assertEquals(entity.nullable(), data.getColumn("nullable").getFirst());
        assertEquals(entity.held(), data.getColumn("held").getFirst());
    }

    public record BinaryMaps(Map<Integer, String> labels, Map<Integer, ByteBuffer> binary, SequencedMap<Integer, ByteBuffer> ordered,
            SequencedSet<ByteBuffer> distinct, ImmutableBiMap<Integer, ByteBuffer> inverse, SequencedCollection<ByteBuffer> sequence,
            ImmutableCollection<ByteBuffer> immutable) {
    }

    @Test
    public void differentKeysWithTheSameNumericValueCannotOverwriteOneAnother() {
        for (final String name : List.of("labels", "binary", "ordered", "inverse")) {
            final ColumnDefinitions columns = definitions(name);
            for (final Object source : List.of("{\"01\":\"AQI=\",\"1\":\"AwQ=\"}", Map.of("01", "AQI=", "1", "AwQ="))) {
                final Row row = row(columns, source);
                assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row, BinaryMaps.class), name);
                assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.extractData(resultSet(columns, row), BinaryMaps.class), name);
            }
        }
    }

    @Test
    public void binaryMapTargetsPreserveEntryOrderAndReadableBytes() {
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 3, 4 });
        final Map<Integer, ByteBuffer> bytes = new LinkedHashMap<>();
        bytes.put(8, first);
        bytes.put(1, second);
        final ColumnDefinitions columns = definitions("ordered", "inverse");
        for (final Object source : List.of("{\"8\":\"AQI=\",\"1\":\"AwQ=\"}", java.util.Collections.unmodifiableMap(bytes))) {
            final BinaryMaps result = CassandraExecutor.toEntity(row(columns, source, source), BinaryMaps.class);
            assertEquals(List.of(8, 1), List.copyOf(result.ordered().keySet()));
            assertEquals(List.of(first, second), List.copyOf(result.ordered().values()));
            assertEquals(bytes, result.inverse());
        }

        // Noncanonical padding bits can give the same decoded byte for two distinct Base64 strings.
        final ColumnDefinitions inverse = definitions("inverse");
        for (final Object source : List.of("{\"8\":\"QQ==\",\"1\":\"QR==\"}", Map.of("8", "QQ==", "1", "QR=="))) {
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row(inverse, source), BinaryMaps.class));
        }
    }

    @Test
    public void binaryCollectionTargetsPreserveElementOrderAndReadableBytes() {
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 3, 4 });
        final List<ByteBuffer> bytes = List.of(first, second, first);
        final ColumnDefinitions columns = definitions("distinct", "sequence", "immutable");
        for (final Object source : List.of("[\"AQI=\",\"AwQ=\",\"AQI=\"]", bytes)) {
            final BinaryMaps result = CassandraExecutor.toEntity(row(columns, source, source, source), BinaryMaps.class);
            assertEquals(List.of(first, second), List.copyOf(result.distinct()));
            assertEquals(bytes, List.copyOf(result.sequence()));
            assertEquals(bytes, List.copyOf(result.immutable()));
        }
    }

    public record ImmutableBinary(ImmutableList<ByteBuffer> list, ImmutableSet<ByteBuffer> set, ImmutableMap<String, ByteBuffer> map) {
    }

    @Test
    public void immutableJsonBuffersRetainAllValues() {
        final ColumnDefinitions columns = definitions("list", "set", "map");
        final String array = "[\"AQI=\",\"AwQ=\"]";
        final Row row = row(columns, array, array, "{\"x\":\"AQI=\",\"y\":\"AwQ=\"}");
        final ImmutableBinary entity = CassandraExecutor.toEntity(row, ImmutableBinary.class);
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 3, 4 });
        assertEquals(List.of(first, second), entity.list());
        assertEquals(Set.of(first, second), entity.set());
        assertEquals(Map.of("x", first, "y", second), entity.map());
    }

    @Test
    public void jsonNumbersStayExactInColumnsDatasetsAndCodecs() {
        final BigDecimal amount = new BigDecimal("9007199254740993.12345678901234567890");
        final ColumnDefinitions columns = definitions("amounts", "wrapped", "array", "by_key", "nested");
        final String array = "[" + amount + "]";
        final String object = "{\"amount\":" + amount + "}";
        final Row row = row(columns, "  " + array, "[\"" + amount + "\"]", array, object, object);
        final JsonNumbers entity = CassandraExecutor.toEntity(row, JsonNumbers.class);
        assertEquals(List.of(amount), entity.amounts());
        assertEquals(List.of(java.util.Optional.of(amount)), entity.wrapped());
        assertArrayEquals(new Number[] { amount }, entity.array());
        assertEquals(Map.of("amount", amount), entity.byKey());
        assertEquals(new Amount(amount), entity.nested());

        final Dataset data = CassandraExecutor.extractData(resultSet(columns, row), JsonNumbers.class);
        assertEquals(entity.amounts(), data.getColumn("amounts").getFirst());
        assertEquals(entity.wrapped(), data.getColumn("wrapped").getFirst());
        assertArrayEquals(entity.array(), (Number[]) data.getColumn("array").getFirst());
        assertEquals(entity.byKey(), data.getColumn("by_key").getFirst());
        assertEquals(entity.nested(), data.getColumn("nested").getFirst());

        final CassandraExecutor.StringCodec<JsonNumbers> codec = new CassandraExecutor.StringCodec<>(JsonNumbers.class);
        final JsonNumbers decoded = codec.parse(codec.format(entity));
        assertEquals(entity.amounts(), decoded.amounts());
        assertEquals(entity.wrapped(), decoded.wrapped());
        assertArrayEquals(entity.array(), decoded.array());
        assertEquals(entity.byKey(), decoded.byKey());
        assertEquals(entity.nested(), decoded.nested());

        final CassandraExecutor.StringCodec<FormattedAmount> formatted = new CassandraExecutor.StringCodec<>(FormattedAmount.class);
        assertEquals(new FormattedAmount(new BigDecimal("9007199254740993.12")), formatted.deserialize("{\"amount\":\"9,007,199,254,740,993.12\"}"));
    }

    @Test
    public void jsonKeyConversionRejectsCollisionsAndPreservesReadableBinaryValues() {
        final ColumnDefinitions columns = definitions("data");
        final String keys = "{\"1\":\"a\",\"01\":\"b\"}";
        final Row duplicate = row(columns, keys);
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(duplicate, JsonKeys.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.extractData(resultSet(columns, duplicate), JsonKeys.class));
        final CassandraExecutor.StringCodec<JsonKeys> codec = new CassandraExecutor.StringCodec<>(JsonKeys.class);
        assertThrows(IllegalArgumentException.class, () -> codec.deserialize("{\"data\":" + keys + "}"));

        final BigDecimal key = new BigDecimal("9007199254740993.12345678901234567890");
        final Row binary = row(columns, "{\"" + key + "\":\"AQI=\"}");
        final Map<Number, ByteBuffer> expected = Map.of(key, ByteBuffer.wrap(new byte[] { 1, 2 }));
        assertEquals(expected, CassandraExecutor.toEntity(binary, JsonBinary.class).data());
        assertEquals(expected, CassandraExecutor.extractData(resultSet(columns, binary), JsonBinary.class).getColumn("data").getFirst());
    }

    @Test
    public void storedNumberSpellingsRoundTripThroughTextAndJson() {
        final var scalar = new CassandraExecutor.StringCodec<>(Number.class);
        final var bean = new CassandraExecutor.StringCodec<>(Amount.class);
        final ColumnDefinitions columns = definitions("amount");
        try (Fixture fixture = Fixture.single(DataTypes.TEXT)) {
            for (final Number value : List.<Number> of(Fraction.of(2, 3), Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
                final String text = (String) fixture.bind(SINGLE_POSITIONAL, value)[0];
                assertEquals(value.toString(), text);
                assertEquals(new Amount(value), CassandraExecutor.toEntity(row(columns, text), Amount.class));
                assertEquals(value, scalar.parse(scalar.format(value)));
                assertEquals(new Amount(value), bean.parse(bean.format(new Amount(value))));
            }
        }
    }

    @Test
    public void numericMapKeysRetainDistinctStoredScalesAlongsideBuffers() {
        final String text = "{\"1.00\":\"QQ==\",\"1.000\":\"Qg==\"}";
        final ColumnDefinitions columns = definitions("data");
        final var nativeMap = CassandraExecutor.toEntity(row(columns, text), JsonBinary.class).data();
        final var json = new CassandraExecutor.StringCodec<>(JsonBinary.class);
        final var writtenMap = json.deserialize("{\"data\":" + text + "}").data();
        assertEquals(Map.of(new BigDecimal("1.00"), ByteBuffer.wrap(new byte[] { 65 }), new BigDecimal("1.000"), ByteBuffer.wrap(new byte[] { 66 })),
                nativeMap);
        assertEquals(nativeMap.keySet(), writtenMap.keySet());
        writtenMap.forEach((key, buffer) -> assertEquals(nativeMap.get(key), buffer.duplicate().flip()));
    }

    @Test
    public void scalarNumberCodecPreservesSignificantDigitsOnTheWireAndInLiterals() {
        final BigDecimal amount = new BigDecimal("9007199254740993.12345678901234567890");
        final CassandraExecutor.StringCodec<Number> codec = new CassandraExecutor.StringCodec<>(Number.class);
        final var protocol = com.datastax.oss.driver.api.core.ProtocolVersion.DEFAULT;
        assertEquals(amount, codec.decode(codec.encode(amount, protocol), protocol));
        assertEquals(amount, codec.parse(codec.format(amount)));
        assertEquals(42, codec.parse(codec.format(42)));
        assertEquals(0.5d, codec.parse(codec.format(0.5d)));
        assertNull(codec.parse("NULL"));
    }

    @Test
    public void jsonCodecRoundTripsWrittenBufferBytesAndDecimalKeys() {
        final BigDecimal key = new BigDecimal("9007199254740993.12345678901234567890");
        final ByteBuffer written = ByteBuffer.allocate(8).put(new byte[] { 1, 2 });
        final CassandraExecutor.StringCodec<JsonBinary> codec = new CassandraExecutor.StringCodec<>(JsonBinary.class);
        final JsonBinary decoded = codec.parse(codec.format(new JsonBinary(Map.of(key, written))));
        assertEquals(2, written.position());
        final ByteBuffer buffer = decoded.data().get(key);
        assertEquals(2, buffer.position());
        assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), buffer.flip());
    }

    @Test
    public void aJsonArrayColumnInAnArrayRowContainsReadableBuffers() {
        final ColumnDefinitions columns = definitions("blobs");
        final Row row = row(columns, "[\"AQI=\",\"AwQ=\"]");
        final ByteBuffer[][] decoded = CassandraExecutor.toList(resultSet(columns, row), ByteBuffer[][].class).getFirst();
        assertArrayEquals(new ByteBuffer[] { ByteBuffer.wrap(new byte[] { 1, 2 }), ByteBuffer.wrap(new byte[] { 3, 4 }) }, decoded[0]);
    }

    public static class FixedNumbers extends ArrayList<Number> {
        private static final long serialVersionUID = 1L;
    }

    public static class FixedLabels extends LinkedHashMap<Long, String> {
        private static final long serialVersionUID = 1L;
    }

    public static class Flipped<V, K> extends LinkedHashMap<K, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class FixedBuffers extends ArrayList<ByteBuffer> {
        private static final long serialVersionUID = 1L;
    }

    public static class FixedDoubles extends ArrayList<Double> {
        private static final long serialVersionUID = 1L;
    }

    public static class RecursiveValues extends ArrayList<RecursiveValues> {
        private static final long serialVersionUID = 1L;
    }

    public record InheritedTypes(FixedNumbers amounts, FixedLabels labels, Flipped<String, Long> flipped, FixedBuffers buffers, FixedDoubles vector) {
    }

    public record Tree(RecursiveValues children) {
    }

    @Test
    public void inheritedTypesAreResolvedForJsonColumns() {
        final BigDecimal number = new BigDecimal("9007199254740993.12345678901234567890");
        final ColumnDefinitions columns = definitions("amounts", "labels", "flipped", "buffers");
        final Row row = row(columns, "[" + number + "]", "{\"7\":\"seven\"}", "{\"8\":\"eight\"}", "[\"AQI=\",\"AwQ=\"]");
        final InheritedTypes entity = CassandraExecutor.toEntity(row, InheritedTypes.class);
        assertEquals(List.of(number), entity.amounts());
        assertEquals(Map.of(7L, "seven"), entity.labels());
        assertEquals(Map.of(8L, "eight"), entity.flipped());
        assertEquals(List.of(ByteBuffer.wrap(new byte[] { 1, 2 }), ByteBuffer.wrap(new byte[] { 3, 4 })), entity.buffers());
        final Dataset data = CassandraExecutor.extractData(resultSet(columns, row), InheritedTypes.class);
        assertEquals(entity.amounts(), data.getColumn("amounts").getFirst());
        assertEquals(entity.labels(), data.getColumn("labels").getFirst());
        assertEquals(entity.flipped(), data.getColumn("flipped").getFirst());
        assertEquals(entity.buffers(), data.getColumn("buffers").getFirst());
    }

    @Test
    public void nativeMapsAndVectorsUseInheritedTypesWithoutMutatingTheDriverValues() {
        final ColumnDefinitions columns = definitions("labels", "flipped", "vector");
        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 0, 1, 2 }).position(1).asReadOnlyBuffer();
        final Map<String, ByteBuffer> source = Map.of("7", bytes);
        final Row row = row(columns, source, source, CqlVector.newInstance(List.of(1.25f, 2.5f)));
        final InheritedTypes entity = CassandraExecutor.toEntity(row, InheritedTypes.class);
        assertEquals(Map.of(7L, "AQI="), entity.labels());
        assertEquals(entity.labels(), entity.flipped());
        assertEquals(List.of(1.25d, 2.5d), entity.vector());
        final Dataset data = CassandraExecutor.extractData(resultSet(columns, row), InheritedTypes.class);
        assertEquals(entity.labels(), data.getColumn("labels").getFirst());
        assertEquals(entity.flipped(), data.getColumn("flipped").getFirst());
        assertEquals(entity.vector(), data.getColumn("vector").getFirst());
        assertEquals(1, bytes.position());

        final Row alreadyTyped = row(definitions("flipped"), Map.of(1L, "one"));
        assertEquals(Map.of(1L, "one"), CassandraExecutor.toEntity(alreadyTyped, InheritedTypes.class).flipped());
    }

    @Test
    public void aSingleNativeColumnCanBeDecodedAsAConcreteContainer() {
        final ColumnDefinitions columns = definitions("labels");
        final Row row = row(columns, Map.of("7", ByteBuffer.wrap(new byte[] { 1, 2 })));
        assertEquals(Map.of(7L, "AQI="), CassandraExecutor.toList(resultSet(columns, row), FixedLabels[].class).getFirst()[0]);
    }

    @Test
    public void inheritedMapKeysRejectCollisionsForNativeAndJsonColumns() {
        final ColumnDefinitions columns = definitions("labels");
        for (final Object value : List.of(Map.of("1", "a", "01", "b"), "{\"1\":\"a\",\"01\":\"b\"}")) {
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row(columns, value), InheritedTypes.class));
        }
    }

    public record NestedBinary(Flipped<Flipped<ByteBuffer, Long>, Long> data) {
    }

    @Test
    public void aRepeatedGenericMapClassCanContainNestedBinaryValues() {
        final ColumnDefinitions columns = definitions("data");
        final Row row = row(columns, "{\"7\":{\"8\":\"AQI=\"}}");
        final NestedBinary result = CassandraExecutor.toEntity(row, NestedBinary.class);
        assertEquals(Map.of(7L, Map.of(8L, ByteBuffer.wrap(new byte[] { 1, 2 }))), result.data());
    }

    @Test
    public void recursiveCollectionsRequireAnActualNestedValue() {
        final ColumnDefinitions columns = definitions("children");
        for (final Object nested : List.of(List.of(List.of()), "[[]]")) {
            final Tree tree = CassandraExecutor.toEntity(row(columns, nested), Tree.class);
            assertInstanceOf(RecursiveValues.class, ((List<?>) tree.children()).getFirst());
        }
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(row(columns, 7), Tree.class));
    }

    public record NumberProjection(Number amount, java.util.Optional<Number> maybe, Holder<Number> held, Optional<Number> optional) {
    }

    @Test
    public void decimalTextRoundTripsThroughNumberAndWrappedNumber() {
        final BigDecimal amount = new BigDecimal("12345678901234567890.12345678901234567890");
        final String text;
        try (Fixture fixture = Fixture.single(DataTypes.TEXT)) {
            text = (String) fixture.bind(SINGLE_POSITIONAL, amount)[0];
            assertEquals(amount.toString(), text);
            assertEquals(text, fixture.bind(SINGLE_POSITIONAL, Holder.of(java.util.Optional.of(amount)))[0]);
        }

        final ColumnDefinitions single = definitions("amount");
        final Row scalar = row(single, text);
        assertEquals(amount, CassandraExecutor.toList(resultSet(single, scalar), Number.class).getFirst());

        final ColumnDefinitions columns = definitions("amount", "maybe", "held", "optional");
        final Row row = row(columns, text, text, text, text);
        final NumberProjection entity = CassandraExecutor.toEntity(row, NumberProjection.class);
        assertEquals(amount, entity.amount());
        assertEquals(amount, entity.maybe().orElseThrow());
        assertEquals(amount, entity.held().value());
        assertEquals(amount, entity.optional().get());

        final Dataset data = CassandraExecutor.extractData(resultSet(columns, row), NumberProjection.class);
        assertEquals(entity.amount(), data.getColumn("amount").getFirst());
        assertEquals(entity.maybe(), data.getColumn("maybe").getFirst());
        assertEquals(entity.optional(), data.getColumn("optional").getFirst());
    }

    @Test
    public void nestedWrappersUseTheInnerCodecForParametersAndUdtFields() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("nested-wrapper");
        final List<String> encoded = new ArrayList<>();
        registry.register(mappedCodec(TypeCodecs.TEXT, Holder.class, holder -> {
            final String text = "custom:" + holder.value();
            encoded.add(text);
            return text;
        }, Holder::of));
        final Holder<String> inner = Holder.of("x");
        final Object wrapped = java.util.Optional.of(inner);
        final var point = mock(com.datastax.oss.driver.api.core.detach.AttachmentPoint.class);
        when(point.getProtocolVersion()).thenReturn(com.datastax.oss.driver.api.core.ProtocolVersion.V4);
        when(point.getCodecRegistry()).thenReturn(registry);
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("item"))
                .withField(CqlIdentifier.fromInternal("label"), DataTypes.TEXT)
                .withAttachmentPoint(point)
                .build();

        try (Fixture fixture = new Fixture(registry, true, new String[] { "c", "item" }, DataTypes.TEXT, udt)) {
            final Object[] bound = fixture.bind("INSERT INTO t(c,item) VALUES (?,?)", wrapped, Map.of("label", wrapped));
            assertSame(inner, bound[0]);
            assertEquals("custom:x", ((UdtValue) bound[1]).getString(0));
            assertEquals(List.of("custom:x", "custom:x"), encoded);
        }
    }

    @Test
    public void nativeInetAndDurationSurviveWrappedParameterBinding() {
        final InetAddress host = InetAddress.getLoopbackAddress();
        final var duration = com.datastax.oss.driver.api.core.data.CqlDuration.from("1h30m");
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, true, new String[] { "host", "d" }, DataTypes.INET, DataTypes.DURATION)) {
            final Object[] bound = fixture.bind("INSERT INTO t(host,d) VALUES (?,?)", Holder.of(host), java.util.Optional.of(duration));
            assertSame(host, bound[0]);
            assertSame(duration, bound[1]);
        }
    }

    @Test
    public void wrappedParametersRejectCyclesAndPreservePrimitiveOptionals() {
        final Holder<Object> cycle = new Holder<>();
        cycle.setValue(java.util.Optional.of(cycle));

        try (Fixture fixture = Fixture.of(DataTypes.INT)) {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, cycle, 1));
            assertTrue(ex.getMessage().contains("Cyclic"));
            assertTrue(fixture.binds.isEmpty());

            assertEquals(7, fixture.bind(POSITIONAL, Holder.of(Optional.of(java.util.OptionalInt.of(7))), 1)[0]);
            assertNull(fixture.bind(POSITIONAL, Holder.of(Optional.empty()), 1)[0]);
        }
    }

    @Test
    public void nestedUdtFieldsRejectCyclesAndAcceptWrappedValues() {
        final Holder<Object> cycle = new Holder<>();
        cycle.setValue(cycle);
        try (Fixture fixture = Fixture.of(ADDR)) {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, Map.of("zip", cycle), 1));
            assertTrue(ex.getMessage().contains("Cyclic") && ex.getMessage().contains("zip"), ex.getMessage());

            assertEquals(addr("Main", 9), fixture.bind(POSITIONAL, Map.of("street", "Main", "zip", Holder.of(Optional.of(9))), 1)[0]);
        }
    }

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
            // The same list inside a one-element positional parameter bundle must have all of its elements converted.
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, List.of(List.of(addr("x", 5), fieldMap("y", 6))))[0]);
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

    @Test
    public void mapKeysThatDecodeToTheSameBytesCannotSilentlyDiscardAnEntry() {
        // The base64 encodings differ in unused padding bits and both yield the byte 65.
        final Map<String, String> keys = Map.of("QQ==", "first", "QR==", "second");
        final IllegalArgumentException fromMap = assertThrows(IllegalArgumentException.class, () -> read(keys, "mbb"));
        final IllegalArgumentException fromText = assertThrows(IllegalArgumentException.class,
                () -> read("{\"QQ==\": \"first\", \"QR==\": \"second\"}", "mbb"));
        assertTrue(fromMap.getMessage().contains("distinct keys"));
        assertTrue(fromText.getMessage().contains("distinct keys"));
        assertEquals(2, keys.size());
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
