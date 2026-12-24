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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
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
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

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
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.TupleType;
import com.datastax.driver.core.TupleValue;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.u.Optional;

/**
 * Regression tests of the 2026-12-14 fixes in the driver 3 {@link CassandraExecutor}: a UDT or tuple value read as a single
 * value or a typed array row of a map or bean class; a map read into a collection or array of text; a failure below the column's
 * UDT named by the field's path; a {@code Set} of field maps or times for a {@code list}, and map keys written as one value; and
 * the decision that a UDT's field map or a time of day has no codec, taken without the registry's lookup.
 */
public class CassandraV3Fix20261214Test {

    @Test
    public void mixedTimeValuesAreConvertedInUdtFieldsAndColumns() {
        final List<Object> input = List.of(123L, LocalTime.of(1, 2, 3));
        final List<Long> expected = List.of(123L, NANOS);

        try (Fixture fixture = Fixture.of(WRAP)) {
            assertEquals(expected, ((UDTValue) fixture.bind(mapOf("lt", input), 1)).getList("lt", Long.class));
        }

        try (Fixture fixture = Fixture.of(DataType.list(DataType.time()))) {
            assertEquals(expected, fixture.bind(input, 1));
            assertEquals(List.of(NANOS), fixture.bind(List.of(LocalTime.of(1, 2, 3)), 1));
        }
    }

    private static final CodecRegistry REGISTRY = new CodecRegistry();
    private static final UserType ADDR = userType(REGISTRY, "addr", "street", DataType.text(), "zip", DataType.cint());
    private static final UserType OUTER = userType(REGISTRY, "outer", "name", DataType.text(), "inn", ADDR, "items", DataType.list(ADDR, true));
    private static final UserType TOP = userType(REGISTRY, "top", "x", OUTER);
    private static final UserType BB = userType(REGISTRY, "bb", "b", DataType.blob());
    private static final UserType WRAP = userType(REGISTRY, "wrap", "w", BB, "keys", DataType.map(ADDR, DataType.cint(), true), "lt",
            DataType.list(DataType.time()));
    private static final UserType REC = userType(REGISTRY, "rec", "street", DataType.text(), "zip", DataType.cint(), "b", DataType.blob(), "ts",
            DataType.timestamp(), "tm", DataType.time(), "lb", DataType.list(DataType.blob()), "mts", DataType.map(DataType.text(), DataType.timestamp()));

    private static final byte[] AB = { 0x41, 0x42 };
    private static final Date DATE = new Date(1577934245678L); // 2020-01-02T03:04:05.678Z
    private static final long NANOS = LocalTime.of(1, 2, 3).toNanoOfDay();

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

        static Fixture of(final DataType type) {
            return new Fixture(REGISTRY, new String[] { "c", "id" }, type, DataType.cint());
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

    // ---- a UDT or tuple read as a single value or into a typed array row ---------------------------------------------------

    public static class Rec {
        private String street;
        private int zip;
        private String b;
        private LocalDateTime ts;
        private LocalTime tm;
        private List<String> lb;
        private Map<String, String> mts;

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

        public LocalTime getTm() {
            return tm;
        }

        public void setTm(final LocalTime tm) {
            this.tm = tm;
        }

        public List<String> getLb() {
            return lb;
        }

        public void setLb(final List<String> lb) {
            this.lb = lb;
        }

        public Map<String, String> getMts() {
            return mts;
        }

        public void setMts(final Map<String, String> mts) {
            this.mts = mts;
        }
    }

    private static UDTValue rec() {
        return REC.newValue()
                .setString("street", "s1")
                .setInt("zip", 7)
                .setBytes("b", ByteBuffer.wrap(AB))
                .setTimestamp("ts", DATE)
                .setTime("tm", NANOS)
                .setList("lb", List.of(ByteBuffer.wrap(AB)), ByteBuffer.class)
                .setMap("mts", Map.of("k", DATE), String.class, Date.class);
    }

    private static void assertRecMap(final Map<?, ?> map) {
        assertEquals(List.of("street", "zip", "b", "ts", "tm", "lb", "mts"), new ArrayList<>(map.keySet()));
        assertEquals("s1", map.get("street"));
        assertEquals(7, map.get("zip"));
        assertEquals(ByteBuffer.wrap(AB), map.get("b"));
        assertEquals(DATE, map.get("ts"));
        assertEquals(LocalTime.of(1, 2, 3), map.get("tm"));
        assertEquals(List.of(ByteBuffer.wrap(AB)), map.get("lb"));
        assertEquals(Map.of("k", DATE), map.get("mts"));
    }

    /**
     * A UDT read as the single value of a map or bean class ({@code queryForSingleValue(Map.class)}, {@code Rec.class}) or into
     * a typed {@code Map[]} or {@code Rec[]} row is the UDT's field map or the bean, as a property of that class holds it; it was
     * converted from its CQL text: a blob became a number ({@code 0x4142} as 16706), a timestamp its epoch milliseconds and a time
     * its nanosecond text, silently. A tuple is rejected for a map, as for a property; it failed with an unrelated
     * {@code ParsingException}.
     */
    @Test
    @SuppressWarnings("rawtypes")
    public void testAUdtOrTupleReadAsASingleValueOfAMapOrBeanClass() {
        final ColumnDefinitions one = definitions(REC, "c");

        try (Fixture fixture = Fixture.of(DataType.cint())) {
            for (final Class<? extends Map> mapClass : List.of(Map.class, LinkedHashMap.class)) {
                final Map<?, ?> map = fixture.executor.readFirstColumn(row(one, rec()), mapClass);
                assertInstanceOf(mapClass, map);
                assertRecMap(map);
            }

            final Rec bean = fixture.executor.readFirstColumn(row(one, rec()), Rec.class);
            assertEquals("s1", bean.getStreet());
            assertEquals(7, bean.getZip());
            assertEquals("QUI=", bean.getB());
            assertEquals(LocalDateTime.ofInstant(DATE.toInstant(), ZoneId.systemDefault()), bean.getTs());
            assertEquals(LocalTime.of(1, 2, 3), bean.getTm());
            assertEquals(List.of("QUI="), bean.getLb());
            assertEquals(Map.of("k", "2020-01-02T03:04:05.678Z"), bean.getMts());

            // Text keeps the CQL text.
            assertEquals(rec().toString(), fixture.executor.readFirstColumn(row(one, rec()), String.class));

            final TupleValue tuple = TupleType.of(ProtocolVersion.V4, REGISTRY, DataType.cint(), DataType.text()).newValue(5, "x");
            final ParsingException e = assertThrows(ParsingException.class, () -> fixture.executor.readFirstColumn(row(one, tuple), Map.class));
            assertTrue(e.getMessage().contains("a tuple has no field names"), e.getMessage());
        }

        assertRecMap(CassandraExecutor.toList(resultSet(one, row(one, rec())), Map[].class).get(0)[0]);
        assertEquals("QUI=", CassandraExecutor.toList(resultSet(one, row(one, rec())), Rec[].class).get(0)[0].getB());
    }

    // ---- a map read into a collection or array of text ------------------------------------------------------------------

    public static class Texts {
        private String s;
        private List<String> ls;
        private Set<String> ss;
        private String[] sa;
        private Optional<List<String>> ols;
        private Map<String, List<String>> uml;
        private Map<String, String> ums;
        private List<Map<String, String>> lm;
        private Map<String, Map<String, String>> fields;

        public Map<String, Map<String, String>> getFields() {
            return fields;
        }

        public void setFields(final Map<String, Map<String, String>> fields) {
            this.fields = fields;
        }

        public List<Map<String, String>> getLm() {
            return lm;
        }

        public void setLm(final List<Map<String, String>> lm) {
            this.lm = lm;
        }

        public String getS() {
            return s;
        }

        public void setS(final String s) {
            this.s = s;
        }

        public List<String> getLs() {
            return ls;
        }

        public void setLs(final List<String> ls) {
            this.ls = ls;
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
    }

    @Test
    void timeKeysAndValuesInUdtMapsUseLocalTimeTextInsteadOfNanosecondCounts() {
        final UserType schedule = userType(REGISTRY, "schedule", "starts", DataType.map(DataType.time(), DataType.text()), "ends",
                DataType.map(DataType.text(), DataType.time()), "empty", DataType.map(DataType.text(), DataType.time()));
        final UDTValue row = schedule.newValue()
                .setMap("starts", Map.of(NANOS, "open"), Long.class, String.class)
                .setMap("ends", Map.of("close", NANOS + 1), String.class, Long.class)
                .setMap("empty", Map.of(), String.class, Long.class);

        assertEquals(Map.of("starts", Map.of("01:02:03", "open"), "ends", Map.of("close", "01:02:03.000000001"), "empty", Map.of()),
                read(schedule, row, "fields"));
    }

    // The property name read from one column of CQL type cqlType holding value, by toEntity and by extractData, which must agree.
    private static Object read(final DataType cqlType, final Object value, final String name) {
        final ColumnDefinitions definitions = definitions(cqlType, name);
        final Object fromEntity = ParserUtil.getBeanInfo(Texts.class).getPropValue(CassandraExecutor.toEntity(row(definitions, value), Texts.class), name);
        final Dataset dataset = CassandraExecutor.extractData(resultSet(definitions, row(definitions, value)), Texts.class);
        final Object fromDataset = dataset.getColumn(name).get(0);

        assertEquals(fromEntity instanceof final Object[] array ? Arrays.asList(array) : fromEntity,
                fromDataset instanceof final Object[] array ? Arrays.asList(array) : fromDataset, "toEntity and extractData differ for " + name);

        return fromEntity;
    }

    /**
     * A {@code map} read into a {@code List<String>}, {@code Set<String>}, {@code String[]} or an {@code Optional} of a list of
     * text is that container of one element, the map's text as a {@code String} target holds it (a blob value's base64 text, a
     * time's text, a timestamp's ISO text, a date's and an inet's text, a UDT value's CQL literal); it held the map's JSON text
     * without those rules (a blob as the base64 of the frame bytes, a time as its nanoseconds, a timestamp as epoch milliseconds)
     * or failed the row (a date, an inet, a UDT). So does a map field of a UDT read into a {@code Map<String, List<String>>}.
     */
    @Test
    public void testAMapReadIntoACollectionOfTextIsTheOneElementOfItsText() throws Exception {
        final List<Object[]> maps = List.of(new Object[] { DataType.map(DataType.text(), DataType.blob()), Map.of("k", ByteBuffer.wrap(AB)) },
                new Object[] { DataType.map(DataType.text(), DataType.time()), Map.of("k", NANOS) },
                new Object[] { DataType.map(DataType.text(), DataType.timestamp()), Map.of("k", DATE) },
                new Object[] { DataType.map(DataType.text(), DataType.date()), Map.of("k", LocalDate.fromYearMonthDay(2020, 1, 2)) },
                new Object[] { DataType.map(DataType.text(), DataType.inet()), Map.of("k", InetAddress.getByName("127.0.0.1")) },
                new Object[] { DataType.map(DataType.text(), ADDR), Map.of("k", ADDR.newValue().setString("street", "s").setInt("zip", 1)) });

        assertEquals("{\"k\": \"QUI=\"}", read((DataType) maps.get(0)[0], maps.get(0)[1], "s"));
        assertEquals("{\"k\": \"01:02:03\"}", read((DataType) maps.get(1)[0], maps.get(1)[1], "s"));
        assertEquals("{\"k\": \"2020-01-02T03:04:05.678Z\"}", read((DataType) maps.get(2)[0], maps.get(2)[1], "s"));

        for (final Object[] typeAndMap : maps) {
            final DataType type = (DataType) typeAndMap[0];
            final String text = (String) read(type, typeAndMap[1], "s");

            assertEquals(List.of(text), read(type, typeAndMap[1], "ls"), text);
            assertEquals(Set.of(text), read(type, typeAndMap[1], "ss"), text);
            assertArrayEquals(new String[] { text }, (String[]) read(type, typeAndMap[1], "sa"), text);
            assertEquals(Optional.of(List.of(text)), read(type, typeAndMap[1], "ols"), text);
        }

        // A map field of a UDT read into a field map of lists of text, and of text.
        final UserType holder = userType(REGISTRY, "mh", "mt", DataType.map(DataType.text(), DataType.time()), "mts",
                DataType.map(DataType.text(), DataType.timestamp()), "mb", DataType.map(DataType.text(), DataType.blob()));
        final UDTValue udt = holder.newValue()
                .setMap("mt", Map.of("k", NANOS), String.class, Long.class)
                .setMap("mts", Map.of("k", DATE), String.class, Date.class)
                .setMap("mb", Map.of("k", ByteBuffer.wrap(AB)), String.class, ByteBuffer.class);
        final Map<?, ?> uml = (Map<?, ?>) read(holder, udt, "uml");
        final Map<?, ?> ums = (Map<?, ?>) read(holder, udt, "ums");

        for (final String field : List.of("mt", "mts", "mb")) {
            assertEquals(List.of(ums.get(field)), uml.get(field), field);
        }

        assertEquals("{\"k\": \"01:02:03\"}", ums.get("mt"));
        assertEquals("{\"k\": \"QUI=\"}", ums.get("mb"));

        // A single-value String[] row class.
        final ColumnDefinitions one = definitions((DataType) maps.get(2)[0], "c");

        try (Fixture fixture = Fixture.of(DataType.cint())) {
            assertArrayEquals(new String[] { "{\"k\": \"2020-01-02T03:04:05.678Z\"}" },
                    fixture.executor.readFirstColumn(row(one, maps.get(2)[1]), String[].class));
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
     * the parameter ({@code inn.zip}, {@code x.inn.street}, a list element's {@code inn.zip}); it named the outermost field only.
     * Text that is not base64 for a nested blob field names the path and the parameter too; it named neither.
     */
    @Test
    public void testAFailureBelowTheColumnUdtNamesTheFieldPathAndTheParameter() {
        try (Fixture fixture = Fixture.of(OUTER)) {
            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(mapOf("name", "n", "inn", mapOf("zip", 5L)), 1));
            assertNames(e, "inn.zip");
            assertEquals(DataType.cint(), e.getCqlType());

            assertNames(assertThrows(CodecNotFoundException.class, () -> fixture.bind(mapOf("items", List.of(mapOf("zip", 5L))), 1)), "items.zip");
            // The column UDT's own field keeps its name.
            assertNames(assertThrows(CodecNotFoundException.class, () -> fixture.bind(mapOf("name", 5), 1)), "name");
        }

        try (Fixture fixture = Fixture.of(TOP)) {
            assertNames(assertThrows(CodecNotFoundException.class, () -> fixture.bind(mapOf("x", mapOf("inn", mapOf("street", 5))), 1)), "x.inn.street");
        }

        try (Fixture fixture = Fixture.of(DataType.list(OUTER, true))) {
            assertNames(assertThrows(CodecNotFoundException.class, () -> fixture.bind(List.of(mapOf("inn", mapOf("zip", 5L))), 1)), "inn.zip");
        }

        try (Fixture fixture = Fixture.of(WRAP)) {
            final IllegalArgumentException base64 = assertThrows(IllegalArgumentException.class, () -> fixture.bind(mapOf("w", mapOf("b", "!!")), 1));
            assertNames(base64, "w.b");
            assertTrue(base64.getMessage().contains("not valid base64"), base64.getMessage());
        }

        // A UDTCodec reports a rejected field value by its path too.
        @SuppressWarnings({ "rawtypes", "unchecked" })
        final UDTCodec<Map> codec = UDTCodec.create(WRAP, Map.class);
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> codec.serialize(mapOf("w", mapOf("b", "!!")), ProtocolVersion.V4));
        assertTrue(e.getMessage().contains("UDT field 'w.b'"), e.getMessage());
    }

    // ---- a Set for a list; map keys written as one value ------------------------------------------------------------------

    // Two field maps that write the same UDT: they differ only in an entry that names no field.
    private static Set<Object> twoMapsWritingOneUdt() {
        final Set<Object> set = new LinkedHashSet<>();
        set.add(mapOf("street", "s", "note", 1));
        set.add(mapOf("street", "s", "note", 2));
        return set;
    }

    /**
     * A {@code Set} of field maps bound to a {@code list} column, or for a {@code list} field of a UDT (through the column or a
     * {@code UDTCodec<Map>}), and a {@code Set} of a {@code LocalTime} and a {@code LocalDateTime} of the same time for a
     * {@code list<time>} field, are written as lists of as many values; equal values were merged and the list lost an element. A
     * {@code set} column merges them (set semantics). Two map keys written as the same UDT are rejected, naming the parameter;
     * one entry was silently lost.
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testASetForAListKeepsEveryElementAndCollidingMapKeysAreRejected() {
        final UDTValue one = ADDR.newValue().setString("street", "s");

        try (Fixture fixture = Fixture.of(DataType.list(ADDR, true))) {
            assertEquals(List.of(one, one), fixture.bind(twoMapsWritingOneUdt(), 1));
            assertEquals(List.of(one, one), fixture.bind(java.util.Optional.of(twoMapsWritingOneUdt()), 1));
        }

        try (Fixture fixture = Fixture.of(DataType.set(ADDR, true))) {
            assertEquals(Set.of(one), fixture.bind(twoMapsWritingOneUdt(), 1));
        }

        try (Fixture fixture = Fixture.of(OUTER)) {
            assertEquals(List.of(one, one), ((UDTValue) fixture.bind(mapOf("items", twoMapsWritingOneUdt()), 1)).getList("items", UDTValue.class));
        }

        final Set<Object> times = new LinkedHashSet<>();
        times.add(LocalTime.of(1, 0));
        times.add(LocalDateTime.of(2020, 1, 1, 1, 0));

        try (Fixture fixture = Fixture.of(WRAP)) {
            assertEquals(List.of(3_600_000_000_000L, 3_600_000_000_000L), ((UDTValue) fixture.bind(mapOf("lt", times), 1)).getList("lt", Long.class));
        }

        final UDTCodec<Map> codec = UDTCodec.create(WRAP, Map.class);
        final Map decoded = codec.deserialize(codec.serialize(mapOf("lt", times), ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals(List.of(LocalTime.of(1, 0), LocalTime.of(1, 0)), decoded.get("lt"));

        final UDTCodec<Map> outerCodec = UDTCodec.create(OUTER, Map.class);
        final Map decodedOuter = outerCodec.deserialize(outerCodec.serialize(mapOf("items", twoMapsWritingOneUdt()), ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals(2, ((List<?>) decodedOuter.get("items")).size());

        final Map<Object, Object> keys = new LinkedHashMap<>();
        keys.put(mapOf("street", "s", "x", 1), 1);
        keys.put(mapOf("street", "s", "x", 2), 2);

        try (Fixture fixture = Fixture.of(DataType.map(ADDR, DataType.cint(), true))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(keys, 1));
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("both written as the key"), e.getMessage());

            final Map<Object, Object> distinct = new LinkedHashMap<>();
            distinct.put(mapOf("street", "s"), 1);
            distinct.put(mapOf("street", "t"), 2);
            assertEquals(Map.of(one, 1, ADDR.newValue().setString("street", "t"), 2), fixture.bind(distinct, 1));
        }

        try (Fixture fixture = Fixture.of(WRAP)) {
            assertNames(assertThrows(IllegalArgumentException.class, () -> fixture.bind(mapOf("keys", keys), 1)), "keys");
        }
    }

    // ---- no registry lookup for a field map or time of day no codec is registered for -----------------------------------

    private static boolean hasNoCodec(final CodecRegistry registry, final DataType type, final Object value) throws Exception {
        final Method method = CassandraExecutor.class.getDeclaredMethod("hasNoCodec", CodecRegistry.class, DataType.class, Object.class);
        method.setAccessible(true);

        try {
            return (Boolean) method.invoke(null, registry, type, value);
        } catch (final InvocationTargetException e) {
            throw (Exception) e.getCause();
        }
    }

    // A codec of LocalTime for the time type that writes the time one second later (so a test sees which writer was used).
    private static final class LateTimeCodec extends TypeCodec<LocalTime> {
        LateTimeCodec() {
            super(DataType.time(), LocalTime.class);
        }

        @Override
        public ByteBuffer serialize(final LocalTime value, final ProtocolVersion protocolVersion) {
            return value == null ? null : TypeCodec.time().serialize(value.plusSeconds(1).toNanoOfDay(), protocolVersion);
        }

        @Override
        public LocalTime deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
            final Long nanos = TypeCodec.time().deserialize(bytes, protocolVersion);
            return nanos == null ? null : LocalTime.ofNanoOfDay(nanos);
        }

        @Override
        public LocalTime parse(final String value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String format(final LocalTime value) {
            return String.valueOf(value);
        }
    }

    /**
     * Whether a UDT's field map, a value of another class than a scalar type's own, or a collection of them has no codec is decided without
     * the registry's lookup (which built and threw a {@code CodecNotFoundException} for every such value), exactly as the lookup
     * decides it: a codec registered for the type and the value leaves the decision to the registry (and is used), and only these
     * values are decided so (a {@code Long} time, a driver {@code UDTValue}, an empty collection, a tuple type).
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testAFieldMapOrTimeWithoutARegisteredCodecIsDecidedWithoutTheRegistryLookup() throws Exception {
        final Map<String, Object> map = mapOf("street", "s");

        assertTrue(hasNoCodec(REGISTRY, ADDR, map));
        assertTrue(hasNoCodec(REGISTRY, DataType.time(), LocalTime.of(1, 0)));
        assertTrue(hasNoCodec(REGISTRY, DataType.list(ADDR, true), List.of(map)));
        assertTrue(hasNoCodec(REGISTRY, DataType.list(DataType.time()), List.of(LocalTime.of(1, 0))));
        assertTrue(hasNoCodec(REGISTRY, DataType.list(ADDR, true), new LinkedHashSet<>(List.of(ADDR.newValue()))));

        // A scalar type's own codec accepts only its native class, so a value of any other class is a miss too.
        assertTrue(hasNoCodec(REGISTRY, DataType.text(), map));
        assertTrue(hasNoCodec(REGISTRY, DataType.bigint(), 5));

        assertFalse(hasNoCodec(REGISTRY, DataType.time(), 5L));
        assertFalse(hasNoCodec(REGISTRY, ADDR, ADDR.newValue()));
        assertFalse(hasNoCodec(REGISTRY, DataType.list(ADDR, true), List.of()));
        assertFalse(hasNoCodec(REGISTRY, DataType.list(ADDR, true), List.of(ADDR.newValue(), map)));
        assertFalse(hasNoCodec(REGISTRY, DataType.list(DataType.time()), List.of(5L)));
        assertFalse(hasNoCodec(REGISTRY, DataType.text(), "s"));
        assertFalse(hasNoCodec(REGISTRY, CassandraBindingTestSupport.INT_TEXT, map));
        assertFalse(hasNoCodec(null, ADDR, map));

        // A codec registered for the time type and LocalTime is found, as by the registry's lookup, and writes the field.
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new LateTimeCodec());
        assertFalse(hasNoCodec(registry, DataType.time(), LocalTime.of(1, 0)));
        assertFalse(hasNoCodec(registry, DataType.list(DataType.time()), List.of(LocalTime.of(1, 0))));

        final UserType timed = userType(registry, "timed", "t", DataType.time(), "lt", DataType.list(DataType.time()));
        final UDTCodec<Map> codec = UDTCodec.create(timed, Map.class);
        final Map decoded = codec.deserialize(codec.serialize(mapOf("t", LocalTime.of(1, 0), "lt", List.of(LocalTime.of(2, 0))), ProtocolVersion.V4),
                ProtocolVersion.V4);
        assertEquals(LocalTime.of(1, 0, 1), decoded.get("t"));
        assertEquals(List.of(LocalTime.of(2, 0, 1)), decoded.get("lt"));

        // Without it, the time of day is written as is.
        final UDTCodec<Map> plain = UDTCodec.create(userType(REGISTRY, "timed", "t", DataType.time()), Map.class);
        assertEquals(LocalTime.of(1, 0), plain.deserialize(plain.serialize(mapOf("t", LocalTime.of(1, 0)), ProtocolVersion.V4), ProtocolVersion.V4).get("t"));
    }

    // ---- arrays of UDTs; maps of maps; a Map for a time field; maps without a registry lookup --------------------------

    /**
     * A UDT read as the single value of an array of maps or beans ({@code queryForSingleValue(Map[].class)}) is the array of its
     * field map or bean; it was converted from its CQL text (a blob field as a number, a timestamp as epoch milliseconds).
     */
    @Test
    @SuppressWarnings("rawtypes")
    public void testAUdtReadAsASingleValueOfAnArrayOfMapsOrBeans() {
        final ColumnDefinitions one = definitions(REC, "c");

        try (Fixture fixture = Fixture.of(DataType.cint())) {
            final Map[] maps = fixture.executor.readFirstColumn(row(one, rec()), Map[].class);
            assertEquals(1, maps.length);
            assertRecMap(maps[0]);

            final Rec[] beans = fixture.executor.readFirstColumn(row(one, rec()), Rec[].class);
            assertEquals("QUI=", beans[0].getB());
            assertEquals(Map.of("k", "2020-01-02T03:04:05.678Z"), beans[0].getMts());
        }
    }

    /**
     * A {@code map} read into a collection of maps ({@code List<Map<String, String>>}) is its one element, the map converted as
     * a {@code Map<String, String>} property holds it (a blob value's base64 text, a timestamp's ISO text with its milliseconds,
     * a time's text); it held the frame bytes, the timestamp to the second and the nanoseconds.
     */
    @Test
    public void testAMapReadIntoACollectionOfMapsIsTheOneElementConverted() {
        assertEquals(List.of(Map.of("k", "QUI=")), read(DataType.map(DataType.text(), DataType.blob()), Map.of("k", ByteBuffer.wrap(AB)), "lm"));
        assertEquals(List.of(Map.of("k", "2020-01-02T03:04:05.678Z")), read(DataType.map(DataType.text(), DataType.timestamp()), Map.of("k", DATE), "lm"));
        assertEquals(List.of(Map.of("k", "01:02:03")), read(DataType.map(DataType.text(), DataType.time()), Map.of("k", NANOS), "lm"));
    }

    /**
     * A {@code Map} given for a {@code time} field of a UDT has no codec: it fails with {@code CodecNotFoundException} naming the
     * parameter and the field, as any other value without a codec; it failed with a bare {@code ClassCastException}.
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testAMapForATimeFieldFailsWithCodecNotFound() {
        final UserType timed = userType(REGISTRY, "timed2", "t", DataType.time());

        try (Fixture fixture = Fixture.of(timed)) {
            final CodecNotFoundException e = assertThrows(CodecNotFoundException.class, () -> fixture.bind(mapOf("t", mapOf("a", 1)), 1));
            assertNames(e, "t");
        }

        final UDTCodec<Map> codec = UDTCodec.create(timed, Map.class);
        assertThrows(CodecNotFoundException.class, () -> codec.serialize(mapOf("t", mapOf("a", 1)), ProtocolVersion.V4));
    }

    /**
     * The decision without the registry's lookup covers a {@code map} whose first key or value is a field map or a time of day
     * where the map type has a UDT or a time, exactly as the registry's lookup decides it.
     */
    @Test
    public void testTheDecisionWithoutTheRegistryLookupForMaps() throws Exception {
        final Map<String, Object> map = mapOf("street", "s");

        assertTrue(hasNoCodec(REGISTRY, DataType.map(DataType.text(), ADDR), Map.of("k", map)));
        assertTrue(hasNoCodec(REGISTRY, DataType.map(ADDR, DataType.cint()), Map.of(map, 1)));
        assertTrue(hasNoCodec(REGISTRY, DataType.map(DataType.text(), DataType.time()), Map.of("k", LocalTime.of(1, 0))));
        assertFalse(hasNoCodec(REGISTRY, DataType.map(DataType.text(), DataType.time()), Map.of("k", 5L)));
        assertFalse(hasNoCodec(REGISTRY, DataType.map(DataType.text(), ADDR), Map.of("k", ADDR.newValue())));
        assertFalse(hasNoCodec(REGISTRY, DataType.map(DataType.text(), DataType.cint()), Map.of("k", 1)));
        assertFalse(hasNoCodec(REGISTRY, DataType.map(DataType.text(), ADDR), Map.of()));

        // A codec registered for the time type and LocalTime: a map of them has a codec (the registry's map of that codec).
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new LateTimeCodec());
        assertFalse(hasNoCodec(registry, DataType.map(DataType.text(), DataType.time()), Map.of("k", LocalTime.of(1, 0))));
        assertTrue(registry.codecFor(DataType.map(DataType.text(), DataType.time()), Map.of("k", LocalTime.of(1, 0))) != null);
    }
}
