/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.TupleType;
import com.datastax.driver.core.TupleValue;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.type.TypeFactory;

/**
 * Fixes for the driver-3 {@link CassandraExecutor}:
 * null-safe codec acceptance of containers, registered codecs for container bind values, the single-marker Map rule, empty
 * text for a {@code timestamp} UDT field, UDT values read into value types with getters or {@code StringBuilder} maps, and the
 * bean row mapper's fallback for rows with other column definitions.
 */
public class CassandraV3Fix9Test {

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

    // A codec for varchar values of the given Java class, standing in for an application's MappingCodec.
    private static final class TextCodec<T> extends TypeCodec<T> {
        TextCodec(final Class<T> javaClass) {
            super(DataType.varchar(), javaClass);
        }

        @Override
        public ByteBuffer serialize(final T value, final ProtocolVersion protocolVersion) {
            return value == null ? null : TypeCodec.varchar().serialize(String.valueOf(value), protocolVersion);
        }

        @Override
        public T deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
            return null;
        }

        @Override
        public T parse(final String value) {
            return null;
        }

        @Override
        public String format(final T value) {
            return String.valueOf(value);
        }
    }

    private static final class InstantCodec extends TypeCodec<Instant> {
        InstantCodec() {
            super(DataType.timestamp(), Instant.class);
        }

        @Override
        public ByteBuffer serialize(final Instant value, final ProtocolVersion protocolVersion) {
            return value == null ? null : TypeCodec.timestamp().serialize(Date.from(value), protocolVersion);
        }

        @Override
        public Instant deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
            final Date date = TypeCodec.timestamp().deserialize(bytes, protocolVersion);
            return date == null ? null : date.toInstant();
        }

        @Override
        public Instant parse(final String value) {
            return null;
        }

        @Override
        public String format(final Instant value) {
            return String.valueOf(value);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static CodecRegistry containerTextRegistry() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new TextCodec<>((Class) Map.class));
        registry.register(new TextCodec<>((Class) List.class));
        return registry;
    }

    private static CodecRegistry instantRegistry() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new InstantCodec());
        return registry;
    }

    /**
     * A container whose first element (a map's first value) is null is not accepted by a codec instead of failing with
     * the driver codecs' {@code NullPointerException}: {@code {tags=null}} for a {@code map<text, text>} column's {@code ?} is the
     * named-parameter container (binds {@code NULL}, as the 4.x executor), {@code {a=null}} is bound whole, and a {@code [null, 1]}
     * for a {@code list<int>} column is the column value. All of these threw {@code NullPointerException} before the fix.
     */
    @Test
    public void testContainersWithANullFirstElementDoNotFailCodecAcceptance() {
        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "tags" }, DataType.map(DataType.text(), DataType.text()))) {
            final Map<String, Object> tagsNull = new HashMap<>();
            tagsNull.put("tags", null);
            assertNull(fixture.bind("UPDATE t SET tags = ? WHERE id = 1", tagsNull)[0]);

            final Map<String, Object> otherNull = new HashMap<>();
            otherNull.put("a", null);
            assertEquals(otherNull, fixture.bind("UPDATE t SET tags = ? WHERE id = 1", otherNull)[0]);
            assertEquals(Map.of("a", "b"), fixture.bind("UPDATE t SET tags = ? WHERE id = 1", Map.of("tags", Map.of("a", "b")))[0]);
        }

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "nums" }, DataType.list(DataType.cint()))) {
            // A null inner element cannot establish an extra positional layer.
            // Keep that invalid shape for the driver, as in the 4.x executor.
            final List<Object> nested = List.of(Arrays.asList((Object) null));
            assertEquals(nested, fixture.bind("UPDATE t SET nums = ?", nested)[0]);
            assertEquals(Arrays.asList(null, 1), fixture.bind("UPDATE t SET nums = ?", Arrays.asList(null, 1))[0]);
            assertNull(fixture.bind("UPDATE t SET nums = ?", Arrays.asList((Object) null))[0]);
            assertEquals(List.of(1, 2), fixture.bind("UPDATE t SET nums = ?", List.of(List.of(1, 2)))[0]);
        }
    }

    /**
     * Driver-3 twin: a single Map for a map column's single {@code ?} marker that a registered codec accepts whole is the
     * column value (before the fix: the named-parameter container, so the Instant under the column's name was bound); a Map
     * keyed by a text column's name stays the container with a registered Map codec, and one without that name is bound whole
     * with it instead of failing with "Missing required parameter".
     */
    @Test
    public void testSingleMarkerMapRuleWithRegisteredCodecs() {
        final var timestamps = TypeCodec.map(TypeCodec.varchar(), new InstantCodec());
        try (var fixture = new CassandraBindingTestSupport.Fixture(instantRegistry(), new String[] { "ts" }, timestamps.getCqlType())) {
            for (final var value : List.of(Map.of("ts", Instant.EPOCH), Map.of("x", Instant.EPOCH))) {
                fixture.bind("UPDATE t SET ts = ? WHERE id = 1", value);
                assertEquals(value, timestamps.deserialize(fixture.encoded[0], ProtocolVersion.V4));
            }
        }

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "ts" }, DataType.map(DataType.text(), DataType.timestamp()))) {
            assertEquals(Instant.EPOCH, fixture.bind("UPDATE t SET ts = ? WHERE id = 1", Map.of("ts", Instant.EPOCH))[0]);
        }

        try (Fixture fixture = new Fixture(containerTextRegistry(), new String[] { "name" }, DataType.text())) {
            assertEquals("x", fixture.bind("SELECT * FROM t WHERE name = ?", Map.of("name", "x"))[0]);
            assertEquals(Map.of("k", "v"), fixture.bind("SELECT * FROM t WHERE name = ?", Map.of("k", "v"))[0]);
            assertEquals(Map.of("k", "v"), fixture.bind("SELECT * FROM t WHERE name = :name", Map.of("k", "v"))[0]);
            assertEquals(Map.of("k", "v"), fixture.bind("SELECT * FROM t WHERE name = ?", Optional.of(Map.of("k", "v")))[0]);
        }
    }

    /**
     * Driver-3 twin: a Collection or Map among the unpacked values is bound with a codec registered for its column
     * instead of being converted to abacus's JSON text; without such a codec it is converted as before.
     */
    @Test
    public void testRegisteredCodecTakesPrecedenceForContainerBindValues() {
        final String query = "UPDATE t SET data = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(containerTextRegistry(), new String[] { "data", "id" }, DataType.text(), DataType.cint())) {
            assertEquals(Map.of("k", "v"), fixture.bind(query, Map.of("k", "v"), 1)[0]);
            assertEquals(List.of("k"), fixture.bind(query, List.of("k"), 1)[0]);
            assertEquals(Map.of("k", "v"), fixture.bind(query, Optional.of(Map.of("k", "v")), 1)[0]);
            assertEquals(Map.of("k", "v"), fixture.bind(query, (Object) new Object[] { Map.of("k", "v"), 1 })[0]);
            assertEquals(Map.of("k", "v"), fixture.bind(query, Map.of("data", Map.of("k", "v"), "id", 1))[0]);
        }

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "data", "id" }, DataType.text(), DataType.cint())) {
            assertEquals("{\"k\": \"v\"}", fixture.bind(query, Map.of("k", "v"), 1)[0]);
            assertEquals("[\"k\"]", fixture.bind(query, List.of("k"), 1)[0]);
            assertEquals("[null]", fixture.bind(query, Arrays.asList((Object) null), 1)[0]);
        }
    }

    public static class DataBean {
        private int id;
        private Map<String, String> data;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public Map<String, String> getData() {
            return data;
        }

        public void setData(final Map<String, String> data) {
            this.data = data;
        }
    }

    /**
     * bindPositionalSpStatement, driver-3 twin: a generated SP value that is a Map is bound with a codec registered for
     * its column (before the fix: abacus's JSON text).
     */
    @Test
    public void testSpBatchValuesUseARegisteredCodecForContainers() {
        try (Fixture fixture = new Fixture(containerTextRegistry(), new String[] { "id", "data" }, DataType.cint(), DataType.text())) {
            final DataBean bean = new DataBean();
            bean.setId(1);
            bean.setData(Map.of("k", "v"));

            fixture.binds.clear();
            fixture.executor.batchInsert(List.of(bean), BatchStatement.Type.LOGGED);

            assertEquals(1, fixture.binds.size());
            assertTrue(Arrays.asList(fixture.binds.get(0)).contains(Map.of("k", "v")), Arrays.deepToString(fixture.binds.get(0)));
        }
    }

    private static UserType userType(final Object... namesAndTypes) throws Exception {
        final var fieldConstructor = UserType.Field.class.getDeclaredConstructor(String.class, DataType.class);
        fieldConstructor.setAccessible(true);
        final List<UserType.Field> fields = new ArrayList<>();

        for (int i = 0; i < namesAndTypes.length; i += 2) {
            fields.add(fieldConstructor.newInstance(namesAndTypes[i], namesAndTypes[i + 1]));
        }

        final var typeConstructor = UserType.class.getDeclaredConstructor(String.class, String.class, boolean.class, Collection.class, ProtocolVersion.class,
                CodecRegistry.class);
        typeConstructor.setAccessible(true);

        return typeConstructor.newInstance("ks", "u_" + namesAndTypes[0], false, fields, ProtocolVersion.V4, new CodecRegistry());
    }

    private static UDTValue setTimestampField(final Object value) throws Throwable {
        final UDTValue udtValue = userType("ts", DataType.timestamp(), "n", DataType.cint()).newValue();
        // namePath false: as a UDTCodec sets a field (the driver's own exception propagates unchanged).
        final Method setUdtField = CassandraExecutor.class.getDeclaredMethod("setUdtField", UDTValue.class, int.class, DataType.class, Object.class,
                boolean.class);
        setUdtField.setAccessible(true);

        try {
            setUdtField.invoke(null, udtValue, 0, DataType.timestamp(), value, false);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }

        return udtValue;
    }

    /**
     * Driver-3 twin: empty text for a {@code timestamp} UDT field sets the field to {@code null}, as it binds
     * {@code NULL} to a {@code timestamp} column (and as such a field did in earlier versions); before the fix it failed with
     * {@code CodecNotFoundException}. Other text the conversion rejects and a lossy number still fail.
     */
    @Test
    public void testEmptyTextSetsATimestampUdtFieldToNull() throws Throwable {
        assertTrue(setTimestampField("").isNull(0));
        assertTrue(setTimestampField(Optional.of("")).isNull(0));
        assertEquals(new Date(1000L), setTimestampField(1000L).getTimestamp(0));
        assertThrows(CodecNotFoundException.class, () -> setTimestampField("  "));
        assertThrows(CodecNotFoundException.class, () -> setTimestampField("abc"));
        assertThrows(CodecNotFoundException.class, () -> setTimestampField(1.5));

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "ts", "id" }, DataType.timestamp(), DataType.cint())) {
            assertNull(fixture.bind("UPDATE t SET ts = ? WHERE id = ?", "", 1)[0]);
        }
    }

    public static class CalBean {
        private long timeInMillis;
        private boolean lenient;

        public long getTimeInMillis() {
            return timeInMillis;
        }

        public void setTimeInMillis(final long timeInMillis) {
            this.timeInMillis = timeInMillis;
        }

        public boolean isLenient() {
            return lenient;
        }

        public void setLenient(final boolean lenient) {
            this.lenient = lenient;
        }
    }

    private static Object invokeStatic(final String name, final Class<?>[] parameterTypes, final Object... args) throws Throwable {
        final Method method = CassandraExecutor.class.getDeclaredMethod(name, parameterTypes);
        method.setAccessible(true);

        try {
            return method.invoke(null, args);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static Object toStructValue(final String type, final Object value) throws Throwable {
        return invokeStatic("toStructValue", new Class<?>[] { com.landawn.abacus.type.Type.class, Object.class }, TypeFactory.getType(type), value);
    }

    /**
     * A UDT read into a value type that merely has getters and setters ({@code GregorianCalendar}) is not read as a bean;
     * before the fix it became a "bean" Calendar of the current time. A bean still is, and a tuple for a bean target names what
     * it reads as.
     */
    @Test
    public void testUdtIntoAValueTypeWithGettersIsNotReadAsABean() throws Throwable {
        final UDTValue udtValue = userType("timeInMillis", DataType.bigint(), "lenient", DataType.cboolean()).newValue()
                .setLong(0, 86_400_000L)
                .setBool(1, true);

        assertThrows(RuntimeException.class, () -> toStructValue(GregorianCalendar.class.getName(), udtValue));

        final CalBean bean = (CalBean) toStructValue(CalBean.class.getName(), udtValue);
        assertEquals(86_400_000L, bean.getTimeInMillis());
        assertTrue(bean.isLenient());

        final TupleValue tuple = TupleType.of(ProtocolVersion.V4, new CodecRegistry(), DataType.cint(), DataType.text()).newValue(1, "x");
        final ParsingException e = assertThrows(ParsingException.class, () -> toStructValue(CalBean.class.getName(), tuple));
        assertTrue(e.getMessage().contains("TupleValue"), e.getMessage());
    }

    /**
     * For a {@code Map<String, StringBuilder>} UDT field map a {@code list<time>} field is its {@code LocalTime}s' text
     * (before the fix: the Long nanoseconds, {@code [3723000000000]}) and a {@code list<frozen<udt>>} field its CQL literal
     * (before the fix: {@code ParsingException}), as for a {@code Map<String, String>}.
     */
    @Test
    public void testStringBuilderFieldMapReadsTimeAndUdtCollectionFieldsAsText() throws Throwable {
        final UserType inner = userType("a", DataType.cint());
        final UserType outer = userType("tl", DataType.list(DataType.time()), "items", DataType.list(inner, true));
        final UDTValue value = outer.newValue().setList(0, List.of(3_723_000_000_000L)).setList(1, List.of(inner.newValue().setInt(0, 9)));

        final Map<?, ?> builders = (Map<?, ?>) toStructValue("Map<String, StringBuilder>", value);
        final Map<?, ?> strings = (Map<?, ?>) toStructValue("Map<String, String>", value);

        assertInstanceOf(StringBuilder.class, builders.get("tl"));
        assertEquals(strings.get("tl"), builders.get("tl").toString());
        assertTrue(builders.get("tl").toString().contains(LocalTime.ofNanoOfDay(3_723_000_000_000L).toString()), builders.get("tl").toString());
        assertEquals(strings.get("items"), builders.get("items").toString());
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

    private static ColumnDefinitions definitions(final String[] names, final DataType[] types) {
        final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            when(definitions.getName(i)).thenReturn(names[i]);
            when(definitions.getType(i)).thenReturn(types[i]);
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

    /**
     * Guard for a previously untested fallback, which already existed before this change: the bean row mapper resolves each column's
     * property from the first row's definitions, and reads a row with other definitions (another column order, fewer columns)
     * by its own definitions instead of setting values on the wrong properties.
     */
    @Test
    public void testBeanRowMapperReadsARowWithOtherDefinitionsByItsOwn() {
        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "id" }, DataType.cint())) {
            final Function<Row, IdName> mapper = fixture.executor.createRowMapper(IdName.class);
            final ColumnDefinitions idFirst = definitions(new String[] { "id", "name" }, new DataType[] { DataType.cint(), DataType.text() });
            final ColumnDefinitions nameFirst = definitions(new String[] { "name", "id" }, new DataType[] { DataType.text(), DataType.cint() });
            final ColumnDefinitions nameOnly = definitions(new String[] { "name" }, new DataType[] { DataType.text() });

            final IdName first = mapper.apply(row(idFirst, 1, "Ada"));
            assertEquals(1, first.getId());
            assertEquals("Ada", first.getName());

            final IdName reordered = mapper.apply(row(nameFirst, "Grace", 2));
            assertEquals(2, reordered.getId());
            assertEquals("Grace", reordered.getName());

            final IdName fewer = mapper.apply(row(nameOnly, "Linus"));
            assertEquals(0, fewer.getId());
            assertEquals("Linus", fewer.getName());

            final IdName again = mapper.apply(row(idFirst, 3, "Barbara"));
            assertEquals(3, again.getId());
            assertEquals("Barbara", again.getName());
        }
    }

    /**
     * Guard, unchanged from before this change: an empty collection of another kind than its {@code list} or
     * {@code set} column, and an array for such a column, is converted to the column's collection (positional, wrapped), and a
     * single {@code ?} with an empty Map for such a column is the (empty) named-parameter container.
     */
    @Test
    public void testEmptyContainerOfAnotherKindIsConvertedToTheColumnType() {
        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "c", "id" }, DataType.list(DataType.text()), DataType.cint())) {
            assertInstanceOf(List.class, fixture.bind("UPDATE t SET c = ? WHERE id = ?", new java.util.HashSet<>(), 1)[0]);
            assertInstanceOf(List.class, fixture.bind("UPDATE t SET c = ? WHERE id = ?", Optional.of(new java.util.HashSet<>()), 1)[0]);
            assertEquals(List.of("a", "b"), fixture.bind("UPDATE t SET c = ? WHERE id = ?", new String[] { "a", "b" }, 1)[0]);
        }

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "c", "id" }, DataType.set(DataType.text()), DataType.cint())) {
            assertInstanceOf(java.util.Set.class, fixture.bind("UPDATE t SET c = ? WHERE id = ?", new ArrayList<>(), 1)[0]);
            assertInstanceOf(java.util.Set.class, fixture.bind("UPDATE t SET c = ? WHERE id = ?", Optional.of(new ArrayList<>()), 1)[0]);
        }

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "c" }, DataType.set(DataType.text()))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> fixture.bind("UPDATE t SET c = ? WHERE id = 1", new HashMap<>()));
            assertTrue(e.getMessage().contains("Missing required parameter"), e.getMessage());
        }
    }

    /**
     * A container value no codec accepts is not remembered: the registry is asked on every bind, so a codec registered
     * after such a miss is used for the next value of the same shape (column type, class, first element class) too. (Misses
     * used to be cached per shape, which made a bind depend on the binds before it.)
     */
    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testContainerCodecMissIsNotRemembered() throws Exception {
        final CodecRegistry registry = new CodecRegistry();
        final String query = "UPDATE t SET data = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(registry, new String[] { "data", "id" }, DataType.text(), DataType.cint())) {
            assertEquals("[\"k\"]", fixture.bind(query, List.of("k"), 1)[0]);

            registry.register(new TextCodec<>((Class) List.class));

            assertEquals(List.of("x"), fixture.bind(query, List.of("x"), 1)[0]);
            assertEquals(List.of(1), fixture.bind(query, List.of(1), 1)[0]);
            assertEquals("{\"k\": \"v\"}", fixture.bind(query, Map.of("k", "v"), 1)[0]);
        }
    }
}
