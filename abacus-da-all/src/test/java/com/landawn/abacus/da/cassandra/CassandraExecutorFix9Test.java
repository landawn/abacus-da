/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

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
import com.datastax.oss.driver.api.core.cql.Statement;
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
import com.landawn.abacus.type.TypeFactory;

/**
 * Fixes for the driver-4 {@link CassandraExecutor}: registered
 * codecs for container bind values, the single-marker Map rule, date/time text the conversion rejects, empty text for a
 * {@code timestamp} UDT field, and UDT/tuple values read into value types with getters or {@code StringBuilder}s.
 */
public class CassandraExecutorFix9Test {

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

    private static DefaultCodecRegistry timestampMillisRegistry() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix9-ts");
        registry.register(ExtraTypeCodecs.TIMESTAMP_MILLIS_SYSTEM);
        return registry;
    }

    @SuppressWarnings("rawtypes")
    private static DefaultCodecRegistry containerTextRegistry() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix9-text");
        registry.register(new MappingCodec<String, Map>(TypeCodecs.TEXT, GenericType.of(Map.class)) {
            @Override
            protected Map innerToOuter(final String value) {
                return Map.of("raw", value);
            }

            @Override
            protected String outerToInner(final Map value) {
                return "MAP:" + value;
            }
        });
        registry.register(new MappingCodec<String, List>(TypeCodecs.TEXT, GenericType.of(List.class)) {
            @Override
            protected List innerToOuter(final String value) {
                return List.of(value);
            }

            @Override
            protected String outerToInner(final List value) {
                return "LIST:" + value;
            }
        });
        return registry;
    }

    /**
     * A single Map for a map column's single {@code ?} marker that a registered codec accepts whole is the column value.
     * Before the fix only the column's default codec was asked, so {@code Map.of("ts", 1000L)} (with
     * {@code TIMESTAMP_MILLIS_SYSTEM} registered) was read as the named-parameter container and {@code 1000L} was bound. The
     * neighbouring cases keep their behavior.
     */
    @Test
    public void testSingleMarkerMapOfMapColumnIsTheValueWhenARegisteredCodecAcceptsIt() {
        final DataType mapType = DataTypes.mapOf(DataTypes.TEXT, DataTypes.TIMESTAMP);

        try (Fixture fixture = new Fixture(timestampMillisRegistry(), new String[] { "ts" }, mapType)) {
            assertEquals(Map.of("ts", 1000L), fixture.bind("UPDATE t SET ts = ? WHERE id = 1", Map.of("ts", 1000L))[0]);
            assertEquals(Map.of("x", 1000L), fixture.bind("UPDATE t SET ts = ? WHERE id = 1", Map.of("x", 1000L))[0]);
            // The value under the column's name is a Map the codec accepts: still the named-parameter container.
            assertEquals(Map.of("a", 1000L), fixture.bind("UPDATE t SET ts = ? WHERE id = 1", Map.of("ts", Map.of("a", 1000L)))[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "ts" }, mapType)) {
            // No codec accepts {ts=1000L} as the column value: the named-parameter container, as before.
            assertEquals(1000L, fixture.bind("UPDATE t SET ts = ? WHERE id = 1", Map.of("ts", 1000L))[0]);
            assertEquals(Map.of("ts", Instant.EPOCH), fixture.bind("UPDATE t SET ts = ? WHERE id = 1", Map.of("ts", Instant.EPOCH))[0]);
        }
    }

    /**
     * Neighbouring case: for a column of another type a Map keyed by the column's name stays the named-parameter container even
     * when a registered codec accepts any Map (a {@code MappingCodec<String, Map>} for {@code text}), as before; a Map without that
     * name, which is no container, is bound whole with that codec instead of failing with "Missing required parameter" (also for
     * a single named marker).
     */
    @Test
    public void testSingleMarkerMapOfOtherColumnWithARegisteredMapCodec() {
        try (Fixture fixture = new Fixture(containerTextRegistry(), new String[] { "name" }, DataTypes.TEXT)) {
            assertEquals("x", fixture.bind("SELECT * FROM t WHERE name = ?", Map.of("name", "x"))[0]);
            assertEquals(Map.of("k", "v"), fixture.bind("SELECT * FROM t WHERE name = ?", Map.of("k", "v"))[0]);
            assertEquals("x", fixture.bind("SELECT * FROM t WHERE name = :name", Map.of("name", "x"))[0]);
            assertEquals(Map.of("k", "v"), fixture.bind("SELECT * FROM t WHERE name = :name", Map.of("k", "v"))[0]);
            // A wrapped Map is bound as its content would be: with the registered codec.
            assertEquals(Map.of("k", "v"), fixture.bind("SELECT * FROM t WHERE name = ?", Optional.of(Map.of("k", "v")))[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "name" }, DataTypes.TEXT)) {
            assertEquals("x", fixture.bind("SELECT * FROM t WHERE name = ?", Map.of("name", "x"))[0]);
            assertThrows(IllegalArgumentException.class, () -> fixture.bind("SELECT * FROM t WHERE name = ?", Map.of("k", "v")));
        }
    }

    /**
     * A Collection or Map among the unpacked values (positional, named, an {@code Object[]} bundle, a wrapper's content)
     * is bound with a codec registered for its column instead of being converted to abacus's JSON text; without such a codec it
     * is converted as before.
     */
    @Test
    public void testRegisteredCodecTakesPrecedenceForContainerBindValues() {
        final String query = "UPDATE t SET data = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(containerTextRegistry(), new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            assertEquals(Map.of("k", "v"), fixture.bind(query, Map.of("k", "v"), 1)[0]);
            assertEquals(List.of("k"), fixture.bind(query, List.of("k"), 1)[0]);
            assertEquals(Map.of("k", "v"), fixture.bind(query, Optional.of(Map.of("k", "v")), 1)[0]);
            assertEquals(Map.of("k", "v"), fixture.bind(query, (Object) new Object[] { Map.of("k", "v"), 1 })[0]);
            assertEquals(Map.of("k", "v"), fixture.bind(query, Map.of("data", Map.of("k", "v"), "id", 1))[0]);
            // An empty Map or List the registered codec accepts is bound with it too (q4: the codec must accept the value itself).
            assertEquals(Map.of(), fixture.bind(query, Map.of(), 1)[0]);
            assertEquals(List.of(), fixture.bind(query, List.of(), 1)[0]);
            // A String[] has no registered codec: converted as before.
            assertEquals("[\"k\"]", fixture.bind(query, new String[] { "k" }, 1)[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            assertEquals("{\"k\": \"v\"}", fixture.bind(query, Map.of("k", "v"), 1)[0]);
            assertEquals("[\"k\"]", fixture.bind(query, List.of("k"), 1)[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "nums", "id" }, DataTypes.listOf(DataTypes.INT), DataTypes.INT)) {
            // A List for a list column is bound as is (its Java type), as before.
            assertEquals(List.of(1L), fixture.bind("UPDATE t SET nums = ? WHERE id = ?", List.of(1L), 1)[0]);
            assertEquals(Arrays.asList(null, 1), fixture.bind("UPDATE t SET nums = ? WHERE id = ?", Arrays.asList(null, 1), 1)[0]);
        }

        try (Fixture fixture = new Fixture(timestampMillisRegistry(), new String[] { "m", "id" }, DataTypes.mapOf(DataTypes.TEXT, DataTypes.TIMESTAMP),
                DataTypes.INT)) {
            assertEquals(Map.of("a", 1000L), fixture.bind("UPDATE t SET m = ? WHERE id = ?", Map.of("a", 1000L), 1)[0]);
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
     * bindPositionalSpStatement: a generated SP value that is a Map is bound with a codec registered for its column,
     * as an ordinary positional value is (before the fix: abacus's JSON text).
     */
    @Test
    public void testSpBatchValuesUseARegisteredCodecForContainers() {
        try (Fixture fixture = new Fixture(containerTextRegistry(), new String[] { "id", "data" }, DataTypes.INT, DataTypes.TEXT)) {
            final DataBean bean = new DataBean();
            bean.setId(1);
            bean.setData(Map.of("k", "v"));

            fixture.binds.clear();
            fixture.executor.batchInsert(List.of(bean), BatchType.LOGGED);

            assertEquals(1, fixture.binds.size());
            assertTrue(Arrays.asList(fixture.binds.get(0)).contains(Map.of("k", "v")), Arrays.deepToString(fixture.binds.get(0)));
        }
    }

    /**
     * Driver-4 twin: a container whose first element is null is not accepted by any codec, rather than failing in the
     * registry's codec inference ("Can't infer list codec because the first element is null").
     */
    @Test
    public void testContainerWithNullFirstElementIsNotAcceptedRatherThanFailing() {
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "nums" }, DataTypes.listOf(DataTypes.INT))) {
            final List<Object> nested = List.of(Arrays.asList((Object) null));
            assertEquals(nested, fixture.bind("UPDATE t SET nums = ?", nested)[0]);
            assertNull(fixture.bind("UPDATE t SET nums = ?", Arrays.asList((Object) null))[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "tags" }, DataTypes.mapOf(DataTypes.TEXT, DataTypes.TEXT))) {
            final Map<String, Object> tagsNull = new HashMap<>();
            tagsNull.put("tags", null);
            assertNull(fixture.bind("UPDATE t SET tags = ? WHERE id = 1", tagsNull)[0]);
        }
    }

    /**
     * Text that the conversion to a {@code timestamp}, {@code date} or {@code time} column rejects is bound unchanged (the
     * driver then reports a {@code CodecNotFoundException}), as documented, instead of failing the bind with
     * {@code DateTimeParseException}; empty text still binds {@code NULL}.
     */
    @Test
    public void testDateTimeTextTheConversionRejectsIsBoundUnchanged() {
        for (final DataType type : new DataType[] { DataTypes.TIMESTAMP, DataTypes.DATE, DataTypes.TIME }) {
            try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "v", "id" }, type, DataTypes.INT)) {
                assertEquals("abc", fixture.bind("UPDATE t SET v = ? WHERE id = ?", "abc", 1)[0], type.toString());
                assertEquals("  ", fixture.bind("UPDATE t SET v = ? WHERE id = ?", "  ", 1)[0], type.toString());
                assertNull(fixture.bind("UPDATE t SET v = ? WHERE id = ?", "", 1)[0], type.toString());
            }
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "ts" }, DataTypes.TIMESTAMP)) {
            assertEquals("abc", fixture.bind("UPDATE t SET ts = ?", "abc")[0]);
            assertEquals(Instant.parse("2020-01-01T00:00:00Z"), fixture.bind("UPDATE t SET ts = ?", "2020-01-01T00:00:00Z")[0]);
            assertThrows(IllegalArgumentException.class, () -> fixture.bind("UPDATE t SET ts = ?", 1.5));
        }
    }

    private static UdtValue setTimestampField(final Object value) throws Throwable {
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("u"))
                .withField(CqlIdentifier.fromInternal("ts"), DataTypes.TIMESTAMP)
                .withField(CqlIdentifier.fromInternal("n"), DataTypes.INT)
                .build();
        final UdtValue udtValue = udt.newValue();
        // namePath false: as a UDTCodec sets a field (the driver's own exception propagates unchanged).
        final Method setUdtField = CassandraExecutor.class.getDeclaredMethod("setUdtField", UserDefinedType.class, UdtValue.class, int.class, Object.class,
                boolean.class);
        setUdtField.setAccessible(true);

        try {
            setUdtField.invoke(null, udt, udtValue, 0, value, false);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }

        return udtValue;
    }

    /**
     * Empty text for a {@code timestamp} UDT field sets the field to {@code null}, as the same text binds {@code NULL} to a
     * {@code timestamp} column (and as such a field did in earlier versions); before the fix it failed with {@code CodecNotFoundException}.
     * Text the conversion rejects and a lossy number still fail.
     */
    @Test
    public void testEmptyTextSetsATimestampUdtFieldToNull() throws Throwable {
        assertTrue(setTimestampField("").isNull(0));
        assertTrue(setTimestampField(Optional.of("")).isNull(0));
        assertEquals(Instant.ofEpochMilli(1000L), setTimestampField(1000L).getInstant(0));
        assertThrows(CodecNotFoundException.class, () -> setTimestampField("  "));
        assertThrows(CodecNotFoundException.class, () -> setTimestampField("abc"));
        assertThrows(CodecNotFoundException.class, () -> setTimestampField(1.5));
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

    public record CalRecord(long timeInMillis, boolean lenient) {
    }

    private static Object toStructValue(final String type, final Object value) throws Throwable {
        final Method toStructValue = CassandraExecutor.class.getDeclaredMethod("toStructValue", com.landawn.abacus.type.Type.class, Object.class);
        toStructValue.setAccessible(true);

        try {
            return toStructValue.invoke(null, TypeFactory.getType(type), value);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static UdtValue calendarLikeUdt() {
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("c"))
                .withField(CqlIdentifier.fromInternal("timeInMillis"), DataTypes.BIGINT)
                .withField(CqlIdentifier.fromInternal("lenient"), DataTypes.BOOLEAN)
                .build();
        return udt.newValue().setLong(0, 86_400_000L).setBoolean(1, true);
    }

    /**
     * Driver-4 twin: a UDT read into a value type that merely has getters and setters ({@code GregorianCalendar}) is not
     * read as a bean; before the fix it became a "bean" Calendar of the current time. Beans and records still are.
     */
    @Test
    public void testUdtIntoAValueTypeWithGettersIsNotReadAsABean() throws Throwable {
        final UdtValue udtValue = calendarLikeUdt();

        assertThrows(RuntimeException.class, () -> toStructValue(GregorianCalendar.class.getName(), udtValue));

        final CalBean bean = (CalBean) toStructValue(CalBean.class.getName(), udtValue);
        assertEquals(86_400_000L, bean.getTimeInMillis());
        assertTrue(bean.isLenient());
        assertEquals(new CalRecord(86_400_000L, true), toStructValue(CalRecord.class.getName(), udtValue));

        final TupleValue tuple = DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT).newValue(1, "x");
        final ParsingException e = assertThrows(ParsingException.class, () -> toStructValue(CalBean.class.getName(), tuple));
        assertTrue(e.getMessage().contains("TupleValue"), e.getMessage());
    }

    /**
     * Neighbouring case (driver-4 twin): a {@code StringBuilder} target, and a {@code Map<String, StringBuilder>} UDT field
     * map with a {@code list<frozen<udt>>} field, read a UDT as its CQL text, as a {@code String} target does; before the fix both
     * failed with {@code ParsingException}.
     */
    @Test
    public void testStringBuilderTargetsReadAUdtAsItsCqlText() throws Throwable {
        final UdtValue udtValue = calendarLikeUdt();
        final Object text = toStructValue("StringBuilder", udtValue);
        assertInstanceOf(StringBuilder.class, text);
        assertEquals(toStructValue("String", udtValue), text.toString());

        final UserDefinedType inner = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("i"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .build();
        final UserDefinedType outer = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("o"))
                .withField(CqlIdentifier.fromInternal("items"), DataTypes.listOf(inner, true))
                .build();
        final UdtValue outerValue = outer.newValue().setList(0, List.of(inner.newValue().setInt(0, 9)), UdtValue.class);

        final Map<?, ?> builders = (Map<?, ?>) toStructValue("Map<String, StringBuilder>", outerValue);
        final Map<?, ?> strings = (Map<?, ?>) toStructValue("Map<String, String>", outerValue);
        assertInstanceOf(StringBuilder.class, builders.get("items"));
        assertEquals(strings.get("items"), builders.get("items").toString());
    }

    public static class TagsBean {
        private int id;
        private java.util.Set<String> tags;
        private List<String> labels;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public java.util.Set<String> getTags() {
            return tags;
        }

        public void setTags(final java.util.Set<String> tags) {
            this.tags = tags;
        }

        public List<String> getLabels() {
            return labels;
        }

        public void setLabels(final List<String> labels) {
            this.labels = labels;
        }
    }

    /**
     * An EMPTY collection or map of another kind than its {@code list}, {@code set}, UDT or tuple column
     * is converted to the column's type, as before this change, and not bound raw because the registry returned the column's own codec for
     * it without checking the value (it infers an empty container's Java type from the CQL type). Bound raw, the driver failed
     * to encode it (ClassCastException). Covers the positional loop, the entity insert and batch SP paths, a wrapper's content and
     * a single {@code ?} Map. These assertions failed on an intermediate version of this change and match the earlier code.
     */
    @Test
    public void testEmptyContainerOfAnotherKindIsConvertedToTheColumnType() {
        final DataType listType = DataTypes.listOf(DataTypes.TEXT);
        final DataType setType = DataTypes.setOf(DataTypes.TEXT);

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "c", "id" }, listType, DataTypes.INT)) {
            final Object bound = fixture.bind("UPDATE t SET c = ? WHERE id = ?", new java.util.HashSet<>(), 1)[0];
            assertInstanceOf(List.class, bound);
            assertTrue(((List<?>) bound).isEmpty());
            assertInstanceOf(List.class, fixture.bind("UPDATE t SET c = ? WHERE id = ?", Optional.of(new java.util.HashSet<>()), 1)[0]);
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "c", "id" }, setType, DataTypes.INT)) {
            final Object bound = fixture.bind("UPDATE t SET c = ? WHERE id = ?", new ArrayList<>(), 1)[0];
            assertInstanceOf(java.util.Set.class, bound);
            assertTrue(((java.util.Set<?>) bound).isEmpty());
            assertInstanceOf(java.util.Set.class, fixture.bind("UPDATE t SET c = ? WHERE id = ?", Optional.of(new ArrayList<>()), 1)[0]);
            assertInstanceOf(java.util.Set.class, fixture.bind("UPDATE t SET c = ? WHERE id = ?", Map.of("c", new ArrayList<>(), "id", 1))[0]);
        }

        // Entity insert and batch insert (generated SP values): an empty Set property for a list column, an empty List for a set one.
        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "id", "tags", "labels" }, DataTypes.INT, listType, setType)) {
            final TagsBean bean = new TagsBean();
            bean.setId(1);
            bean.setTags(new java.util.HashSet<>());
            bean.setLabels(new ArrayList<>());

            fixture.binds.clear();
            fixture.executor.insert(bean);
            fixture.executor.batchInsert(List.of(bean), BatchType.LOGGED);
            assertEquals(2, fixture.binds.size());

            for (final Object[] values : fixture.binds) {
                assertInstanceOf(List.class, values[1], Arrays.deepToString(values));
                assertInstanceOf(java.util.Set.class, values[2], Arrays.deepToString(values));
            }
        }

        // A single "?" with an empty Map for a set, list, UDT or tuple column is the (empty) named-parameter container, as before this change.
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("u"))
                .withField(CqlIdentifier.fromInternal("a"), DataTypes.INT)
                .build();

        for (final DataType type : new DataType[] { setType, listType, udt, DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT) }) {
            try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "c" }, type)) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> fixture.bind("UPDATE t SET c = ? WHERE id = 1", new HashMap<>()), type.toString());
                assertTrue(e.getMessage().contains("Missing required parameter"), e.getMessage());
            }
        }
    }

    /**
     * Performance: an array is offered to the registry once per (column type, array class) and a miss is
     * cached, so a codec registered for the array class still applies on every bind, and without one the array is converted on
     * every bind as before this change (a String[] for a text column: its JSON text; an int[] for a list<int> column: the list, without a
     * registry lookup at all).
     */
    @Test
    public void testContainersUseARegisteredCodecAndAreConvertedOtherwiseOnEveryBind() {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix9-array");
        registry.register(new MappingCodec<String, String[]>(TypeCodecs.TEXT, GenericType.of(String[].class)) {
            @Override
            protected String[] innerToOuter(final String value) {
                return new String[] { value };
            }

            @Override
            protected String outerToInner(final String[] value) {
                return String.join(",", value);
            }
        });
        final String query = "UPDATE t SET data = ? WHERE id = ?";
        final String[] array = { "k" };

        try (Fixture fixture = new Fixture(registry, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            for (int i = 0; i < 3; i++) {
                assertTrue(fixture.bind(query, array, 1)[0] == array);
            }
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            for (int i = 0; i < 3; i++) {
                assertEquals("[\"k\"]", fixture.bind(query, array, 1)[0]);
            }
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "nums", "id" }, DataTypes.listOf(DataTypes.INT), DataTypes.INT)) {
            for (int i = 0; i < 3; i++) {
                assertEquals(List.of(1, 2), fixture.bind("UPDATE t SET nums = ? WHERE id = ?", new int[] { 1, 2 }, 1)[0]);
            }
        }

        // The same for a List or Map bound to a text column: a registered codec on every bind, a miss converted on every bind.
        try (Fixture fixture = new Fixture(containerTextRegistry(), new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            for (int i = 0; i < 3; i++) {
                assertEquals(List.of("k"), fixture.bind(query, List.of("k"), 1)[0]);
                assertEquals(Map.of("k", "v"), fixture.bind(query, Map.of("k", "v"), 1)[0]);
            }
        }

        try (Fixture fixture = new Fixture(CodecRegistry.DEFAULT, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            for (int i = 0; i < 3; i++) {
                assertEquals("[\"k\"]", fixture.bind(query, List.of("k"), 1)[0]);
                assertEquals("{\"k\": \"v\"}", fixture.bind(query, Map.of("k", "v"), 1)[0]);
            }
        }
    }

    /**
     * A container value no codec accepts is not remembered: the registry is asked on every bind, so a codec registered
     * after such a miss is used for the next value of the same shape (column type, class, first element class) too. (Misses
     * used to be cached per shape, which made a bind depend on the binds before it.)
     */
    @Test
    @SuppressWarnings({ "rawtypes" })
    public void testContainerCodecMissIsNotRemembered() throws Exception {
        final DefaultCodecRegistry registry = new DefaultCodecRegistry("fix9-miss");
        final String query = "UPDATE t SET data = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(registry, new String[] { "data", "id" }, DataTypes.TEXT, DataTypes.INT)) {
            assertEquals("[\"k\"]", fixture.bind(query, List.of("k"), 1)[0]);

            registry.register(new MappingCodec<String, List>(TypeCodecs.TEXT, GenericType.of(List.class)) {
                @Override
                protected List innerToOuter(final String value) {
                    return List.of(value);
                }

                @Override
                protected String outerToInner(final List value) {
                    return "LIST:" + value;
                }
            });

            assertEquals(List.of("x"), fixture.bind(query, List.of("x"), 1)[0]);
            assertEquals(List.of(1), fixture.bind(query, List.of(1), 1)[0]);
            assertEquals("{\"k\": \"v\"}", fixture.bind(query, Map.of("k", "v"), 1)[0]);
        }
    }
}
