/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.REGISTRY;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.driverRow;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.immediateFuture;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.row;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.rows;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Answers;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.Configuration;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.GettableData;
import com.datastax.driver.core.Metadata;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ProtocolOptions;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.policies.DefaultRetryPolicy;
import com.datastax.driver.mapping.Mapper;
import com.datastax.driver.mapping.MappingManager;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.TestLogging;
import com.landawn.abacus.da.cassandra.CassandraExecutorBase;
import com.landawn.abacus.da.cassandra.CqlMapper;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.Item;
import com.landawn.abacus.da.cassandra.v3.CassandraExecutor.StatementSettings;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.query.condition.Criteria;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;

/**
 * Unit tests for driver 3 {@link CassandraExecutor} covering construction, validation, execution,
 * statement preparation/caching, debug logging, typed-array mapping, and resource lifecycle.
 */
@SuppressWarnings("deprecation")
class CassandraExecutorTest {

    private static volatile CassandraExecutor nestedExecutor;
    private static final List<Object[]> NESTED_BINDS = new CopyOnWriteArrayList<>();

    @BeforeAll
    static void initializeExecutorClass() throws ClassNotFoundException {
        Class.forName(CassandraExecutor.class.getName(), true, CassandraExecutor.class.getClassLoader());
    }

    // ---- Static initialization & row converter registration ----

    @Test
    void registerRowConverterReturnsWhenTheDriverRowClassIsAbsent() throws Exception {
        final Method register = CassandraExecutor.class.getDeclaredMethod("registerRowConverter", String.class, BiFunction.class);
        register.setAccessible(true);
        final BiFunction<Row, Class<?>, Object> converter = (r, type) -> r;

        assertNull(register.invoke(null, "com.landawn.abacus.da.cassandra.v3.NoSuchDriverRow", converter));
    }

    @Test
    void nConvertMapsADriverRowAsToListDoes() throws Exception {
        final Row row = driverRow(new String[] { "name", "age" }, new DataType[] { DataType.text(), DataType.cint() },
                TypeCodec.varchar().serialize("Ada", ProtocolVersion.V4), TypeCodec.cint().serialize(36, ProtocolVersion.V4));
        final Row oneColumn = driverRow(new String[] { "age" }, new DataType[] { DataType.cint() }, TypeCodec.cint().serialize(36, ProtocolVersion.V4));

        assertAll(() -> assertEquals("com.datastax.driver.core.ArrayBackedRow", row.getClass().getName()), () -> {
            final Person person = N.convert(row, Person.class);
            assertEquals("Ada", person.getName());
            assertEquals(36, person.getAge());
        }, () -> assertEquals(Map.of("name", "Ada", "age", 36), N.convert(row, Map.class)),
                () -> assertArrayEquals(new Object[] { "Ada", 36 }, N.convert(row, Object[].class)),
                () -> assertArrayEquals(new String[] { "Ada", "36" }, N.convert(row, String[].class)),
                () -> assertEquals(List.of("Ada", 36), N.convert(row, List.class)), () -> assertEquals(36L, N.convert(oneColumn, Long.class)),
                () -> assertEquals(36, (int) N.convert(oneColumn, int.class)), () -> assertEquals("36", N.convert(oneColumn, String.class)), () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> N.convert(row, String.class)).getMessage().contains("Column count must be 1")));
    }

    @Test
    void nConvertToARowSupertypeAndTheExecutorsRowMappingAreUnaffected() throws Exception {
        final Row row = driverRow(new String[] { "name", "age" }, new DataType[] { DataType.text(), DataType.cint() },
                TypeCodec.varchar().serialize("Ada", ProtocolVersion.V4), TypeCodec.cint().serialize(36, ProtocolVersion.V4));

        assertAll(() -> assertSame(row, N.convert(row, Object.class)), () -> assertSame(row, N.convert(row, Row.class)),
                () -> assertSame(row, N.convert(row, row.getClass())), () -> {
                    final Person person = CassandraExecutor.toEntity(row, Person.class);
                    assertEquals("Ada", person.getName());
                    assertEquals(36, person.getAge());
                }, () -> assertEquals(Map.of("name", "Ada", "age", 36), CassandraExecutor.toMap(row)));
    }

    // ---- Construction, validation, cluster/session/mapper ----

    @Test
    void constructorRejectsNullSession() {
        assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor(null));
    }

    @Test
    void syncNullRequiredArgumentsThrowIllegalArgumentException() {
        final Session session = mock(Session.class);
        final Cluster cluster = mock(Cluster.class);
        final Configuration configuration = mock(Configuration.class);
        final ProtocolOptions protocolOptions = mock(ProtocolOptions.class);
        when(session.getCluster()).thenReturn(cluster);
        when(cluster.getConfiguration()).thenReturn(configuration);
        when(configuration.getCodecRegistry()).thenReturn(mock(CodecRegistry.class));
        when(configuration.getProtocolOptions()).thenReturn(protocolOptions);
        when(protocolOptions.getProtocolVersion()).thenReturn(ProtocolVersion.V4);

        final CassandraExecutor executor = new CassandraExecutor(session);

        assertThrows(IllegalArgumentException.class, () -> new CassandraExecutor(null, null, null, null));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.extractData((ResultSet) null));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.extractData((ResultSet) null, Map.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList((ResultSet) null, Map.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity((Row) null, Object.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap((Row) null));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.registerTypeCodec((CodecRegistry) null, Map.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.registerTypeCodec(mock(CodecRegistry.class), null));
        assertThrows(IllegalArgumentException.class, () -> executor.registerTypeCodec(null));
        assertThrows(IllegalArgumentException.class, () -> executor.mapper(null));
        assertThrows(IllegalArgumentException.class, () -> executor.execute((Statement) null));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create((UserType) null, Map.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create((Cluster) null, "ks", "udt", Map.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(cluster, null, "udt", Map.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(cluster, "ks", null, Map.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(cluster, "ks", "udt", null));
    }

    @Test
    void nullTargetClassArgumentsThrowIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(mock(Row.class), (Class<Object>) null));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(mock(ResultSet.class), (Class<Object>) null));

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.findFirst((Class<Object>) null, "SELECT * FROM t"));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.queryForSingleValue((Class<Object>) null, "SELECT id FROM t"));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.queryForSingleNonNull((Class<Object>) null, "SELECT id FROM t"));
        }
    }

    @Test
    void nullFunctionalInterfaceArgumentsThrowIllegalArgumentException() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap((Row) null, null));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap(mock(Row.class), null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.stream("SELECT * FROM t", (BiFunction<ColumnDefinitions, Row, Object>) null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.stream((Statement) null, (BiFunction<ColumnDefinitions, Row, Object>) null));
        }
    }

    @Test
    void requiredHelperArgumentsFailBeforeDriverOrRowAccess() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Row row = mock(Row.class);

            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepare(null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.bind(null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.fetchOnlyOne(null, null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.readFirstColumn(null, String.class));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.readFirstColumn(row, null));
            assertTrue(
                    assertThrows(IllegalArgumentException.class, () -> fixture.executor.toList(null, (ResultSet) null)).getMessage().contains("targetClass"));

            verify(fixture.session, never()).prepare((String) null);
            verify(row, never()).getObject(0);
        }
    }

    @Test
    void nullStatementRetainsNoOpBehaviorUntilASettingIsApplied() {
        try (CassandraTestFixture defaults = new CassandraTestFixture((StatementSettings) null);
             CassandraTestFixture empty = new CassandraTestFixture(new StatementSettings());
             CassandraTestFixture configured = new CassandraTestFixture(new StatementSettings().traceQuery(true))) {
            defaults.executor.configStatement(null);
            empty.executor.configStatement(null);
            assertTrue(assertThrows(IllegalArgumentException.class, () -> configured.executor.configStatement(null)).getMessage().contains("stmt"));
        }
    }

    @Test
    void emptyResultStillAcceptsAnUnspecifiedMappingClass() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final ResultSet resultSet = mock(ResultSet.class);
            assertNull(fixture.executor.fetchOnlyOne(null, resultSet));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void returnsTheManagersMapperForTheRequestedType() {
        final Mapper<MappedRecord> mapper = mock(Mapper.class);
        try (var managers = mockConstruction(MappingManager.class, (manager, context) -> when(manager.mapper(MappedRecord.class)).thenReturn(mapper));
             CassandraTestFixture driver = new CassandraTestFixture()) {
            assertSame(mapper, driver.executor.mapper(MappedRecord.class));
            assertEquals(1, managers.constructed().size());
        }
    }

    @Test
    void mapperReportsAMissingKeyspaceNamedOnTheTable() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Metadata metadata = mock(Metadata.class);
            when(fixture.cluster.getMetadata()).thenReturn(metadata);

            final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () -> fixture.executor.mapper(MissingKeyspaceItem.class));

            assertEquals("Keyspace line_ks does not exist", exception.getMessage());
        }
    }

    @Test
    void executeOverloadsReturnTheDriversResultAndExposeOwnedCluster() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint());
            final ResultSet result = mock(ResultSet.class);
            when(fixture.session.execute(any(Statement.class))).thenReturn(result);
            assertSame(fixture.cluster, fixture.executor.cluster());
            assertSame(result, fixture.executor.execute("SELECT * FROM items"));
            assertSame(result, fixture.executor.execute("SELECT * FROM items", Map.of()));
            final SimpleStatement direct = new SimpleStatement("SELECT * FROM items");
            assertSame(result, fixture.executor.execute(direct));
            verify(fixture.session).execute(direct);
        }
    }

    // ---- Query, CRUD, streaming, execution & typed-array mapping ----

    @Test
    void gettRejectsConditionWithItsOwnLimit() {
        final Condition limited = Criteria.builder().where(Filters.eq("accountId", 7L)).limit(5).build();

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            assertThrows(IllegalStateException.class, () -> fixture.executor.gett(LimitAccount.class, null, limited));
            verify(fixture.session, never()).prepare(anyString());
            verify(fixture.session, never()).execute(any(Statement.class));
        }
    }

    @Test
    void defaultMapQueriesKeepProjectionOrderAndNulls() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Row source = row(new String[] { "z", "a" }, 3, null);
            when(fixture.session.execute(any(Statement.class))).thenAnswer(invocation -> {
                final ResultSet rs = result(source);
                when(rs.one()).thenReturn(source);
                return rs;
            });

            final String query = "SELECT z, a FROM t";
            final var first = fixture.executor.findFirst(query).orElseThrow();
            final var listed = fixture.executor.list(query).getFirst();
            for (final var properties : List.of(first, listed)) {
                assertEquals(List.of("z", "a"), List.copyOf(properties.keySet()));
                assertEquals(3, properties.get("z"));
                assertNull(properties.get("a"));
            }
        }
    }

    @Test
    void reentrantBindCallbackSeesClearedPositionalSpFlag() throws Exception {
        final Method isPositional = CassandraExecutorBase.class.getDeclaredMethod("isPositionalSpParameters");
        isPositional.setAccessible(true);
        final AtomicReference<Boolean> flagInsideBind = new AtomicReference<>();
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.list(DataType.text()), "tags");
            when(fixture.prepared.bind(any(Object[].class))).thenAnswer(inv -> {
                flagInsideBind.set((Boolean) isPositional.invoke(null));
                return mock(BoundStatement.class);
            });
            final ResultSet rs = mock(ResultSet.class);
            when(rs.iterator()).thenReturn(Collections.emptyIterator());
            when(fixture.session.execute(any(Statement.class))).thenReturn(rs);

            fixture.executor.exists(SpEntity.class, Filters.eq("tags", List.of("a", "b")));
            assertEquals(Boolean.FALSE, flagInsideBind.get());
            assertFalse((Boolean) isPositional.invoke(null));
        }
    }

    @Test
    void rowMappingOfConditionQueriesRunsOutsideThePositionalSpScope() {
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
        when(rows.one()).thenAnswer(inv -> row(new String[] { "id", "name" }, 1, "x"));
        final ResultSet values = mock(ResultSet.class);
        when(values.one()).thenAnswer(inv -> row(new String[] { "name" }, "{\"id\": 2, \"name\": \"y\"}"));
        final AtomicReference<ResultSet> result = new AtomicReference<>(rows);
        when(session.execute(any(Statement.class))).thenAnswer(inv -> result.get());

        final CassandraExecutor executor = new CassandraExecutor(session, null);

        try {
            nestedExecutor = executor;
            NESTED_BINDS.clear();

            assertEquals("x", executor.findFirst(ScopeProbe.class, Filters.eq("id", 1)).get().getName());
            assertEquals(1, NESTED_BINDS.size());
            assertArrayEquals(new Object[] { 1, 2 }, NESTED_BINDS.get(0));

            NESTED_BINDS.clear();
            assertEquals("x", executor.findFirst(ScopeProbe.class, List.of("id", "name"), Filters.eq("id", 1)).get().getName());
            assertArrayEquals(new Object[] { 1, 2 }, NESTED_BINDS.get(0));

            result.set(values);
            NESTED_BINDS.clear();
            assertEquals("y", executor.queryForSingleValue(ScopeProbe.class, ScopeProbe.class, "name", Filters.eq("id", 1)).get().getName());
            assertArrayEquals(new Object[] { 1, 2 }, NESTED_BINDS.get(0));

            NESTED_BINDS.clear();
            assertEquals("y", executor.queryForSingleNonNull(ScopeProbe.class, ScopeProbe.class, "name", Filters.eq("id", 1)).get().getName());
            assertArrayEquals(new Object[] { 1, 2 }, NESTED_BINDS.get(0));
        } finally {
            nestedExecutor = null;
            executor.close();
        }
    }

    @Test
    void rawRowTargetShortCircuitsOnMultiColumnRowsSyncAndAsync() throws Exception {
        final String[] colNames = { "id", "name" };
        final DataType[] colTypes = { DataType.cint(), DataType.text() };

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.cint(), "id");
            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> rows(colNames, colTypes, new Object[][] { { 1, "Ada" } }));

            final Row onlyOne = fixture.executor.findFirst(Row.class, "SELECT id, name FROM users WHERE id = ?", 1).orElseThrow();
            assertEquals(1, onlyOne.getObject(0));
            assertEquals("Ada", onlyOne.getObject(1));

            try (Stream<Row> rowStream = fixture.executor.stream(Row.class, "SELECT id, name FROM users WHERE id = ?", 1)) {
                final List<Row> streamed = rowStream.toList();
                assertEquals(1, streamed.size());
                assertEquals("Ada", streamed.get(0).getObject(1));
            }

            final ResultSet multiRs = rows(colNames, colTypes, new Object[][] { { 2, "Grace" } });
            final List<Row> listed = CassandraExecutor.toList(multiRs, Row.class);
            assertEquals(1, listed.size());
            assertEquals(2, listed.get(0).getObject(0));

            final ResultSet asyncRs = rows(colNames, colTypes, new Object[][] { { 3, "Linus" } });
            final ResultSetFuture rsFuture = immediateFuture(asyncRs);
            when(fixture.session.executeAsync(any(Statement.class))).thenReturn(rsFuture);

            final Row foundAsync = fixture.executor.async().findFirst(Row.class, "SELECT id, name FROM users WHERE id = ?", 3).get().orElseThrow();
            assertEquals(3, foundAsync.getObject(0));
            assertEquals("Linus", foundAsync.getObject(1));
        }
    }

    @Test
    void objectTargetIsTheRawRowForFindFirstListAndStream() {
        final String[] oneName = { "id" };
        final DataType[] oneType = { DataType.cint() };
        final String[] twoNames = { "id", "name" };
        final DataType[] twoTypes = { DataType.cint(), DataType.text() };

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.cint(), "id");
            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> rows(oneName, oneType, new Object[][] { { 1 } }));

            final Object single = fixture.executor.findFirst(Object.class, "SELECT id FROM users WHERE id = ?", 1).orElseThrow();
            assertInstanceOf(Row.class, single);
            assertEquals(1, ((Row) single).getObject(0));

            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> rows(twoNames, twoTypes, new Object[][] { { 2, "Grace" } }));

            final Object wide = fixture.executor.findFirst(Object.class, "SELECT id, name FROM users WHERE id = ?", 2).orElseThrow();
            assertInstanceOf(Row.class, wide);
            assertEquals("Grace", ((Row) wide).getObject(1));

            final List<Object> listed = fixture.executor.list(Object.class, "SELECT id, name FROM users WHERE id = ?", 2);
            assertEquals(1, listed.size());
            assertInstanceOf(Row.class, listed.get(0));

            try (Stream<Object> rowStream = fixture.executor.stream(Object.class, "SELECT id, name FROM users WHERE id = ?", 2)) {
                final List<Object> streamed = rowStream.toList();
                assertEquals(1, streamed.size());
                assertInstanceOf(Row.class, streamed.get(0));
                assertEquals(2, ((Row) streamed.get(0)).getObject(0));
            }
        }
    }

    @Test
    void executeWithNullMapRejectsParameterizedQuerySyncAndAsync() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text(), "id");
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute("DELETE FROM t WHERE id = :id", (Map<String, Object>) null));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.async().execute("DELETE FROM t WHERE id = :id", (Map<String, Object>) null));
            assertTrue(fixture.values.isEmpty());
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text());
            when(fixture.prepared.bind()).thenReturn(mock(BoundStatement.class));
            final ResultSet rs = mock(ResultSet.class);
            when(rs.iterator()).thenReturn(Collections.emptyIterator());
            when(fixture.session.execute(any(Statement.class))).thenReturn(rs);
            fixture.executor.execute("SELECT * FROM t", (Map<String, Object>) null);
            verify(fixture.session, times(1)).execute(any(Statement.class));
        }
    }

    @Test
    void toListMapsNestedRowsToTypedArrayComponentsAndPreservesUntypedShape() {
        final Row outer = row(new String[] { "nested" }, row(new String[] { "first", "second" }, 7L, 8L));

        final List<String[][]> typed = CassandraExecutor.toList(result(outer), String[][].class);
        assertEquals(1, typed.size());
        assertEquals(1, typed.getFirst().length);
        assertArrayEquals(new String[] { "7", "8" }, typed.getFirst()[0]);

        final List<Object[]> untyped = CassandraExecutor.toList(result(outer), Object[].class);
        assertEquals(1, untyped.size());
        assertArrayEquals(new Object[] { 7L, 8L }, (Object[]) untyped.getFirst()[0]);
    }

    @Test
    void toEntityMapsNestedRowToTypedArrayProperty() {
        final Row outer = row(new String[] { "nested" }, row(new String[] { "first", "second" }, 7L, 8L));

        final TypedArrayBean bean = CassandraExecutor.toEntity(outer, TypedArrayBean.class);

        assertArrayEquals(new String[] { "7", "8" }, bean.getNested());
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 2 })
    void toListPreservesNestedRowsAssignableToArrayComponents(final int columnCount) {
        final Row child = columnCount == 1 ? row(new String[] { "name" }, "Ada") : row(new String[] { "first", "second" }, 7L, 8L);
        final Row outer = row(new String[] { "nested" }, child);

        final Row[] rows = CassandraExecutor.toList(result(outer), Row[].class).getFirst();
        final GettableData[] data = CassandraExecutor.toList(result(outer), GettableData[].class).getFirst();

        assertEquals(1, rows.length);
        assertSame(child, rows[0]);
        assertEquals(1, data.length);
        assertSame(child, data[0]);
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 2 })
    void toEntityPreservesNestedRowsAssignableToArrayProperties(final int columnCount) {
        final Row child = columnCount == 1 ? row(new String[] { "name" }, "Ada") : row(new String[] { "first", "second" }, 7L, 8L);
        final Row elements = row(new String[] { "element" }, child);
        final Row outer = row(new String[] { "rows", "data" }, elements, elements);

        final RowArrayBean bean = CassandraExecutor.toEntity(outer, RowArrayBean.class);

        assertEquals(1, bean.getRows().length);
        assertSame(child, bean.getRows()[0]);
        assertEquals(1, bean.getData().length);
        assertSame(child, bean.getData()[0]);
    }

    @Test
    void typedArrayRowTargetConvertsColumnValuesToComponentType() {
        final ColumnDefinitions cols = mock(ColumnDefinitions.class);
        when(cols.size()).thenReturn(2);
        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(cols);
        when(row.getObject(0)).thenReturn(1);
        when(row.getObject(1)).thenReturn(null);
        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getColumnDefinitions()).thenReturn(cols);
        when(resultSet.iterator()).thenAnswer(invocation -> List.of(row).iterator());

        final List<String[]> strings = CassandraExecutor.toList(resultSet, String[].class);
        assertEquals(1, strings.size());
        assertEquals(Arrays.asList("1", null), Arrays.asList(strings.get(0)));
        assertEquals(Arrays.asList(1, null), Arrays.asList(CassandraExecutor.toList(resultSet, Object[].class).get(0)));

        when(resultSet.one()).thenReturn(row);
        when(resultSet.isExhausted()).thenReturn(true);
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final Long[] longs = fixture.executor.fetchOnlyOne(Long[].class, resultSet);
            assertEquals(Arrays.asList(1L, null), Arrays.asList(longs));
        }
    }

    @Test
    void rawRowMapperReturnsTheDriverRowWithoutReadingAnyColumns() throws Exception {
        final Method factory = CassandraExecutor.class.getDeclaredMethod("createRowMapper", Class.class, ColumnDefinitions.class);
        factory.setAccessible(true);
        final Row row = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);

        for (final Class<?> target : List.of(Row.class, Object.class)) {
            @SuppressWarnings("unchecked")
            final Function<Row, ?> mapper = (Function<Row, ?>) factory.invoke(null, target, columns);
            assertSame(row, mapper.apply(row));
        }
        verifyNoInteractions(row, columns);
    }

    @Test
    void readRowOfANullRowReturnsTheTargetDefault() throws Exception {
        final Method readRow = CassandraExecutor.class.getDeclaredMethod("readRow", Row.class, Class.class);
        readRow.setAccessible(true);

        assertNull(readRow.invoke(null, null, String.class));
        assertEquals(0, readRow.invoke(null, null, int.class));
    }

    @Test
    void createRowMapperRejectsNullBiFunctionAndNullRows() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            assertAll(
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> fixture.executor.createRowMapper((BiFunction<ColumnDefinitions, Row, Object>) null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.createRowMapper(Row.class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.createRowMapper(Object[].class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.createRowMapper(List.class).apply(null)),
                    () -> assertThrows(IllegalArgumentException.class, () -> fixture.executor.createRowMapper(String.class).apply(null)));
        }
    }

    // ---- Statement preparation, parameter binding, CQL caching & debug logging ----

    @ParameterizedTest(name = "{0}")
    @MethodSource("parameters")
    void parameterContainersBindInColumnOrderWithoutChangingCallerValues(final String scenario, final Object input, final Object[] expected) {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint(), "id", "value");
            final Object[] snapshot = input instanceof Object[] array ? array.clone() : null;
            fixture.executor.prepareStatement("SELECT * FROM items WHERE id=? AND value=?", input);
            assertArrayEquals(expected, fixture.values.getFirst());
            if (snapshot != null) {
                assertArrayEquals(snapshot, (Object[]) input);
            }
        }
    }

    static java.util.stream.Stream<Arguments> parameters() {
        final Map<String, Object> nullValue = new LinkedHashMap<>();
        nullValue.put("id", 1L);
        nullValue.put("value", null);
        return java.util.stream.Stream.of(Arguments.of("array with conversion", new Object[] { 1, 2 }, new Object[] { 1L, 2L }),
                Arguments.of("list with conversion", List.of(1, 2), new Object[] { 1L, 2L }),
                Arguments.of("named map", Map.of("value", 2L, "id", 1L), new Object[] { 1L, 2L }),
                Arguments.of("explicit null", nullValue, new Object[] { 1L, null }), Arguments.of("bean properties", new Item(1, 2), new Object[] { 1L, 2L }));
    }

    @Test
    void singleParameterAcceptsNullAndUnwrapsOneElementContainers() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint(), "id");
            fixture.executor.prepareStatement("SELECT * FROM items WHERE id=?", (Object) null);
            fixture.executor.prepareStatement("SELECT * FROM items WHERE id=?", Collections.singletonList(null));
            fixture.executor.prepareStatement("SELECT * FROM items WHERE id=?", (Object) new Object[] { 7 });
            assertArrayEquals(new Object[] { null }, fixture.values.get(0));
            assertArrayEquals(new Object[] { null }, fixture.values.get(1));
            assertArrayEquals(new Object[] { 7L }, fixture.values.get(2));
        }
    }

    @Test
    void missingAndExcessParametersAreRejectedBeforeBinding() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint(), "id", "value");
            final String sql = "SELECT * FROM items WHERE id=? AND value=?";
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(sql));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(sql, Map.of("id", 1L)));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(sql, 1L));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(sql, 1L, 2L, 3L));
            assertTrue(fixture.values.isEmpty());
        }
    }

    @Test
    void invalidColumnMetadataReportsTheMissingParameterIndex() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint(), "id", null);
            final String sql = "SELECT * FROM items WHERE id=? AND value=?";
            for (final Object input : List.of(Map.of("id", 1L), new Item(1, 2))) {
                final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(sql, input));
                assertTrue(error.getMessage().contains("index 1"), error.getMessage());
            }
            assertTrue(fixture.values.isEmpty());
        }
    }

    @Test
    void parameterlessQueriesAcceptEmptyContainersButRejectActualValues() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint());
            final String sql = "SELECT * FROM items";
            for (final Object input : List.of(List.of(), Map.of(), new HashMap<>(), new Object[0])) {
                final Statement stmt = fixture.executor.prepareStatement(sql, input);
                assertSame(fixture.statements.getLast(), stmt);
                assertEquals(0, fixture.values.getLast().length);
            }
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(sql, Map.of("a", 1)));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(sql, List.of(1)));
            final IllegalArgumentException scalarFailure = assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(sql, 1L));
            assertTrue(scalarFailure.getMessage().contains("expected 0 but got 1"), scalarFailure.getMessage());
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(sql, 1, 2));
            assertEquals(4, fixture.values.size());
        }
    }

    @Test
    void typedParameterArraysAreConvertedIntoAnObjectArrayCopy() {
        final String query = "UPDATE t SET a = ?, b = ? WHERE k = 1";

        try (Fixture fixture = new Fixture(REGISTRY, new String[] { "a", "b" }, DataType.bigint(), DataType.timestamp())) {
            final Integer[] integers = { 1, 2 };
            assertArrayEquals(new Object[] { 1L, new Date(2) }, fixture.bind(query, (Object[]) integers));
            assertArrayEquals(new Integer[] { 1, 2 }, integers);
        }

        try (Fixture fixture = new Fixture(REGISTRY, new String[] { "a", "b" }, DataType.bigint(), DataType.bigint())) {
            final String[] strings = { "1", "5" };
            assertArrayEquals(new Object[] { 1L, 5L }, fixture.bind(query, (Object[]) strings));
            assertArrayEquals(new Object[] { 1L, 5L }, fixture.bind(query, new Object[] { strings }));
            assertArrayEquals(new String[] { "1", "5" }, strings);
            assertArrayEquals(new Object[] { 1L, 5L }, fixture.bind(query, "1", "5"));
            assertArrayEquals(new Object[] { 1L, 5L }, fixture.bind(query, List.of("1", "5")));
        }

        try (Fixture fixture = Fixture.single(REGISTRY, DataType.list(DataType.cint()))) {
            assertEquals(List.of(1), fixture.bind("UPDATE t SET c = ?", (Object) new Integer[] { 1 })[0]);
        }
    }

    @Test
    void singleValueTypeParameterWithGettersIsBoundAsValueNotBean() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.timestamp(), "ts");
            final Calendar calendar = Calendar.getInstance();
            calendar.setTimeInMillis(1_600_000_000_000L);

            fixture.executor.prepareStatement("SELECT * FROM events WHERE ts = ?", calendar);

            assertEquals(1, fixture.values.getFirst().length);
            assertEquals(new Date(1_600_000_000_000L), fixture.values.getFirst()[0]);
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.cint(), "id");
            final IdBean bean = new IdBean();
            bean.setId(3);
            fixture.executor.prepareStatement("SELECT * FROM events WHERE id = ?", bean);
            assertArrayEquals(new Object[] { 3 }, fixture.values.getFirst());
        }
    }

    @Test
    void valueTypeParametersWithGettersAreBoundAsValues() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.timestamp(), "ts");
            final GregorianCalendar calendarSubclass = new GregorianCalendar() {
            };
            calendarSubclass.setTimeInMillis(1_600_000_000_000L);
            fixture.executor.prepareStatement("SELECT * FROM events WHERE ts = ?", calendarSubclass);
            assertArrayEquals(new Object[] { new Date(1_600_000_000_000L) }, fixture.values.getFirst());
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.blob(), "a", "b");
            final String twoBlobs = "SELECT * FROM blobs WHERE a = ? AND b = ?";

            for (final ByteBuffer buffer : List.of(ByteBuffer.wrap(new byte[] { 1 }), ByteBuffer.allocateDirect(1))) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(twoBlobs, buffer));
                assertTrue(e.getMessage().startsWith("Not enough parameters for parameterized query: expected 2 but got 1"), e.getMessage());
            }
        }
    }

    @Test
    void entityParameterBindingResolvesColumnAnnotatedProperty() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.columns.size()).thenReturn(2);
            when(fixture.columns.getType(0)).thenReturn(DataType.bigint());
            when(fixture.columns.getName(0)).thenReturn("id");
            when(fixture.columns.getType(1)).thenReturn(DataType.cint());
            when(fixture.columns.getName(1)).thenReturn("cnt");

            final RenamedColumnEntity entity = new RenamedColumnEntity();
            entity.setId(7L);
            entity.setOrderCount(3);
            final String query = "INSERT INTO renamed_columns (id, cnt) VALUES (?, ?)";

            fixture.executor.prepareStatement(query, entity);
            assertArrayEquals(new Object[] { 7L, 3 }, fixture.values.getFirst());

            when(fixture.columns.getName(1)).thenReturn("no_such_column");
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement(query, entity));
            assertTrue(ex.getMessage().contains("no_such_column"), ex.getMessage());
        }
    }

    @Test
    void beanParameterWithFieldOnlyPropertiesIsBound() {
        final FieldOnlyBean bean = new FieldOnlyBean();
        bean.id = "7";
        bean.addr = "10.0.0.1";

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text(), "id", "addr");
            when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

            fixture.executor.execute("INSERT INTO t (id, addr) VALUES (?, ?)", bean);

            assertArrayEquals(new Object[] { "7", "10.0.0.1" }, fixture.values.get(0));
        }
    }

    @Test
    void fieldOnlyBeanBindsNamedMarkersColumnNamesAndKeepsGetterBeans() {
        final ColumnFieldBean bean = new ColumnFieldBean();
        bean.addr = "x";
        bean.b = 7L;
        bean.name = "Ada";

        assertAll(() -> {
            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                fixture.columns(DataType.text(), "addr", "b");
                when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

                fixture.executor.execute("SELECT * FROM t WHERE addr = :addr AND b = :b", bean);
                assertArrayEquals(new Object[] { "x", "7" }, fixture.values.get(0));
            }
        }, () -> {
            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                fixture.columns(DataType.text(), "user_name");
                when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

                fixture.executor.execute("SELECT * FROM t WHERE user_name = :user_name", bean);
                fixture.executor.execute("SELECT * FROM t WHERE user_name = ?", bean);
                assertArrayEquals(new Object[] { "Ada" }, fixture.values.get(0));
                assertArrayEquals(new Object[] { "Ada" }, fixture.values.get(1));
            }
        }, () -> {
            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                fixture.columns(DataType.text(), "addr", "c");

                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> fixture.executor.execute("SELECT * FROM t WHERE addr = :addr AND c = :c", bean));
                assertEquals("Missing required parameter: 'c'", e.getMessage());
            }
        }, () -> {
            final GetterBean getterBean = new GetterBean();
            getterBean.setA("y");
            getterBean.setB(8L);

            try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                fixture.columns(DataType.text(), "a", "b");
                when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

                fixture.executor.execute("SELECT * FROM t WHERE a = :a AND b = :b", getterBean);
                assertArrayEquals(new Object[] { "y", "8" }, fixture.values.get(0));
            }
        });
    }

    @Test
    void getterBackedPropertyAliasIsNotBoundThroughItsField() {
        final AliasBean bean = new AliasBean();
        bean.setName("ada");

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text(), "name");
            when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.execute("SELECT * FROM t WHERE name = :nm", bean));
            assertEquals("Missing required parameter: 'nm'", e.getMessage());

            fixture.executor.execute("SELECT * FROM t WHERE name = :name", bean);
            assertArrayEquals(new Object[] { "ADA" }, fixture.values.get(0));
        }
    }

    @Test
    void acronymGetterBackedPropertyIsNotBoundThroughItsField() {
        final AcronymBean bean = new AcronymBean();
        bean.setID("id1");
        bean.setURL("http://x");

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text(), "v");
            when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

            assertAll(
                    () -> assertEquals("Missing required parameter: 'theId'",
                            assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute("SELECT * FROM t WHERE v = :theId", bean))
                                    .getMessage()),
                    () -> assertEquals("Missing required parameter: 'link'",
                            assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute("SELECT * FROM t WHERE v = :link", bean)).getMessage()),
                    () -> {
                        fixture.values.clear();
                        fixture.executor.execute("SELECT * FROM t WHERE v = :URL", bean);
                        fixture.executor.execute("SELECT * FROM t WHERE v = :getURL", bean);
                        fixture.executor.execute("SELECT * FROM t WHERE v = :ID", bean);
                        assertArrayEquals(new Object[] { "HTTP://X" }, fixture.values.get(0));
                        assertArrayEquals(new Object[] { "HTTP://X" }, fixture.values.get(1));
                        assertArrayEquals(new Object[] { "ID1" }, fixture.values.get(2));
                    });
        }
    }

    @Test
    void exactCaseFieldOnlyPropertyWinsOverCaseInsensitiveGetter() {
        final CaseSiblingBean bean = new CaseSiblingBean();
        bean.ID = "field";
        bean.setId("x");

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text(), "a", "b");
            when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            fixture.executor.execute("SELECT * FROM t WHERE a = :ID AND b = :id", bean);
            fixture.columns(DataType.text(), "id");
            fixture.executor.execute("SELECT * FROM t WHERE id = ?", bean);

            assertAll(() -> assertArrayEquals(new Object[] { "field", "x-getter" }, fixture.values.get(0)),
                    () -> assertArrayEquals(new Object[] { "x-getter" }, fixture.values.get(1)));
        }
    }

    @Test
    void fieldOnlyPropertyShadowedByPrefixedGetterIsBound() {
        final PrefixShadowBean bean = new PrefixShadowBean();
        bean.setActive("getter");
        bean.setChildren(3L);
        bean.isActive = "field";
        bean.hasChildren = "kids";

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text(), "isactive", "active");
            when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

            fixture.executor.execute("SELECT * FROM t WHERE isactive = :isActive AND active = :active", bean);
            fixture.executor.execute("SELECT * FROM t WHERE isactive = ? AND active = ?", bean);
            fixture.columns(DataType.text(), "haschildren", "children");
            fixture.executor.execute("SELECT * FROM t WHERE haschildren = ? AND children = ?", bean);

            assertAll(() -> assertArrayEquals(new Object[] { "field", "getter" }, fixture.values.get(0)),
                    () -> assertArrayEquals(new Object[] { "field", "getter" }, fixture.values.get(1)),
                    () -> assertArrayEquals(new Object[] { "kids", "3" }, fixture.values.get(2)));
        }
    }

    @Test
    void columnNameOfFieldOnlyPropertyShadowedByGetterIsTypedAndBoundByThatProperty() {
        final String[] names = { "active_flag", "ident", "active", "id" };
        final Row row = row(names, 5L, 6L, 7L, 8L);

        final Dataset dataset = CassandraExecutor.extractData(result(row), ColumnShadowBean.class);
        final ColumnShadowBean entity = CassandraExecutor.toEntity(row, ColumnShadowBean.class);

        final ColumnShadowBean bean = new ColumnShadowBean();
        bean.isActive = "field";
        bean.ID = "fid";
        bean.setActive(42);
        bean.setId(43);

        assertAll(() -> assertEquals("5", dataset.getColumn("active_flag").get(0)),
                () -> assertEquals(entity.isActive, dataset.getColumn("active_flag").get(0)), () -> assertEquals("6", dataset.getColumn("ident").get(0)),
                () -> assertEquals(entity.ID, dataset.getColumn("ident").get(0)), () -> assertEquals(7, dataset.getColumn("active").get(0)),
                () -> assertEquals(entity.getActive(), dataset.getColumn("active").get(0)), () -> assertEquals(8, dataset.getColumn("id").get(0)),
                () -> assertEquals(entity.getId(), dataset.getColumn("id").get(0)), () -> {
                    try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                        fixture.columns(DataType.text(), names);
                        when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

                        fixture.executor.execute("SELECT * FROM t WHERE active_flag = :active_flag AND ident = :ident AND active = :active AND id = :id", bean);
                        fixture.executor.execute("SELECT * FROM t WHERE active_flag = ? AND ident = ? AND active = ? AND id = ?", bean);

                        assertAll(() -> assertArrayEquals(new Object[] { "field", "fid", "42", "43" }, fixture.values.get(0)),
                                () -> assertArrayEquals(new Object[] { "field", "fid", "42", "43" }, fixture.values.get(1)));
                    }
                });
    }

    @Test
    void propertyNamedAfterTheColumnWinsOverTheColumnNameOfAFieldOnlyProperty() {
        final String[] names = { "active_flag", "active" };
        final Row row = row(names, 5L, 7L);

        final Dataset dataset = CassandraExecutor.extractData(result(row), ColumnAndNameBean.class);
        final ColumnAndNameBean entity = CassandraExecutor.toEntity(row, ColumnAndNameBean.class);

        final ColumnAndNameBean bean = new ColumnAndNameBean();
        bean.isActive = "field";
        bean.active_flag = 9L;
        bean.setActive(42);

        assertAll(() -> assertEquals(5L, dataset.getColumn("active_flag").get(0)),
                () -> assertEquals(entity.active_flag, dataset.getColumn("active_flag").get(0)), () -> assertNull(entity.isActive),
                () -> assertEquals(7, dataset.getColumn("active").get(0)), () -> {
                    try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                        fixture.columns(DataType.text(), names);
                        when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

                        fixture.executor.execute("SELECT * FROM t WHERE active_flag = :active_flag AND active = :active", bean);
                        fixture.executor.execute("SELECT * FROM t WHERE active_flag = ? AND active = ?", bean);

                        assertAll(() -> assertArrayEquals(new Object[] { "9", "42" }, fixture.values.get(0)),
                                () -> assertArrayEquals(new Object[] { "9", "42" }, fixture.values.get(1)));
                    }
                });
    }

    @Test
    void exactNameFieldOnlyPropertyWinsOverAcronymGetterOfTheSameDerivedName() {
        final String[] names = { "url", "URL" };
        final Row row = row(names, 5L, 6L);

        final Dataset dataset = CassandraExecutor.extractData(result(row), AcronymSiblingBean.class);
        final AcronymSiblingBean entity = CassandraExecutor.toEntity(row, AcronymSiblingBean.class);

        final AcronymSiblingBean bean = new AcronymSiblingBean();
        bean.url = "field";
        bean.setURL(42L);

        assertAll(() -> assertEquals("5", dataset.getColumn("url").get(0)), () -> assertEquals(entity.url, dataset.getColumn("url").get(0)),
                () -> assertEquals(6L, dataset.getColumn("URL").get(0)), () -> assertEquals(entity.getURL(), dataset.getColumn("URL").get(0)), () -> {
                    try (CassandraTestFixture fixture = new CassandraTestFixture()) {
                        fixture.columns(DataType.text(), names);
                        when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

                        fixture.executor.execute("SELECT * FROM t WHERE url = :url AND \"URL\" = :URL", bean);
                        fixture.executor.execute("SELECT * FROM t WHERE url = ? AND \"URL\" = ?", bean);

                        assertAll(() -> assertArrayEquals(new Object[] { "field", "42" }, fixture.values.get(0)),
                                () -> assertArrayEquals(new Object[] { "field", "42" }, fixture.values.get(1)));
                    }
                });
    }

    @Test
    void preparedColumnsAndNamedMarkersResolveQuotedSiblingsIndependently() {
        final QuotedAddress source = new QuotedAddress("key", "display");
        final String insert = "INSERT INTO items (\"firstName\", first_name) VALUES ";
        try (Fixture fixture = new Fixture(REGISTRY, new String[] { "firstName", "first_name" }, DataType.text(), DataType.text())) {
            final Object[] expected = { "key", "display" };
            assertArrayEquals(expected, fixture.bind(insert + "(?, ?)", source));
            assertArrayEquals(expected, fixture.bind(insert + "(:code, :firstName)", source));
            assertArrayEquals(expected, fixture.bind(insert + "(?, ?)", Map.of("firstName", "key", "first_name", "display")));
        }
    }

    @Test
    void namedMapParameterForSingleMapColumnMarkerBindsTheNamedValue() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.map(DataType.text(), DataType.cint()), "m");
            final String namedQuery = "UPDATE t SET m = :m WHERE id = 1";
            final String positionalQuery = "UPDATE t SET m = ? WHERE id = 1";
            final Map<String, Integer> columnValue = Map.of("a", 1);

            fixture.executor.prepareStatement(namedQuery, Map.of("m", columnValue));
            assertEquals(1, fixture.values.getLast().length);
            assertEquals(columnValue, fixture.values.getLast()[0]);

            fixture.executor.prepareStatement(namedQuery, columnValue);
            assertSame(columnValue, fixture.values.getLast()[0]);

            final Map<String, Integer> positionalValue = Map.of("m", 5);
            fixture.executor.prepareStatement(positionalQuery, positionalValue);
            assertSame(positionalValue, fixture.values.getLast()[0]);
        }
    }

    @Test
    void sortedMapWithNonStringKeysForSingleNamedMapMarkerIsBoundAsValue() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.map(DataType.cint(), DataType.text()), "m");
            final String namedQuery = "UPDATE t SET m = :m WHERE id = 1";
            final Map<Integer, String> columnValue = new TreeMap<>(Map.of(1, "a", 2, "b"));

            fixture.executor.prepareStatement(namedQuery, columnValue);
            assertEquals(1, fixture.values.getLast().length);
            assertSame(columnValue, fixture.values.getLast()[0]);

            final Map<Integer, String> namedValue = Map.of(3, "c");
            fixture.executor.prepareStatement(namedQuery, new TreeMap<>(Map.of("m", namedValue)));
            assertSame(namedValue, fixture.values.getLast()[0]);
        }
    }

    @Test
    void bindHandlesNullParametersArrayWithoutNpe() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            final BoundStatement bound = mock(BoundStatement.class);
            when(fixture.prepared.bind()).thenReturn(bound);
            assertSame(bound, fixture.executor.bind(fixture.prepared, (Object[]) null));
            verify(fixture.prepared, times(1)).bind();
        }
    }

    @Test
    void syncExecutorCachesResolvedCqlButReturnsFreshMutableBoundStatements() {
        final Session session = mock(Session.class);
        final Cluster cluster = mock(Cluster.class);
        final Configuration configuration = mock(Configuration.class);
        final CodecRegistry codecRegistry = mock(CodecRegistry.class);
        final ProtocolOptions protocolOptions = mock(ProtocolOptions.class);
        when(session.init()).thenReturn(session);
        when(session.getCluster()).thenReturn(cluster);
        when(cluster.getConfiguration()).thenReturn(configuration);
        when(configuration.getCodecRegistry()).thenReturn(codecRegistry);
        when(configuration.getProtocolOptions()).thenReturn(protocolOptions);
        when(protocolOptions.getProtocolVersion()).thenReturn(ProtocolVersion.V4);

        final String firstCql = "SELECT * FROM v3_mapper_cache_first";
        final String secondCql = "SELECT * FROM v3_mapper_cache_second";
        final CqlMapper mapper = new CqlMapper();
        mapper.add("lookup", firstCql);

        final PreparedStatement firstPrepared = mock(PreparedStatement.class);
        final PreparedStatement secondPrepared = mock(PreparedStatement.class);
        final BoundStatement firstBound = mock(BoundStatement.class);
        final BoundStatement nextFirstBound = mock(BoundStatement.class);
        final BoundStatement secondBound = mock(BoundStatement.class);
        when(session.prepare(firstCql)).thenReturn(firstPrepared);
        when(session.prepare(secondCql)).thenReturn(secondPrepared);
        when(firstPrepared.bind(any(Object[].class))).thenReturn(firstBound, nextFirstBound);
        when(secondPrepared.bind(any(Object[].class))).thenReturn(secondBound);

        try (CassandraExecutor realExecutor = new CassandraExecutor(session, null, mapper)) {
            assertSame(firstBound, realExecutor.prepareStatement("lookup"));
            assertSame(nextFirstBound, realExecutor.prepareStatement("lookup"));
            assertNotSame(firstBound, nextFirstBound);

            mapper.remove("lookup");
            mapper.add("lookup", secondCql);

            assertSame(secondBound, realExecutor.prepareStatement("lookup"));
            verify(session).prepare(firstCql);
            verify(session).prepare(secondCql);
        }
    }

    @Test
    void longQueriesArePreparedAgainInsteadOfRetainedInTheCache() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint());
            final String sql = "SELECT " + IntStream.range(0, 300).mapToObj(i -> "c" + i).collect(Collectors.joining(", ")) + " FROM items";
            fixture.executor.prepareStatement(sql);
            fixture.executor.prepareStatement(sql);
            verify(fixture.session, times(2)).prepare(anyString());
        }
    }

    @Test
    void closedStatementCacheIsTreatedAsAMiss() throws Exception {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.bigint(), "id");
            final String query = "SELECT * FROM items WHERE id = ?";
            fixture.executor.prepareStatement(query, 1L);
            fixture.executor.prepareStatement(query, 2L);
            verify(fixture.session, times(1)).prepare(query);

            statementPool(fixture.executor).close();

            assertAll(() -> fixture.executor.prepareStatement(query, 3L), () -> fixture.executor.prepareStatement("SELECT * FROM items"),
                    () -> assertEquals(List.of(1L, 2L, 3L), fixture.values.stream().filter(v -> v.length == 1).map(v -> v[0]).toList()),
                    () -> verify(fixture.session, times(2)).prepare(query));
        }
    }

    @Test
    void preparedStatementPoolScopesByLoggedKeyspaceAndGuardsClosedPool() throws Exception {
        final AtomicReference<String> keyspace = new AtomicReference<>("ks1");
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.text());
            when(fixture.session.getLoggedKeyspace()).thenAnswer(inv -> keyspace.get());

            fixture.executor.prepareStatement("SELECT * FROM items");
            fixture.executor.prepareStatement("SELECT * FROM items");
            verify(fixture.session, times(1)).prepare("SELECT * FROM items");

            keyspace.set("ks2");
            fixture.executor.prepareStatement("SELECT * FROM items");
            fixture.executor.prepareStatement("SELECT * FROM items");
            verify(fixture.session, times(2)).prepare("SELECT * FROM items");

            keyspace.set("ks1");
            fixture.executor.prepareStatement("SELECT * FROM items");
            verify(fixture.session, times(2)).prepare("SELECT * FROM items");

            statementPool(fixture.executor).close();

            fixture.executor.prepareStatement("SELECT * FROM items");
            verify(fixture.session, times(3)).prepare("SELECT * FROM items");
        }
    }

    @Test
    void prepareLogsTheCqlWhenDebugIsEnabled() throws Exception {
        try (AutoCloseable ignored = TestLogging.enableDebug(CassandraExecutor.class);
             CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.executor.execute("SELECT 1");
            verify(fixture.session).prepare(eq("SELECT 1"));
        }
    }

    @Test
    void bindKeepsTextThatIsNotAJsonObjectForAMapColumnWhenDebugIsOn() throws Exception {
        try (AutoCloseable ignored = TestLogging.enableDebug(CassandraExecutor.class);
             CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.map(DataType.text(), DataType.cint()), "v");
            fixture.executor.execute("INSERT INTO line_rows (v) VALUES (?)", "abc");

            assertEquals(1, fixture.values.size());
            assertSame("abc", fixture.values.get(0)[0]);
        }
    }

    // ---- Resource lifecycle (close) ----

    @Test
    void tryWithResourcesClosesTheSessionClusterAndCache() throws Exception {
        final CassandraTestFixture fixture = new CassandraTestFixture();
        try (CassandraExecutor owned = fixture.executor) {
            assertSame(fixture.session, owned.session());
        }

        verify(fixture.session).close();
        verify(fixture.cluster).close();
        assertTrue(statementPool(fixture.executor).isClosed());
    }

    @Test
    void closeReleasesTheClusterEvenWhenTheSessionFails() {
        final CassandraTestFixture fixture = new CassandraTestFixture();
        final IllegalStateException failure = new IllegalStateException("session close");
        doThrow(failure).when(fixture.session).close();
        assertSame(failure, assertThrows(IllegalStateException.class, fixture::close));
        verify(fixture.cluster).close();
    }

    @Test
    void closeDoesNotCloseAlreadyClosedDriverResources() {
        final CassandraTestFixture fixture = new CassandraTestFixture();
        when(fixture.session.isClosed()).thenReturn(true);
        when(fixture.cluster.isClosed()).thenReturn(true);
        fixture.close();
        verify(fixture.session, never()).close();
        verify(fixture.cluster, never()).close();
    }

    @Test
    void closeThrowsTheFirstFailureWithLaterOnesSuppressed() throws Exception {
        final CassandraTestFixture fixture = new CassandraTestFixture();
        final IllegalStateException sessionFailure = new IllegalStateException("session close");
        final IllegalStateException clusterFailure = new IllegalStateException("cluster close");
        doThrow(sessionFailure).when(fixture.session).close();
        doThrow(clusterFailure).when(fixture.cluster).close();

        final IllegalStateException thrown = assertThrows(IllegalStateException.class, fixture::close);

        assertAll(() -> assertSame(sessionFailure, thrown), () -> assertArrayEquals(new Throwable[] { clusterFailure }, thrown.getSuppressed()),
                () -> verify(fixture.cluster).close(), () -> assertTrue(statementPool(fixture.executor).isClosed()));
    }

    @Test
    void aSingleCloseFailureIsThrownAsIsAfterThePoolIsClosed() throws Exception {
        final CassandraTestFixture clusterFails = new CassandraTestFixture();
        final IllegalStateException clusterFailure = new IllegalStateException("cluster close");
        doThrow(clusterFailure).when(clusterFails.cluster).close();
        final CassandraTestFixture sessionFails = new CassandraTestFixture();
        final OutOfMemoryError sessionError = new OutOfMemoryError("session close");
        doThrow(sessionError).when(sessionFails.session).close();

        assertAll(() -> {
            assertSame(clusterFailure, assertThrows(IllegalStateException.class, clusterFails::close));
            assertEquals(0, clusterFailure.getSuppressed().length);
            assertTrue(statementPool(clusterFails.executor).isClosed());
        }, () -> {
            assertSame(sessionError, assertThrows(OutOfMemoryError.class, sessionFails::close));
            verify(sessionFails.cluster).close();
            assertTrue(statementPool(sessionFails.executor).isClosed());
        });
    }

    @Test
    void theSameFailureFromTheSessionAndTheClusterIsThrownOnce() throws Exception {
        final CassandraTestFixture fixture = new CassandraTestFixture();
        final IllegalStateException failure = new IllegalStateException("close");
        doThrow(failure).when(fixture.session).close();
        doThrow(failure).when(fixture.cluster).close();

        final IllegalStateException thrown = assertThrows(IllegalStateException.class, fixture::close);

        assertAll(() -> assertSame(failure, thrown), () -> assertEquals(0, thrown.getSuppressed().length), () -> verify(fixture.cluster).close(),
                () -> assertTrue(statementPool(fixture.executor).isClosed()));
    }

    @Test
    void aStatementPoolCloseFailureIsSuppressedByAnEarlierOneOrThrownAlone() throws Exception {
        final CassandraTestFixture sessionAndPool = new CassandraTestFixture();
        final IllegalStateException sessionFailure = new IllegalStateException("session close");
        final IllegalStateException poolAfterSession = new IllegalStateException("pool close 1");
        doThrow(sessionFailure).when(sessionAndPool.session).close();
        failingStatementPool(sessionAndPool.executor, poolAfterSession);

        final CassandraTestFixture clusterAndPool = new CassandraTestFixture();
        final IllegalStateException clusterFailure = new IllegalStateException("cluster close");
        final IllegalStateException poolAfterCluster = new IllegalStateException("pool close 2");
        doThrow(clusterFailure).when(clusterAndPool.cluster).close();
        failingStatementPool(clusterAndPool.executor, poolAfterCluster);

        final CassandraTestFixture allThree = new CassandraTestFixture();
        final IllegalStateException firstFailure = new IllegalStateException("session close 3");
        final IllegalStateException secondFailure = new IllegalStateException("cluster close 3");
        final IllegalStateException thirdFailure = new IllegalStateException("pool close 3");
        doThrow(firstFailure).when(allThree.session).close();
        doThrow(secondFailure).when(allThree.cluster).close();
        failingStatementPool(allThree.executor, thirdFailure);

        final CassandraTestFixture poolOnly = new CassandraTestFixture();
        final IllegalStateException poolFailure = new IllegalStateException("pool close 4");
        failingStatementPool(poolOnly.executor, poolFailure);

        assertAll(() -> {
            final IllegalStateException thrown = assertThrows(IllegalStateException.class, sessionAndPool::close);
            assertSame(sessionFailure, thrown);
            assertArrayEquals(new Throwable[] { poolAfterSession }, thrown.getSuppressed());
            verify(sessionAndPool.cluster).close();
        }, () -> {
            final IllegalStateException thrown = assertThrows(IllegalStateException.class, clusterAndPool::close);
            assertSame(clusterFailure, thrown);
            assertArrayEquals(new Throwable[] { poolAfterCluster }, thrown.getSuppressed());
            verify(clusterAndPool.session).close();
        }, () -> {
            final IllegalStateException thrown = assertThrows(IllegalStateException.class, allThree::close);
            assertSame(firstFailure, thrown);
            assertArrayEquals(new Throwable[] { secondFailure, thirdFailure }, thrown.getSuppressed());
        }, () -> {
            assertSame(poolFailure, assertThrows(IllegalStateException.class, poolOnly::close));
            assertEquals(0, poolFailure.getSuppressed().length);
            verify(poolOnly.session).close();
            verify(poolOnly.cluster).close();
        });
    }

    @Test
    void statementSettingsConstructorCopiesEverySingleFieldVariantAndAppliesConfig() {
        final List<StatementSettings> singleFieldSettings = List.of(new StatementSettings(),
                StatementSettings.builder().consistency(ConsistencyLevel.QUORUM).build(),
                StatementSettings.builder().serialConsistency(ConsistencyLevel.LOCAL_SERIAL).build(),
                StatementSettings.builder().retryPolicy(DefaultRetryPolicy.INSTANCE).build(), StatementSettings.builder().fetchSize(250).build(),
                StatementSettings.builder().readTimeoutMillis(1500).build(), StatementSettings.builder().traceQuery(true).build(),
                StatementSettings.builder().traceQuery(false).build());

        for (final StatementSettings settings : singleFieldSettings) {
            try (CassandraTestFixture fixture = new CassandraTestFixture(settings)) {
                final Statement stmt = fixture.executor.prepareBatchStatement(null);
                assertEquals(settings.consistency(), stmt.getConsistencyLevel());
                assertEquals(settings.serialConsistency(), stmt.getSerialConsistencyLevel());
                assertEquals(settings.retryPolicy(), stmt.getRetryPolicy());
                if (settings.fetchSize() != null) {
                    assertEquals(settings.fetchSize(), stmt.getFetchSize());
                }
                if (settings.readTimeoutMillis() != null) {
                    assertEquals(settings.readTimeoutMillis(), stmt.getReadTimeoutMillis());
                }
                if (settings.traceQuery() != null) {
                    assertEquals(settings.traceQuery(), stmt.isTracing());
                } else {
                    assertFalse(stmt.isTracing());
                }
            }
        }
    }

    @Test
    void findFirstWithTargetClassReturnsEmptyAndPresentResults() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.cint(), "id");
            final ResultSet empty = rows(new String[] { "name" }, DataType.text(), new Object[0][]);
            final ResultSet present = rows(new String[] { "name" }, DataType.text(), new Object[][] { { "alice" } });
            when(fixture.session.execute(any(Statement.class))).thenReturn(empty, present);

            assertTrue(fixture.executor.findFirst(String.class, "SELECT name FROM t WHERE id = ?", 1).isEmpty());
            assertEquals("alice", fixture.executor.findFirst(String.class, "SELECT name FROM t WHERE id = ?", 2).orElseThrow());
        }
    }

    @Test
    void readRowAndCreateRowMapperHandleNullTargetClass() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            assertNull(fixture.executor.readRow((Class<Object>) null, (Row) null));
            assertEquals(0, fixture.executor.readRow(int.class, (Row) null));

            final Function<Row, Object[]> mapper = fixture.executor.createRowMapper((Class<Object[]>) null);
            final Row input = row(new String[] { "id", "name" }, 7L, "bob");
            assertArrayEquals(new Object[] { 7L, "bob" }, mapper.apply(input));
        }
    }

    @Test
    void registerRowConverterSkipsNonRowClass() throws Exception {
        final Method registerRowConverter = CassandraExecutor.class.getDeclaredMethod("registerRowConverter", String.class, BiFunction.class);
        registerRowConverter.setAccessible(true);
        registerRowConverter.invoke(null, String.class.getName(), (BiFunction<Row, Class<?>, Object>) (r, c) -> null);
    }

    @Test
    void parameterlessQueryRejectsPositionalSpMultipleParamsAndNonEmptyContainers() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.columns.size()).thenReturn(0);

            // Empty containers are accepted for direct parameterless queries.
            fixture.executor.prepareStatement("SELECT * FROM t", Collections.emptyMap());
            fixture.executor.prepareStatement("SELECT * FROM t", Collections.emptyList());
            fixture.executor.prepareStatement("SELECT * FROM t", (Object) new Object[0]);

            // Non-empty containers, multiple parameters, and positional SP parameters are rejected.
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement("SELECT * FROM t", Map.of("k", 1)));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement("SELECT * FROM t", List.of(1)));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement("SELECT * FROM t", (Object) new Object[] { 1 }));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement("SELECT * FROM t", 1, 2));
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.query(Item.class, Filters.eq("value", Collections.emptyMap())));
        }
    }

    @Test
    void multiParameterQueryRejectsSingleNullParameter() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.cint(), "a", "b");
            assertThrows(IllegalArgumentException.class, () -> fixture.executor.prepareStatement("SELECT * FROM t WHERE a = ? AND b = ?", (Object) null));
        }
    }

    // ---- Helpers & fixtures ----

    private static ResultSet result(final Row... rows) {
        final ResultSet result = mock(ResultSet.class);
        final ColumnDefinitions metadata = rows[0].getColumnDefinitions();
        when(result.getColumnDefinitions()).thenReturn(metadata);
        when(result.getAvailableWithoutFetching()).thenReturn(rows.length);
        when(result.iterator()).thenAnswer(invocation -> Arrays.asList(rows).iterator());
        when(result.all()).thenReturn(Arrays.asList(rows));
        when(result.one()).thenReturn(rows[0]);
        when(result.isExhausted()).thenReturn(true);
        return result;
    }

    private static KeyedObjectPool<?, ?> statementPool(final CassandraExecutor executor) throws Exception {
        final Field poolField = CassandraExecutor.class.getDeclaredField("preparedStatementPool");
        poolField.setAccessible(true);
        return (KeyedObjectPool<?, ?>) poolField.get(executor);
    }

    private static void failingStatementPool(final CassandraExecutor executor, final RuntimeException failure) throws Exception {
        statementPool(executor).close();
        final KeyedObjectPool<?, ?> pool = mock(KeyedObjectPool.class);
        doThrow(failure).when(pool).close();
        final Field poolField = CassandraExecutor.class.getDeclaredField("preparedStatementPool");
        poolField.setAccessible(true);
        poolField.set(executor, pool);
    }

    public record MappedRecord(String name) {
    }

    public record QuotedAddress(@Column("\"firstName\"") String code, String firstName) {
    }

    @com.datastax.driver.mapping.annotations.Table(keyspace = "line_ks", name = "line_items")
    public static class MissingKeyspaceItem {
        private Long id;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }
    }

    @Table("items")
    public static class SpEntity {
        @Id
        private String id;
        private List<String> tags;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<String> getTags() {
            return tags;
        }

        public void setTags(final List<String> tags) {
            this.tags = tags;
        }
    }

    @Table("limit_accounts_v3")
    public static class LimitAccount {
        @Id
        private Long accountId;
        private String name;

        public Long getAccountId() {
            return accountId;
        }

        public void setAccountId(final Long accountId) {
            this.accountId = accountId;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class Person {
        private String name;
        private int age;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public int getAge() {
            return age;
        }

        public void setAge(final int age) {
            this.age = age;
        }
    }

    public static class IdBean {
        private int id;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }

    public static class RenamedColumnEntity {
        private long id;
        @Column("cnt")
        private int orderCount;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public int getOrderCount() {
            return orderCount;
        }

        public void setOrderCount(final int orderCount) {
            this.orderCount = orderCount;
        }
    }

    public static class ScopeProbe {
        private int id;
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
            nestedExecutor.execute("SELECT * FROM other WHERE a = ? AND b = ?", List.of(1, 2));
            this.text = name;
        }
    }

    public static class TypedArrayBean {
        private String[] nested;

        public String[] getNested() {
            return nested;
        }

        public void setNested(final String[] nested) {
            this.nested = nested;
        }
    }

    public static class RowArrayBean {
        private Row[] rows;
        private GettableData[] data;

        public Row[] getRows() {
            return rows;
        }

        public void setRows(final Row[] rows) {
            this.rows = rows;
        }

        public GettableData[] getData() {
            return data;
        }

        public void setData(final GettableData[] data) {
            this.data = data;
        }
    }

    public static class FieldOnlyBean {
        public String id;
        public byte[] data;
        public String addr;
    }

    public static class ColumnFieldBean {
        public String addr;
        public Long b;
        @Column("user_name")
        public String name;
    }

    public static class GetterBean {
        private String a;
        private Long b;

        public String getA() {
            return a;
        }

        public void setA(final String a) {
            this.a = a;
        }

        public Long getB() {
            return b;
        }

        public void setB(final Long b) {
            this.b = b;
        }
    }

    public static class AliasBean {
        @JsonXmlField(aliases = "nm")
        private String name;

        public String getName() {
            return name == null ? null : name.toUpperCase(Locale.ROOT);
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class AcronymBean {
        @JsonXmlField(name = "theId")
        private String ID;
        @JsonXmlField(aliases = "link")
        private String URL;

        public String getID() {
            return ID == null ? null : ID.toUpperCase(Locale.ROOT);
        }

        public void setID(final String id) {
            ID = id;
        }

        public String getURL() {
            return URL == null ? null : URL.toUpperCase(Locale.ROOT);
        }

        public void setURL(final String url) {
            URL = url;
        }
    }

    public static class CaseSiblingBean {
        public String ID;
        private String id;

        public String getId() {
            return id == null ? null : id + "-getter";
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class PrefixShadowBean {
        private String active;
        private Long children;
        public String isActive;
        public String hasChildren;

        public String getActive() {
            return active;
        }

        public void setActive(final String active) {
            this.active = active;
        }

        public Long getChildren() {
            return children;
        }

        public void setChildren(final Long children) {
            this.children = children;
        }
    }

    public static class ColumnShadowBean {
        private Integer active;
        private Integer id;
        @Column("active_flag")
        public String isActive;
        @Column("ident")
        public String ID;

        public Integer getActive() {
            return active;
        }

        public void setActive(final Integer active) {
            this.active = active;
        }

        public Integer getId() {
            return id;
        }

        public void setId(final Integer id) {
            this.id = id;
        }
    }

    public static class ColumnAndNameBean {
        private Integer active;
        @Column("active_flag")
        public String isActive;
        public Long active_flag;

        public Integer getActive() {
            return active;
        }

        public void setActive(final Integer active) {
            this.active = active;
        }
    }

    public static class AcronymSiblingBean {
        public String url;
        private Long URL;

        public Long getURL() {
            return URL;
        }

        public void setURL(final Long url) {
            URL = url;
        }
    }
}
